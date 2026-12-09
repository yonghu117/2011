#if !UNITY_WEBGL || UNITY_EDITOR
using System;
using System.IO;
using System.Net.WebSockets;
using System.Threading;
using System.Threading.Tasks;
using Newtonsoft.Json;
using Newtonsoft.Json.Linq;

namespace Cysj.Online
{
    /// <summary>Standalone Room WebSocket data plane used by native platforms after WebRTC explicitly fails.</summary>
    internal sealed class NativeWebSocketRoomTransport : IRoomTransport, IWebSocketRoomTransport
    {
        private const int UnreliableBacklogBytes = 262144;
        private const int ReliableBacklogBytes = 1048576;
        private readonly JObject websocketTransport;
        private readonly SemaphoreSlim sendGate = new SemaphoreSlim(1, 1);
        private ClientWebSocket socket;
        private CancellationTokenSource lifetime;
        private int pendingBytes;
        private int closed;
        private ClientWebSocket adoptedSocket;
        private Task adoptedConnect;

        public bool Degraded { get; set; } = true;

        /// <summary>Takes over a pre-opened socket only when it targets the same endpoint and is still fresh.</summary>
        public bool AdoptPreconnect(IRoomWebSocketPreconnect preconnect)
        {
            if (!(preconnect is NativeRoomWebSocketPreconnect native) || adoptedSocket != null) return false;
            var endpoint = websocketTransport.Value<string>("endpoint") ?? string.Empty;
            if (!native.TryTake(endpoint, out adoptedSocket, out adoptedConnect)) return false;
            return true;
        }

        internal NativeWebSocketRoomTransport(JObject websocketTransport)
        {
            this.websocketTransport = websocketTransport ?? throw new ArgumentNullException(nameof(websocketTransport));
        }

        public event Action<string, RoomFrame> MessageReceived;
        public event Action<string> Disconnected;

        /// <summary>Connects to the server-issued WSS and submits the short-lived Room credential in the first text frame.</summary>
        public async Task ConnectAsync(Func<string, JArray, Task<string>> signaling, CancellationToken cancellationToken)
        {
            var endpoint = websocketTransport.Value<string>("endpoint") ?? string.Empty;
            if (!Uri.TryCreate(endpoint, UriKind.Absolute, out var uri)
                || (uri.Scheme != "wss" && uri.Scheme != "ws"))
                throw new OnlineException("ROOM_WEBSOCKET_CREDENTIAL_INVALID", "Room WebSocket endpoint is invalid");
            if (adoptedSocket != null)
            {
                // The TCP/TLS/upgrade already ran while the credential was requested; only authentication remains.
                socket = adoptedSocket;
                adoptedSocket = null;
                var pendingConnect = adoptedConnect;
                adoptedConnect = null;
                try { await UnityAsync.WaitAsync(pendingConnect, TimeSpan.FromSeconds(10),
                    () => new OnlineException("ROOM_WEBSOCKET_CONNECT_TIMEOUT", "Timed out connecting Room WebSocket"), cancellationToken); }
                catch (OnlineException) { throw; }
                catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested) { throw; }
                catch { throw new OnlineException("ROOM_WEBSOCKET_CONNECT_FAILED", "Failed to connect Room WebSocket"); }
            }
            else
            {
                socket = new ClientWebSocket();
                await socket.ConnectAsync(uri, cancellationToken);
            }
            var auth = new JObject
            {
                ["type"] = "room_connect",
                ["room_id"] = websocketTransport.Value<string>("room_id") ?? string.Empty,
                ["token"] = websocketTransport.Value<string>("token") ?? string.Empty,
                ["transport_epoch"] = websocketTransport.Value<long>("transport_epoch"),
                ["resume"] = websocketTransport.Value<bool?>("resume") == true,
            };
            var authBytes = System.Text.Encoding.UTF8.GetBytes(auth.ToString(Formatting.None));
            await socket.SendAsync(new ArraySegment<byte>(authBytes), WebSocketMessageType.Text, true, cancellationToken);
            lifetime = new CancellationTokenSource();
            _ = ReceiveLoopAsync(socket, lifetime.Token);
        }

        /// <summary>Prepends a stable channel byte to the original CYR1 frame; drops the newest frame when state_unreliable is backlogged.</summary>
        public void Send(string channelName, string type, byte[] payload, long sequence)
        {
            var active = socket;
            if (active == null || active.State != WebSocketState.Open)
                throw new OnlineException("ROOM_WEBSOCKET_CLOSED", "Room WebSocket is unavailable");
            var frame = RoomFrameCodec.Encode(type, sequence, payload);
            var message = new byte[frame.Length + 1];
            message[0] = ChannelId(channelName);
            Buffer.BlockCopy(frame, 0, message, 1, frame.Length);
            var nextPending = Interlocked.Add(ref pendingBytes, message.Length);
            if (channelName == OnlineProtocol.StateUnreliable && nextPending > UnreliableBacklogBytes)
            {
                Interlocked.Add(ref pendingBytes, -message.Length);
                throw new OnlineException("ROOM_CHANNEL_BUSY", "Unreliable state channel backlog is too large");
            }
            if (nextPending > ReliableBacklogBytes)
            {
                Interlocked.Add(ref pendingBytes, -message.Length);
                Close("websocket_backlog_exceeded");
                throw new OnlineException("ROOM_CHANNEL_BUSY", "Room WebSocket backlog is too large");
            }
            _ = SendFrameAsync(active, message);
        }

        /// <summary>Returns a fallback-link snapshot without endpoint, token, or epoch.</summary>
        public JObject Snapshot()
        {
            var state = socket?.State.ToString().ToLowerInvariant() ?? "closed";
            return new JObject
            {
                // The legacy value is kept for compatibility; degraded tells a configured primary WebSocket apart from the WebRTC fallback.
                ["transport"] = "websocket_degraded",
                ["degraded"] = Degraded,
                ["connection_state"] = state == "open" ? "connected" : state,
                ["channels"] = new JObject
                {
                    [OnlineProtocol.ControlReliable] = state == "open" ? "open" : "closed",
                    [OnlineProtocol.GameReliable] = state == "open" ? "open" : "closed",
                    [OnlineProtocol.StateUnreliable] = state == "open" ? "degraded_reliable" : "closed",
                },
            };
        }

        /// <summary>Closes the current WSS; late callbacks from the old transport are dropped by the OnlineSocket identity fence.</summary>
        public void Close(string reason)
        {
            if (Interlocked.Exchange(ref closed, 1) != 0) return;
            lifetime?.Cancel();
            try { socket?.Abort(); }
            catch { }
            Disconnected?.Invoke(reason ?? "websocket_closed");
        }

        private async Task SendFrameAsync(ClientWebSocket active, byte[] message)
        {
            try
            {
                await sendGate.WaitAsync(lifetime?.Token ?? CancellationToken.None);
                try
                {
                    if (active == socket && active.State == WebSocketState.Open)
                        await active.SendAsync(new ArraySegment<byte>(message), WebSocketMessageType.Binary, true, lifetime.Token);
                }
                finally
                {
                    sendGate.Release();
                }
            }
            catch when (Volatile.Read(ref closed) != 0) { }
            catch
            {
                Close("websocket_send_failed");
            }
            finally
            {
                Interlocked.Add(ref pendingBytes, -message.Length);
            }
        }

        private async Task ReceiveLoopAsync(ClientWebSocket active, CancellationToken cancellationToken)
        {
            var buffer = new byte[8192];
            try
            {
                while (!cancellationToken.IsCancellationRequested && active == socket && active.State == WebSocketState.Open)
                {
                    using (var message = new MemoryStream())
                    {
                        WebSocketReceiveResult result;
                        do
                        {
                            result = await active.ReceiveAsync(new ArraySegment<byte>(buffer), cancellationToken);
                            if (result.MessageType == WebSocketMessageType.Close)
                            {
                                Close(CloseReason(result.CloseStatus, result.CloseStatusDescription));
                                return;
                            }
                            if (result.MessageType != WebSocketMessageType.Binary || message.Length + result.Count > 65536)
                                throw new OnlineException("INVALID_ROOM_ENVELOPE", "Room WebSocket frame is invalid");
                            message.Write(buffer, 0, result.Count);
                        } while (!result.EndOfMessage);
                        HandleMessage(message.ToArray());
                    }
                }
            }
            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested) { }
            catch
            {
                Close("websocket_receive_failed");
            }
            finally
            {
                if (active == socket && Volatile.Read(ref closed) == 0) Close("websocket_closed");
            }
        }

        private void HandleMessage(byte[] message)
        {
            try
            {
                if (message.Length < 2) throw new InvalidDataException();
                var channel = ChannelName(message[0]);
                var frame = new byte[message.Length - 1];
                Buffer.BlockCopy(message, 1, frame, 0, frame.Length);
                MessageReceived?.Invoke(channel, RoomFrameCodec.Decode(frame));
            }
            catch
            {
                MessageReceived?.Invoke(OnlineProtocol.ControlReliable, new RoomFrame { Type = "__cysj_invalid_envelope" });
            }
        }

        private static string CloseReason(WebSocketCloseStatus? status, string description)
        {
            switch ((int)(status ?? WebSocketCloseStatus.Empty))
            {
                case 4001: return "ROOM_WEBSOCKET_AUTH_INVALID";
                case 4003: return "ROOM_WEBSOCKET_AUTH_REJECTED";
                case 4004: return "ROOM_WEBSOCKET_ROOM_NOT_JOINABLE";
                default: return string.IsNullOrWhiteSpace(description) ? "ROOM_WEBSOCKET_CLOSED" : description;
            }
        }

        internal static byte ChannelId(string channelName)
        {
            if (channelName == OnlineProtocol.ControlReliable) return (byte)OnlineProtocol.ControlReliableId;
            if (channelName == OnlineProtocol.GameReliable) return (byte)OnlineProtocol.GameReliableId;
            if (channelName == OnlineProtocol.StateUnreliable) return (byte)OnlineProtocol.StateUnreliableId;
            throw new OnlineException("ROOM_CHANNEL_INVALID", "Room channel is invalid");
        }

        internal static string ChannelName(byte channelId)
        {
            if (channelId == OnlineProtocol.ControlReliableId) return OnlineProtocol.ControlReliable;
            if (channelId == OnlineProtocol.GameReliableId) return OnlineProtocol.GameReliable;
            if (channelId == OnlineProtocol.StateUnreliableId) return OnlineProtocol.StateUnreliable;
            throw new OnlineException("ROOM_CHANNEL_INVALID", "Room channel is invalid");
        }

        public void Dispose()
        {
            if (adoptedSocket != null) { try { adoptedSocket.Abort(); adoptedSocket.Dispose(); } catch { } adoptedSocket = null; }
            Close("dispose");
            lifetime?.Dispose();
            socket?.Dispose();
            sendGate.Dispose();
        }
    }
}
#endif
