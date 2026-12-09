#if UNITY_WEBGL && !UNITY_EDITOR
using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using Newtonsoft.Json;
using Newtonsoft.Json.Linq;

namespace Cysj.Online
{
    /// <summary>Implements the online Room data plane with the browser RTCPeerConnection in Unity WebGL.</summary>
    internal sealed class WebGLRoomTransport : IRoomTransport, WebGLBridge.IWebGLBridgeTarget
    {
        private readonly JArray iceServers;
        private readonly bool relayOnly;
        private readonly int handle;
        private bool closed;
        private string connectionState = "new";
        private readonly Dictionary<string, string> channelStates = new Dictionary<string, string>();
        private TaskCompletionSource<string> offerCompletion;
        private TaskCompletionSource<bool> openCompletion;

        internal WebGLRoomTransport(JArray iceServers, bool relayOnly)
        {
            this.iceServers = iceServers;
            this.relayOnly = relayOnly;
            handle = WebGLBridge.Register(this);
            WebGLBridge.CysjOnline_SetCallback(WebGLBridge.Callback);
        }

        public event Action<string, RoomFrame> MessageReceived;
        public event Action<string> Disconnected;

        /// <summary>Creates three negotiated DataChannels and completes signaling through the Gateway.</summary>
        public async Task ConnectAsync(Func<string, JArray, Task<string>> signaling, CancellationToken cancellationToken)
        {
            offerCompletion = UnityAsync.NewCompletionSource<string>();
            openCompletion = UnityAsync.NewCompletionSource<bool>();
            WebGLBridge.CysjOnline_RoomConnect(handle, iceServers.ToString(Formatting.None), relayOnly ? 1 : 0);
            var offerSdp = await WithTimeout(offerCompletion.Task, TimeSpan.FromSeconds(15), "WEBRTC_OFFER_FAILED", cancellationToken);
            var answerSdp = await signaling(offerSdp, new JArray());
            WebGLBridge.CysjOnline_RoomSetRemoteAnswer(handle, answerSdp);
            await WithTimeout(openCompletion.Task, TimeSpan.FromSeconds(15), "WEBRTC_CHANNEL_TIMEOUT", cancellationToken);
        }

        /// <summary>Sends a Room binary frame on the given standard channel.</summary>
        public void Send(string channelName, string type, byte[] payload, long sequence)
        {
            if (closed) throw new OnlineException("ROOM_CHANNEL_CLOSED", $"Room channel is unavailable: {channelName}");
            WebGLBridge.CysjOnline_RoomSend(handle, channelName, Convert.ToBase64String(RoomFrameCodec.Encode(type, sequence, payload)));
        }

        /// <summary>Returns a Room network snapshot without addresses, credentials, SDP, or ICE.</summary>
        public JObject Snapshot()
        {
            var channels = new JObject();
            foreach (var pair in channelStates) channels[pair.Key] = pair.Value;
            return new JObject
            {
                ["transport"] = "webrtc",
                ["degraded"] = false,
                ["connection_state"] = string.IsNullOrEmpty(connectionState) ? "closed" : connectionState,
                ["channels"] = channels,
            };
        }

        /// <summary>Actively closes the Peer and all DataChannels.</summary>
        public void Close(string reason)
        {
            if (closed) return;
            closed = true;
            WebGLBridge.CysjOnline_RoomClose(handle, reason ?? string.Empty);
            Disconnected?.Invoke(reason);
        }

        /// <summary>Receives browser WebRTC events and restores them into SDK Room messages.</summary>
        public void HandleBridgeEvent(string type, string payload)
        {
            if (type == "room_offer")
            {
                var data = WebGLBridge.ParseObject(payload);
                offerCompletion?.TrySetResult(data.Value<string>("sdp") ?? string.Empty);
                return;
            }
            if (type == "room_open")
            {
                openCompletion?.TrySetResult(true);
                return;
            }
            if (type == "room_state")
            {
                var data = WebGLBridge.ParseObject(payload);
                connectionState = data.Value<string>("connection_state") ?? connectionState;
                return;
            }
            if (type == "room_channel")
            {
                var data = WebGLBridge.ParseObject(payload);
                channelStates[data.Value<string>("channel") ?? string.Empty] = data.Value<string>("state") ?? string.Empty;
                return;
            }
            if (type == "room_closed")
            {
                var data = WebGLBridge.ParseObject(payload);
                closed = true;
                Disconnected?.Invoke(data.Value<string>("reason") ?? "webrtc_closed");
                return;
            }
            if (type == "room_error")
            {
                var data = WebGLBridge.ParseObject(payload);
                offerCompletion?.TrySetException(new OnlineException("WEBRTC_FAILED", data.Value<string>("message") ?? "Room WebRTC failed"));
                openCompletion?.TrySetException(new OnlineException("WEBRTC_FAILED", data.Value<string>("message") ?? "Room WebRTC failed"));
                return;
            }
            if (type == "room_message") HandleMessage(payload);
        }

        /// <summary>Verifies that the channel declared in the envelope matches the actual channel.</summary>
        private void HandleMessage(string payload)
        {
            try
            {
                var wrapper = JObject.Parse(payload);
                var channel = wrapper.Value<string>("channel") ?? string.Empty;
                var frameBase64 = wrapper.Value<string>("frame_base64") ?? string.Empty;
                MessageReceived?.Invoke(channel, RoomFrameCodec.Decode(Convert.FromBase64String(frameBase64)));
            }
            catch
            {
                MessageReceived?.Invoke(OnlineProtocol.ControlReliable, new RoomFrame { Type = "__cysj_invalid_envelope" });
            }
        }

        /// <summary>Waits for a WebGL plugin async operation to complete, with a bounded timeout.</summary>
        private static async Task<T> WithTimeout<T>(Task<T> task, TimeSpan timeout, string errorCode, CancellationToken cancellationToken)
        {
            return await UnityAsync.WaitAsync(
                task,
                timeout,
                () => new OnlineException(errorCode, "Timed out waiting for Room WebRTC state"),
                cancellationToken);
        }

        /// <summary>Waits for a WebGL plugin async operation to complete, with a bounded timeout.</summary>
        private static async Task WithTimeout(Task task, TimeSpan timeout, string errorCode, CancellationToken cancellationToken)
        {
            await UnityAsync.WaitAsync(
                task,
                timeout,
                () => new OnlineException(errorCode, "Timed out waiting for Room WebRTC state"),
                cancellationToken);
        }

        /// <summary>Releases the underlying browser WebRTC objects.</summary>
        public void Dispose()
        {
            Close("dispose");
            WebGLBridge.Unregister(handle);
        }
    }

    /// <summary>Standalone browser Room WebSocket used by Unity WebGL after WebRTC explicitly fails.</summary>
    internal sealed class WebGLWebSocketRoomTransport : IRoomTransport, IWebSocketRoomTransport, WebGLBridge.IWebGLBridgeTarget
    {
        public bool Degraded { get; set; } = true;

        /// <summary>WebGL cannot hand a browser socket across the bridge; the reconnect path opens a fresh socket.</summary>
        public bool AdoptPreconnect(IRoomWebSocketPreconnect preconnect) => false;

        private readonly JObject websocketTransport;
        private readonly int handle;
        private TaskCompletionSource<bool> openCompletion;
        private bool closed;
        private string connectionState = "new";

        internal WebGLWebSocketRoomTransport(JObject websocketTransport)
        {
            this.websocketTransport = websocketTransport ?? throw new ArgumentNullException(nameof(websocketTransport));
            handle = WebGLBridge.Register(this);
            WebGLBridge.CysjOnline_SetCallback(WebGLBridge.Callback);
        }

        public event Action<string, RoomFrame> MessageReceived;
        public event Action<string> Disconnected;

        public async Task ConnectAsync(Func<string, JArray, Task<string>> signaling, CancellationToken cancellationToken)
        {
            openCompletion = UnityAsync.NewCompletionSource<bool>();
            WebGLBridge.CysjOnline_RoomWebSocketConnect(
                handle,
                websocketTransport.Value<string>("endpoint") ?? string.Empty,
                websocketTransport.ToString(Formatting.None));
            await UnityAsync.WaitAsync(
                openCompletion.Task,
                TimeSpan.FromSeconds(10),
                () => new OnlineException("ROOM_WEBSOCKET_CONNECT_TIMEOUT", "Timed out connecting Room WebSocket"),
                cancellationToken);
        }

        public void Send(string channelName, string type, byte[] payload, long sequence)
        {
            if (closed) throw new OnlineException("ROOM_WEBSOCKET_CLOSED", "Room WebSocket is unavailable");
            WebGLBridge.CysjOnline_RoomWebSocketSend(
                handle,
                channelName,
                Convert.ToBase64String(RoomFrameCodec.Encode(type, sequence, payload)));
        }

        public JObject Snapshot() => new JObject
        {
            // The legacy value is kept for compatibility; degraded tells a configured primary WebSocket apart from the WebRTC fallback.
            ["transport"] = "websocket_degraded",
            ["degraded"] = Degraded,
            ["connection_state"] = connectionState,
            ["channels"] = new JObject
            {
                [OnlineProtocol.ControlReliable] = connectionState == "connected" ? "open" : "closed",
                [OnlineProtocol.GameReliable] = connectionState == "connected" ? "open" : "closed",
                [OnlineProtocol.StateUnreliable] = connectionState == "connected" ? "degraded_reliable" : "closed",
            },
        };

        public void Close(string reason)
        {
            if (closed) return;
            closed = true;
            WebGLBridge.CysjOnline_RoomWebSocketClose(handle, reason ?? string.Empty);
            Disconnected?.Invoke(reason ?? "websocket_closed");
        }

        public void HandleBridgeEvent(string type, string payload)
        {
            if (type == "room_websocket_open")
            {
                connectionState = "connected";
                openCompletion?.TrySetResult(true);
                return;
            }
            if (type == "room_websocket_closed")
            {
                var data = WebGLBridge.ParseObject(payload);
                connectionState = "closed";
                closed = true;
                Disconnected?.Invoke(CloseReason(data.Value<int?>("code"), data.Value<string>("reason")));
                return;
            }
            if (type == "room_websocket_error")
            {
                var data = WebGLBridge.ParseObject(payload);
                openCompletion?.TrySetException(new OnlineException(
                    "ROOM_WEBSOCKET_CONNECT_FAILED",
                    data.Value<string>("message") ?? "Room WebSocket failed"));
                return;
            }
            if (type == "room_message") HandleMessage(payload);
        }

        private void HandleMessage(string payload)
        {
            try
            {
                var wrapper = JObject.Parse(payload);
                var channel = wrapper.Value<string>("channel") ?? string.Empty;
                var frameBase64 = wrapper.Value<string>("frame_base64") ?? string.Empty;
                MessageReceived?.Invoke(channel, RoomFrameCodec.Decode(Convert.FromBase64String(frameBase64)));
            }
            catch
            {
                MessageReceived?.Invoke(OnlineProtocol.ControlReliable, new RoomFrame { Type = "__cysj_invalid_envelope" });
            }
        }

        public void Dispose()
        {
            Close("dispose");
            WebGLBridge.Unregister(handle);
        }

        private static string CloseReason(int? code, string reason)
        {
            switch (code ?? 1006)
            {
                case 4001: return "ROOM_WEBSOCKET_AUTH_INVALID";
                case 4003: return "ROOM_WEBSOCKET_AUTH_REJECTED";
                case 4004: return "ROOM_WEBSOCKET_ROOM_NOT_JOINABLE";
                default: return string.IsNullOrWhiteSpace(reason) ? "ROOM_WEBSOCKET_CLOSED" : reason;
            }
        }
    }
}
#endif
