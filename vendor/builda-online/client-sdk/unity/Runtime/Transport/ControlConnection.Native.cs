#if !UNITY_WEBGL || UNITY_EDITOR
using System;
using System.Collections.Concurrent;
using System.IO;
using System.Net.WebSockets;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using Newtonsoft.Json;
using Newtonsoft.Json.Linq;

namespace Cysj.Online
{
    /// <summary>Manages the Gateway WebSocket, request correlation, and async pushes.</summary>
    internal sealed class ControlConnection : IDisposable
    {
        private readonly Uri uri;
        private readonly TimeSpan connectTimeout;
        private readonly TimeSpan requestTimeout;
        private ClientWebSocket socket;
        private readonly ConcurrentDictionary<string, TaskCompletionSource<JToken>> pending = new ConcurrentDictionary<string, TaskCompletionSource<JToken>>();
        private readonly SemaphoreSlim sendLock = new SemaphoreSlim(1, 1);
        private readonly SemaphoreSlim connectLock = new SemaphoreSlim(1, 1);
        private readonly CancellationTokenSource lifetime = new CancellationTokenSource();
        private long sequence;

        internal ControlConnection(string gatewayUrl, TimeSpan connectTimeout, TimeSpan requestTimeout)
        {
            uri = new Uri(gatewayUrl);
            this.connectTimeout = connectTimeout;
            this.requestTimeout = requestTimeout;
        }

        internal event Action<string, JToken> PushReceived;
        internal event Action<int, string> Closed;

        /// <summary>Returns whether the Gateway can currently send control requests.</summary>
        internal bool IsOpen => socket != null && socket.State == WebSocketState.Open;

        /// <summary>Establishes the Gateway control connection and starts the single receive loop.</summary>
        internal async Task ConnectAsync(CancellationToken cancellationToken, TimeSpan? timeoutOverride = null)
        {
            await connectLock.WaitAsync(cancellationToken);
            try
            {
                if (IsOpen) return;
                var candidate = new ClientWebSocket();
                using (var timeout = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken))
                {
                    timeout.CancelAfter(timeoutOverride ?? connectTimeout);
                    try
                    {
                        await candidate.ConnectAsync(uri, timeout.Token);
                    }
                    catch (OperationCanceledException) when (!cancellationToken.IsCancellationRequested)
                    {
                        candidate.Dispose();
                        throw new OnlineException("GATEWAY_TIMEOUT", "Gateway connection timed out");
                    }
                    catch
                    {
                        candidate.Dispose();
                        throw;
                    }
                }
                var previous = Interlocked.Exchange(ref socket, candidate);
                RejectPending("Gateway connection is recovering");
                previous?.Dispose();
                _ = ReceiveLoopAsync(candidate, lifetime.Token);
            }
            finally
            {
                connectLock.Release();
            }
        }

        /// <summary>
        /// Sends a control request and waits for its single response by request_id. When timeoutStartsAfter is set (a request
        /// pipelined behind auth), the response budget starts only once that task settles.
        /// </summary>
        internal async Task<JToken> RequestAsync(string type, JObject payload, CancellationToken cancellationToken, Task timeoutStartsAfter = null)
        {
            if (!IsOpen) throw new OnlineException("GATEWAY_CLOSED", "Gateway is not connected");
            var requestId = Interlocked.Increment(ref sequence).ToString();
            var completion = new TaskCompletionSource<JToken>(TaskCreationOptions.RunContinuationsAsynchronously);
            if (!pending.TryAdd(requestId, completion)) throw new OnlineException("REQUEST_COLLISION", "Control request ID collision");
            using (var timeout = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken))
            {
                var budget = type == "room_leave" ? TimeSpan.FromMilliseconds(2500) : type == "room_private_create" && requestTimeout < TimeSpan.FromSeconds(60) ? TimeSpan.FromSeconds(60) : requestTimeout;
                using (timeout.Token.Register(() => completion.TrySetException(new OnlineException("REQUEST_TIMEOUT", $"Control request timed out: {type}", requestId))))
                {
                    try
                    {
                        await SendAsync(type, payload, requestId, cancellationToken);
                        if (timeoutStartsAfter != null) await Task.WhenAny(timeoutStartsAfter, completion.Task);
                        timeout.CancelAfter(budget);
                        return await completion.Task;
                    }
                    finally
                    {
                        pending.TryRemove(requestId, out _);
                    }
                }
            }
        }

        /// <summary>Sends a local data event without waiting for a response; online Rooms never call this method.</summary>
        internal Task SendEventAsync(string type, JObject payload, CancellationToken cancellationToken)
            => SendAsync(type, payload, string.Empty, cancellationToken);

        /// <summary>Closes the Gateway and terminates requests that are still waiting.</summary>
        internal async Task CloseAsync(string reason)
        {
            var active = socket;
            if (active != null && active.State == WebSocketState.Open)
                await active.CloseAsync(WebSocketCloseStatus.NormalClosure, reason, CancellationToken.None);
        }

        /// <summary>Immediately discards the unusable connection when authentication fails, so that waiting for the close handshake does not block the next recovery.</summary>
        internal void Abort(string reason)
        {
            var active = socket;
            if (active == null) return;
            active.Abort();
            HandleClosed(active, 1006, reason);
        }

        /// <summary>Encodes and sends one control envelope.</summary>
        private async Task SendAsync(string type, JObject payload, string requestId, CancellationToken cancellationToken)
        {
            var envelope = new JObject
            {
                ["type"] = type,
                ["payload"] = payload,
                ["request_id"] = requestId,
            };
            var bytes = Encoding.UTF8.GetBytes(envelope.ToString(Formatting.None));
            await sendLock.WaitAsync(cancellationToken);
            try
            {
                var active = socket;
                if (active == null || active.State != WebSocketState.Open)
                    throw new OnlineException("GATEWAY_CLOSED", "Gateway is not connected");
                await active.SendAsync(new ArraySegment<byte>(bytes), WebSocketMessageType.Text, true, cancellationToken);
            }
            finally
            {
                sendLock.Release();
            }
        }

        /// <summary>Continuously reads complete text messages and rejects binary control frames.</summary>
        private async Task ReceiveLoopAsync(ClientWebSocket active, CancellationToken cancellationToken)
        {
            var buffer = new byte[16 * 1024];
            try
            {
                while (!cancellationToken.IsCancellationRequested && active.State == WebSocketState.Open)
                {
                    using (var stream = new MemoryStream())
                    {
                        WebSocketReceiveResult result;
                        do
                        {
                            result = await active.ReceiveAsync(new ArraySegment<byte>(buffer), cancellationToken);
                            if (result.MessageType == WebSocketMessageType.Close)
                            {
                                HandleClosed(active, (int)(result.CloseStatus ?? WebSocketCloseStatus.Empty), result.CloseStatusDescription ?? string.Empty);
                                return;
                            }
                            stream.Write(buffer, 0, result.Count);
                        } while (!result.EndOfMessage);
                        if (result.MessageType == WebSocketMessageType.Text)
                            HandleMessage(active, Encoding.UTF8.GetString(stream.ToArray()));
                    }
                }
            }
            catch (OperationCanceledException) { }
            catch (Exception exception)
            {
                HandleClosed(active, 1006, exception.Message);
            }
        }

        /// <summary>Terminates only the current connection's requests, ignoring late close events from connections already replaced.</summary>
        private void HandleClosed(ClientWebSocket source, int code, string reason)
        {
            if (!ReferenceEquals(socket, source)) return;
            RejectPending("Gateway connection is closed");
            Closed?.Invoke(code, reason);
        }

        /// <summary>Correlates a message with its request, or hands it to the Socket as an async push.</summary>
        private void HandleMessage(ClientWebSocket source, string text)
        {
            if (!ReferenceEquals(socket, source)) return;
            JObject envelope;
            try { envelope = JObject.Parse(text); }
            catch
            {
                PushReceived?.Invoke(ControlMessages.Error, new JObject { ["code"] = "INVALID_JSON", ["message"] = "Failed to parse control message" });
                return;
            }
            var type = envelope.Value<string>("type") ?? string.Empty;
            var requestId = envelope.Value<string>("request_id") ?? string.Empty;
            var payload = envelope["payload"] ?? new JObject();
            if (type == ControlMessages.Ping)
                _ = SendEventAsync(ControlMessages.Pong, new JObject(), CancellationToken.None);
            if (!string.IsNullOrEmpty(requestId) && pending.TryGetValue(requestId, out var completion))
            {
                if (type == ControlMessages.Error)
                {
                    completion.TrySetException(OnlineException.FromPayload(payload, requestId));
                }
                else completion.TrySetResult(payload);
                return;
            }
            // A late error carrying request_id belongs to the corresponding request that already timed out; it must not masquerade as a global control-plane error push.
            if (type == ControlMessages.Error && !string.IsNullOrEmpty(requestId)) return;
            PushReceived?.Invoke(type, payload);
        }

        /// <summary>Rejects requests on the old connection uniformly so that waiters do not hang until timeout after the connection is replaced.</summary>
        private void RejectPending(string message)
        {
            foreach (var request in pending)
                request.Value.TrySetException(new OnlineException("GATEWAY_CLOSED", message, request.Key));
            pending.Clear();
        }

        /// <summary>Releases the managed resources used by the control connection.</summary>
        public void Dispose()
        {
            lifetime.Cancel();
            lifetime.Dispose();
            sendLock.Dispose();
            connectLock.Dispose();
            socket?.Dispose();
        }
    }
}
#endif
