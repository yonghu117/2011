#if UNITY_WEBGL && !UNITY_EDITOR
using System;
using System.Collections.Concurrent;
using System.Threading;
using System.Threading.Tasks;
using Newtonsoft.Json;
using Newtonsoft.Json.Linq;

namespace Cysj.Online
{
    /// <summary>Manages the Gateway control connection through the browser WebSocket in Unity WebGL.</summary>
    internal sealed class ControlConnection : IDisposable, WebGLBridge.IWebGLBridgeTarget
    {
        private readonly string gatewayUrl;
        private readonly TimeSpan connectTimeout;
        private readonly TimeSpan requestTimeout;
        private readonly ConcurrentDictionary<string, TaskCompletionSource<JToken>> pending = new ConcurrentDictionary<string, TaskCompletionSource<JToken>>();
        private readonly SemaphoreSlim sendLock = new SemaphoreSlim(1, 1);
        private readonly SemaphoreSlim connectLock = new SemaphoreSlim(1, 1);
        private long sequence;
        private bool open;
        private bool disposed;
        private int handle;
        private TaskCompletionSource<bool> connectCompletion;

        internal ControlConnection(string gatewayUrl, TimeSpan connectTimeout, TimeSpan requestTimeout)
        {
            this.gatewayUrl = gatewayUrl;
            this.connectTimeout = connectTimeout;
            this.requestTimeout = requestTimeout;
            handle = WebGLBridge.Register(this);
            WebGLBridge.CysjOnline_SetCallback(WebGLBridge.Callback);
        }

        internal event Action<string, JToken> PushReceived;
        internal event Action<int, string> Closed;

        /// <summary>Returns whether the Gateway can currently send control requests.</summary>
        internal bool IsOpen => open && !disposed;

        /// <summary>Establishes the Gateway control connection; the browser WebSocket does the underlying work.</summary>
        internal async Task ConnectAsync(CancellationToken cancellationToken, TimeSpan? timeoutOverride = null)
        {
            await connectLock.WaitAsync(cancellationToken);
            try
            {
                if (IsOpen) return;
                RejectPending("Gateway connection is recovering");
                connectCompletion = UnityAsync.NewCompletionSource<bool>();
                WebGLBridge.CysjOnline_GatewayConnect(handle, gatewayUrl);
                await UnityAsync.WaitAsync(
                    connectCompletion.Task,
                    timeoutOverride ?? connectTimeout,
                    () => new OnlineException("GATEWAY_TIMEOUT", "Gateway connection timed out"),
                    cancellationToken);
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
            var completion = UnityAsync.NewCompletionSource<JToken>();
            if (!pending.TryAdd(requestId, completion)) throw new OnlineException("REQUEST_COLLISION", "Control request ID collision");
            try
            {
                await SendAsync(type, payload, requestId, cancellationToken);
                if (timeoutStartsAfter != null)
                    await UnityAsync.TryWaitAsync(completion.Task, Timeout.InfiniteTimeSpan, cancellationToken, timeoutStartsAfter);
                return await UnityAsync.WaitAsync(
                    completion.Task,
                    (type == "room_leave" ? TimeSpan.FromMilliseconds(2500) : type == "room_private_create" && requestTimeout < TimeSpan.FromSeconds(60) ? TimeSpan.FromSeconds(60) : requestTimeout),
                    () => new OnlineException("REQUEST_TIMEOUT", $"Control request timed out: {type}", requestId),
                    cancellationToken);
            }
            finally
            {
                pending.TryRemove(requestId, out _);
            }
        }

        /// <summary>Sends a local data event without waiting for a response; online Rooms never call this method.</summary>
        internal Task SendEventAsync(string type, JObject payload, CancellationToken cancellationToken)
            => SendAsync(type, payload, string.Empty, cancellationToken);

        /// <summary>Closes the Gateway and terminates requests that are still waiting.</summary>
        internal Task CloseAsync(string reason)
        {
            if (disposed) return Task.CompletedTask;
            WebGLBridge.CysjOnline_GatewayClose(handle, reason ?? string.Empty);
            return Task.CompletedTask;
        }

        /// <summary>Immediately discards the unusable connection when authentication fails.</summary>
        internal void Abort(string reason)
        {
            if (disposed) return;
            WebGLBridge.CysjOnline_GatewayClose(handle, reason ?? string.Empty);
            HandleClosed(1006, reason);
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
            await sendLock.WaitAsync(cancellationToken);
            try
            {
                if (!IsOpen) throw new OnlineException("GATEWAY_CLOSED", "Gateway is not connected");
                WebGLBridge.CysjOnline_GatewaySend(handle, envelope.ToString(Formatting.None));
            }
            finally
            {
                sendLock.Release();
            }
        }

        /// <summary>Receives browser WebSocket events and restores them into SDK control messages.</summary>
        public void HandleBridgeEvent(string type, string payload)
        {
            if (type == "gateway_open")
            {
                open = true;
                connectCompletion?.TrySetResult(true);
                return;
            }
            if (type == "gateway_closed")
            {
                var data = WebGLBridge.ParseObject(payload);
                HandleClosed(data.Value<int?>("code") ?? 1006, data.Value<string>("reason") ?? string.Empty);
                return;
            }
            if (type == "gateway_error")
            {
                var data = WebGLBridge.ParseObject(payload);
                connectCompletion?.TrySetException(new OnlineException("GATEWAY_CONNECT_FAILED", data.Value<string>("message") ?? "Gateway connection failed"));
                PushReceived?.Invoke(ControlMessages.Error, new JObject { ["code"] = "GATEWAY_ERROR", ["message"] = data.Value<string>("message") ?? "Gateway error" });
                return;
            }
            if (type == "gateway_message") HandleMessage(payload);
        }

        /// <summary>Correlates a message with its request, or hands it to the Socket as an async push.</summary>
        private void HandleMessage(string text)
        {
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
            if (type == ControlMessages.Error && !string.IsNullOrEmpty(requestId)) return;
            PushReceived?.Invoke(type, payload);
        }

        /// <summary>Terminates the requests of the current connection.</summary>
        private void HandleClosed(int code, string reason)
        {
            if (!open && connectCompletion != null)
                connectCompletion.TrySetException(new OnlineException("GATEWAY_CONNECT_FAILED", reason ?? "Gateway connection failed"));
            open = false;
            RejectPending("Gateway connection is closed");
            Closed?.Invoke(code, reason ?? string.Empty);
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
            if (disposed) return;
            disposed = true;
            WebGLBridge.CysjOnline_GatewayClose(handle, "dispose");
            WebGLBridge.Unregister(handle);
            sendLock.Dispose();
            connectLock.Dispose();
        }
    }
}
#endif
