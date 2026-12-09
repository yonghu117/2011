#if !UNITY_WEBGL || UNITY_EDITOR
using System;
using System.Diagnostics;
using System.Net.WebSockets;
using System.Threading;
using System.Threading.Tasks;

namespace Cysj.Online
{
    /// <summary>
    /// Opens a native Room WebSocket to an endpoint the server already issued while a fresh credential is requested.
    /// It never sends authentication; the socket is handed over only for the same endpoint while connecting or freshly open.
    /// </summary>
    internal sealed class NativeRoomWebSocketPreconnect : IRoomWebSocketPreconnect
    {
        /// <summary>Default longest local idle time after open; the server closes unauthenticated sockets after a short window.</summary>
        internal const int DefaultMaxIdleMilliseconds = 2000;
        private static readonly TimeSpan ReleaseCloseTimeout = TimeSpan.FromSeconds(1);
        private readonly int maxIdleMilliseconds;
        private readonly CancellationTokenSource lifetime = new CancellationTokenSource();
        private readonly Stopwatch openedFor = new Stopwatch();
        private ClientWebSocket socket;
        private Task connectTask;
        private int taken;

        internal NativeRoomWebSocketPreconnect(string endpoint, int maxIdleMilliseconds = DefaultMaxIdleMilliseconds)
        {
            Endpoint = endpoint ?? string.Empty;
            this.maxIdleMilliseconds = maxIdleMilliseconds;
            if (!Uri.TryCreate(Endpoint, UriKind.Absolute, out var uri) || (uri.Scheme != "wss" && uri.Scheme != "ws")) return;
            try
            {
                socket = new ClientWebSocket();
                connectTask = ConnectAsync(socket, uri);
            }
            catch
            {
                socket = null;
                connectTask = null;
            }
        }

        public string Endpoint { get; }

        private async Task ConnectAsync(ClientWebSocket target, Uri uri)
        {
            await target.ConnectAsync(uri, lifetime.Token);
            openedFor.Start();
        }

        /// <summary>Hands over the socket and its pending connect when still usable; any other outcome releases it.</summary>
        internal bool TryTake(string endpoint, out ClientWebSocket handed, out Task pendingConnect)
        {
            handed = null;
            pendingConnect = null;
            if (Interlocked.Exchange(ref taken, 1) != 0 || socket == null || connectTask == null) return false;
            var connecting = !connectTask.IsCompleted;
            var freshOpen = connectTask.Status == TaskStatus.RanToCompletion
                && socket.State == WebSocketState.Open
                && openedFor.ElapsedMilliseconds <= maxIdleMilliseconds;
            if (endpoint != Endpoint || !(connecting || freshOpen))
            {
                Release();
                return false;
            }
            handed = socket;
            pendingConnect = connectTask;
            socket = null;
            connectTask = null;
            return true;
        }

        /// <summary>Releases an unused socket; safe to call more than once.</summary>
        public void Dispose()
        {
            Interlocked.Exchange(ref taken, 1);
            Release();
        }

        private void Release()
        {
            var unused = socket;
            var pendingConnect = connectTask;
            socket = null;
            connectTask = null;
            pendingConnect?.ContinueWith(task => { _ = task.Exception; }, TaskScheduler.Default);
            if (unused == null) return;
            if (pendingConnect != null && pendingConnect.Status == TaskStatus.RanToCompletion && unused.State == WebSocketState.Open)
            {
                // A normal close avoids a TCP reset that the server would log as a receive failure for every unused pre-open.
                _ = CloseGracefullyAsync(unused);
                return;
            }
            try { lifetime.Cancel(); } catch { }
            try { unused.Abort(); unused.Dispose(); } catch { }
        }

        private static async Task CloseGracefullyAsync(ClientWebSocket unused)
        {
            using (var timeout = new CancellationTokenSource(ReleaseCloseTimeout))
            {
                try { await unused.CloseAsync(WebSocketCloseStatus.NormalClosure, "preconnect_unused", timeout.Token); }
                catch { try { unused.Abort(); } catch { } }
            }
            try { unused.Dispose(); } catch { }
        }
    }
}
#endif
