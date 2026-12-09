using System;
using System.Threading;
using System.Threading.Tasks;
using Newtonsoft.Json.Linq;

namespace Cysj.Online
{
    /// <summary>Explicit loopback WebSocket transport used only by the open-source Room Mock.</summary>
    internal sealed class LocalRoomTransport : IRoomTransport
    {
        private readonly ControlConnection control;
        private readonly string roomId;
        private bool closed;

        internal LocalRoomTransport(ControlConnection control, string roomId)
        {
            this.control = control;
            this.roomId = roomId;
        }

        public event Action<string, RoomFrame> MessageReceived;
        public event Action<string> Disconnected;

        /// <summary>The local transport performs no WebRTC signaling.</summary>
        public Task ConnectAsync(Func<string, JArray, Task<string>> signaling, CancellationToken cancellationToken)
            => Task.CompletedTask;

        /// <summary>Sends local gameplay messages through the explicit local_room_data envelope.</summary>
        public void Send(string channelName, string type, byte[] payload, long sequence)
        {
            if (closed) throw new OnlineException("LOCAL_ROOM_CLOSED", "Local Room is closed");
            _ = control.SendEventAsync(ControlMessages.LocalRoomData, new JObject
            {
                ["match_id"] = roomId,
                ["channel"] = channelName,
                ["frame_base64"] = Convert.ToBase64String(RoomFrameCodec.Encode(type, sequence, payload)),
            }, CancellationToken.None);
        }

        /// <summary>Injects gameplay envelopes pushed by the local Mock.</summary>
        internal void Receive(string channelName, string frameBase64)
        {
            if (!closed) MessageReceived?.Invoke(channelName, RoomFrameCodec.Decode(Convert.FromBase64String(frameBase64)));
        }

        /// <summary>Returns a network snapshot explicitly marked as local loopback transport.</summary>
        public JObject Snapshot() => new JObject
        {
            ["transport"] = "local_mock_websocket",
            ["degraded"] = false,
            ["room_runtime"] = "language_mock",
            ["connection_state"] = closed ? "closed" : "connected",
            ["channels"] = new JObject(),
        };

        /// <summary>Notifies the local Mock that the Room is being left, and closes the transport.</summary>
        public void Close(string reason)
        {
            if (closed) return;
            closed = true;
            if (reason != "server_close")
                _ = control.SendEventAsync(ControlMessages.LocalRoomLeave, new JObject { ["match_id"] = roomId }, CancellationToken.None);
            Disconnected?.Invoke(reason);
        }

        /// <summary>Releases the local transport.</summary>
        public void Dispose() => Close("dispose");
    }
}
