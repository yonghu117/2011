using System;
using System.Threading;
using System.Threading.Tasks;
using Newtonsoft.Json.Linq;

namespace Cysj.Online
{
    /// <summary>Abstracts the Room behavior shared by online WebRTC and the explicit local transport.</summary>
    internal interface IRoomTransport : IDisposable
    {
        event Action<string, RoomFrame> MessageReceived;
        event Action<string> Disconnected;
        Task ConnectAsync(Func<string, JArray, Task<string>> signaling, CancellationToken cancellationToken);
        void Send(string channelName, string type, byte[] payload, long sequence);
        JObject Snapshot();
        void Close(string reason);
    }

    /// <summary>Room WebSocket transport options set by OnlineSocket before ConnectAsync.</summary>
    internal interface IWebSocketRoomTransport
    {
        /// <summary>False only when the server configured the Room WebSocket as the primary transport.</summary>
        bool Degraded { get; set; }

        /// <summary>Adopts a socket already opened to the same server-issued endpoint; returns false when it cannot be used.</summary>
        bool AdoptPreconnect(IRoomWebSocketPreconnect preconnect);
    }

    /// <summary>A Room WebSocket opened before its credential exists; it never sends authentication by itself.</summary>
    internal interface IRoomWebSocketPreconnect : IDisposable
    {
        string Endpoint { get; }
    }
}
