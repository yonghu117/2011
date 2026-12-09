using System;
using Newtonsoft.Json.Linq;

namespace Cysj.Online
{
    /// <summary>Creates the online Room data-plane transport for the current Unity target platform.</summary>
    internal static class RoomTransportFactory
    {
        internal static Func<JArray, bool, IRoomTransport> CreateOnlineTransport =
#if UNITY_WEBGL && !UNITY_EDITOR
            (iceServers, relayOnly) => new WebGLRoomTransport(iceServers, relayOnly);
#else
            (_, _) => throw new OnlineException("UNITY_WEBRTC_UNAVAILABLE", "Current build is missing the native Unity WebRTC adapter");
#endif

        /// <summary>Creates a standalone Room WebSocket transport, supporting both the Game-level direct WebSocket mode and WebRTC takeover.</summary>
        internal static Func<JObject, IRoomTransport> CreateWebSocketTransport =
#if UNITY_WEBGL && !UNITY_EDITOR
            websocketTransport => new WebGLWebSocketRoomTransport(websocketTransport);
#else
            websocketTransport => new NativeWebSocketRoomTransport(websocketTransport);
#endif

        /// <summary>
        /// Opens a Room WebSocket early for the reconnect path; null means the platform cannot pre-open
        /// (Unity WebGL keeps the browser socket inside the jslib bridge and connects only with the credential).
        /// </summary>
        internal static Func<string, int, IRoomWebSocketPreconnect> CreateWebSocketPreconnect =
#if UNITY_WEBGL && !UNITY_EDITOR
            null;
#else
            (endpoint, maxIdleMilliseconds) => new NativeRoomWebSocketPreconnect(endpoint, maxIdleMilliseconds);
#endif
    }
}
