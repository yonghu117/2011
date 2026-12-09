#if UNITY_WEBGL && !UNITY_EDITOR
using System;
using System.Collections.Generic;
using System.Runtime.InteropServices;
using AOT;
using Newtonsoft.Json;
using Newtonsoft.Json.Linq;

namespace Cysj.Online
{
    /// <summary>Connects the Unity WebGL C# SDK with the browser WebSocket/WebRTC plugin.</summary>
    internal static class WebGLBridge
    {
        private static readonly Dictionary<int, IWebGLBridgeTarget> Targets = new Dictionary<int, IWebGLBridgeTarget>();
        private static int nextHandle;

        internal interface IWebGLBridgeTarget
        {
            void HandleBridgeEvent(string type, string payload);
        }

        internal static int Register(IWebGLBridgeTarget target)
        {
            var handle = ++nextHandle;
            Targets[handle] = target;
            return handle;
        }

        internal static void Unregister(int handle)
        {
            Targets.Remove(handle);
        }

        /// <summary>Receives async events for a given instance from the browser plugin.</summary>
        [MonoPInvokeCallback(typeof(BridgeEventCallback))]
        private static void ReceiveBridgeEvent(int handle, string type, string payload)
        {
            if (Targets.TryGetValue(handle, out var target))
                target.HandleBridgeEvent(type ?? string.Empty, payload ?? string.Empty);
        }

        private static readonly BridgeEventCallback CallbackInstance = ReceiveBridgeEvent;

        internal static BridgeEventCallback Callback => CallbackInstance;

        internal static JObject ParseObject(string payload)
        {
            if (string.IsNullOrWhiteSpace(payload)) return new JObject();
            try { return JObject.Parse(payload); }
            catch (JsonException) { return new JObject { ["raw"] = payload }; }
        }

        internal delegate void BridgeEventCallback(int handle, string type, string payload);

        [DllImport("__Internal")]
        internal static extern void CysjOnline_SetCallback(BridgeEventCallback callback);

        [DllImport("__Internal")]
        internal static extern void CysjOnline_GatewayConnect(int handle, string url);

        [DllImport("__Internal")]
        internal static extern void CysjOnline_GatewaySend(int handle, string text);

        [DllImport("__Internal")]
        internal static extern void CysjOnline_GatewayClose(int handle, string reason);

        [DllImport("__Internal")]
        internal static extern void CysjOnline_RoomConnect(int handle, string iceServersJson, int relayOnly);

        [DllImport("__Internal")]
        internal static extern void CysjOnline_RoomSetRemoteAnswer(int handle, string answerSdp);

        [DllImport("__Internal")]
        internal static extern void CysjOnline_RoomSend(int handle, string channelName, string frameBase64);

        [DllImport("__Internal")]
        internal static extern void CysjOnline_RoomClose(int handle, string reason);

        [DllImport("__Internal")]
        internal static extern void CysjOnline_RoomWebSocketConnect(int handle, string url, string authJson);

        [DllImport("__Internal")]
        internal static extern void CysjOnline_RoomWebSocketSend(int handle, string channelName, string frameBase64);

        [DllImport("__Internal")]
        internal static extern void CysjOnline_RoomWebSocketClose(int handle, string reason);

        [DllImport("__Internal")]
        internal static extern int CysjOnline_ChatGroupAvailable();

        [DllImport("__Internal")]
        internal static extern void CysjOnline_ChatGroupRequest(int handle, int requestId, string command, string groupId, int teamId);

        [DllImport("__Internal")]
        internal static extern int CysjOnline_HostRoomAvailable();

        [DllImport("__Internal")]
        internal static extern void CysjOnline_HostRoomRequest(int handle, int requestId, string command, string roomId);

        [DllImport("__Internal")]
        internal static extern int CysjOnline_HostRoomInviteAvailable();

        [DllImport("__Internal")]
        internal static extern void CysjOnline_HostRoomInviteTake(int handle, int requestId, int timeoutMs);

        [DllImport("__Internal")]
        internal static extern int CysjOnline_ChatMessageSubscribe(int handle);

        [DllImport("__Internal")]
        internal static extern void CysjOnline_ChatMessageUnsubscribe(int handle);
    }
}
#endif
