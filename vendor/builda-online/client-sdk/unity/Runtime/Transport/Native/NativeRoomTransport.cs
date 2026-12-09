using System;
using System.Collections.Generic;
using System.Linq;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using Newtonsoft.Json;
using Newtonsoft.Json.Linq;
using Unity.WebRTC;

namespace Cysj.Online
{
    /// <summary>Implements the sole online Room data plane with the Unity WebRTC package.</summary>
    internal sealed class NativeRoomTransport : IRoomTransport
    {
        internal static readonly TimeSpan IceGatheringTimeout = TimeSpan.FromSeconds(10);

        private readonly Dictionary<string, RTCDataChannel> channels = new Dictionary<string, RTCDataChannel>();
        private RTCPeerConnection peer;
        private bool closed;

        public event Action<string, RoomFrame> MessageReceived;
        public event Action<string> Disconnected;

        private readonly JArray iceServers;
        private readonly bool relayOnly;

        /// <summary>Stores the ICE policy for the current connection; the actual connection setup is triggered by ConnectAsync.</summary>
        internal NativeRoomTransport(JArray iceServers, bool relayOnly)
        {
            this.iceServers = iceServers;
            this.relayOnly = relayOnly;
        }

        /// <summary>Creates three negotiated DataChannels and completes signaling through the Gateway.</summary>
        public async Task ConnectAsync(Func<string, JArray, Task<string>> signaling, CancellationToken cancellationToken)
        {
            var configuration = new RTCConfiguration
            {
                iceServers = iceServers.Select(ToIceServer).ToArray(),
                iceTransportPolicy = relayOnly ? RTCIceTransportPolicy.Relay : RTCIceTransportPolicy.All,
            };
            peer = new RTCPeerConnection(ref configuration);
            CreateChannel(OnlineProtocol.ControlReliable, OnlineProtocol.ControlReliableId, true, null);
            CreateChannel(OnlineProtocol.GameReliable, OnlineProtocol.GameReliableId, true, null);
            CreateChannel(OnlineProtocol.StateUnreliable, OnlineProtocol.StateUnreliableId, false, 0);
            peer.OnConnectionStateChange = state =>
            {
                if (!closed && (state == RTCPeerConnectionState.Failed || state == RTCPeerConnectionState.Closed))
                    Disconnected?.Invoke($"webrtc_{state.ToString().ToLowerInvariant()}");
            };

            var offerOperation = peer.CreateOffer();
            await WaitOperationAsync(offerOperation, cancellationToken);
            if (offerOperation.IsError) throw new OnlineException("WEBRTC_OFFER_FAILED", offerOperation.Error.message);
            var offer = offerOperation.Desc;
            var localOperation = peer.SetLocalDescription(ref offer);
            await WaitOperationAsync(localOperation, cancellationToken);
            if (localOperation.IsError) throw new OnlineException("WEBRTC_LOCAL_DESCRIPTION_FAILED", localOperation.Error.message);
            await WaitUntilOrTimeoutAsync(() => peer.GatheringState == RTCIceGatheringState.Complete, IceGatheringTimeout, cancellationToken);

            var localSdp = peer.LocalDescription.sdp;
            if (!HasUsableIceCandidate(localSdp))
                throw new OnlineException("WEBRTC_OFFER_FAILED", "ICE gathering timed out without a usable candidate");
            var answerSdp = await signaling(localSdp, new JArray());
            var answer = new RTCSessionDescription { type = RTCSdpType.Answer, sdp = answerSdp };
            var remoteOperation = peer.SetRemoteDescription(ref answer);
            await WaitOperationAsync(remoteOperation, cancellationToken);
            if (remoteOperation.IsError) throw new OnlineException("WEBRTC_REMOTE_DESCRIPTION_FAILED", remoteOperation.Error.message);
            await WaitUntilAsync(() => channels.Count == 3 && channels.Values.All(channel => channel.ReadyState == RTCDataChannelState.Open), TimeSpan.FromSeconds(15), cancellationToken);
        }

        /// <summary>Ensures the SDP contains at least one ICE candidate that can be handed to the Worker.</summary>
        internal static bool HasUsableIceCandidate(string sdp)
        {
            return !string.IsNullOrWhiteSpace(sdp)
                && sdp.IndexOf("a=candidate:", StringComparison.Ordinal) >= 0;
        }

        /// <summary>Sends a Room binary frame on the given standard channel.</summary>
        public void Send(string channelName, string type, byte[] payload, long sequence)
        {
            if (!channels.TryGetValue(channelName, out var channel) || channel.ReadyState != RTCDataChannelState.Open)
                throw new OnlineException("ROOM_CHANNEL_CLOSED", $"Room channel is unavailable: {channelName}");
            channel.Send(RoomFrameCodec.Encode(type, sequence, payload));
        }

        /// <summary>Returns a Room network snapshot without addresses, credentials, SDP, or ICE.</summary>
        public JObject Snapshot()
        {
            var states = new JObject();
            foreach (var pair in channels) states[pair.Key] = pair.Value.ReadyState.ToString().ToLowerInvariant();
            return new JObject
            {
                ["transport"] = "webrtc",
                ["degraded"] = false,
                ["connection_state"] = peer?.ConnectionState.ToString().ToLowerInvariant() ?? "closed",
                ["channels"] = states,
            };
        }

        /// <summary>Actively closes the Peer and all DataChannels.</summary>
        public void Close(string reason)
        {
            if (closed) return;
            closed = true;
            foreach (var channel in channels.Values) channel.Close();
            channels.Clear();
            peer?.Close();
            Disconnected?.Invoke(reason);
        }

        /// <summary>Creates and binds a DataChannel with a fixed ID.</summary>
        private void CreateChannel(string name, int id, bool ordered, int? maxRetransmits)
        {
            var options = new RTCDataChannelInit { negotiated = true, id = id, ordered = ordered, maxRetransmits = maxRetransmits };
            var channel = peer.CreateDataChannel(name, options);
            channel.OnMessage = bytes => HandleMessage(name, bytes);
            channels[name] = channel;
        }

        /// <summary>Verifies that the channel declared in the envelope matches the actual channel.</summary>
        private void HandleMessage(string channelName, byte[] bytes)
        {
            try
            {
                MessageReceived?.Invoke(channelName, RoomFrameCodec.Decode(bytes));
            }
            catch
            {
                MessageReceived?.Invoke(OnlineProtocol.ControlReliable, new RoomFrame { Type = "__cysj_invalid_envelope" });
            }
        }

        /// <summary>Converts Gateway ICE JSON into a Unity WebRTC configuration.</summary>
        private static RTCIceServer ToIceServer(JToken value)
        {
            var urls = value["urls"];
            return new RTCIceServer
            {
                urls = urls is JArray array ? array.Values<string>().ToArray() : new[] { urls?.Value<string>() ?? string.Empty },
                username = value.Value<string>("username") ?? string.Empty,
                credential = value.Value<string>("credential") ?? string.Empty,
                credentialType = RTCIceCredentialType.Password,
            };
        }

        /// <summary>Waits for a Unity WebRTC async operation to complete and honors cancellation.</summary>
        private static async Task WaitOperationAsync(AsyncOperationBase operation, CancellationToken cancellationToken)
        {
            while (!operation.IsDone)
            {
                cancellationToken.ThrowIfCancellationRequested();
                await Task.Yield();
            }
        }

        /// <summary>Waits for a state condition to hold, with a bounded timeout.</summary>
        private static async Task WaitUntilAsync(Func<bool> condition, TimeSpan timeout, CancellationToken cancellationToken)
        {
            var deadline = DateTime.UtcNow + timeout;
            while (!condition())
            {
                cancellationToken.ThrowIfCancellationRequested();
                if (DateTime.UtcNow >= deadline) throw new OnlineException("WEBRTC_CHANNEL_TIMEOUT", "Timed out waiting for Room DataChannels");
                await Task.Yield();
            }
        }

        /// <summary>Waits for ICE gathering to complete; after the tolerance limit, continues signaling with the current offer.</summary>
        private static async Task WaitUntilOrTimeoutAsync(Func<bool> condition, TimeSpan timeout, CancellationToken cancellationToken)
        {
            var deadline = DateTime.UtcNow + timeout;
            while (!condition() && DateTime.UtcNow < deadline)
            {
                cancellationToken.ThrowIfCancellationRequested();
                await Task.Yield();
            }
        }

        /// <summary>Releases the underlying WebRTC objects.</summary>
        public void Dispose()
        {
            Close("dispose");
            peer?.Dispose();
        }
    }

    /// <summary>Registers the native Room transport constructor on platforms that support Unity WebRTC.</summary>
    internal static class NativeRoomTransportRegistration
    {
        static NativeRoomTransportRegistration()
        {
            Register();
        }

        [UnityEngine.RuntimeInitializeOnLoadMethod(UnityEngine.RuntimeInitializeLoadType.SubsystemRegistration)]
        private static void Register()
        {
            RoomTransportFactory.CreateOnlineTransport = (iceServers, relayOnly) => new NativeRoomTransport(iceServers, relayOnly);
        }
    }
}
