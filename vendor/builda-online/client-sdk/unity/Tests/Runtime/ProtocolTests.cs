using System;
using System.IO;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Newtonsoft.Json.Linq;
using NUnit.Framework;

namespace Cysj.Online.Tests
{
    public sealed class ProtocolTests
    {
        private sealed class FakeRoomTransport : IRoomTransport
        {
            public event Action<string, RoomFrame> MessageReceived;
            public event Action<string> Disconnected;

            public Task ConnectAsync(Func<string, JArray, Task<string>> signaling, CancellationToken cancellationToken) => Task.CompletedTask;
            public void Send(string channelName, string type, byte[] payload, long sequence) { }
            public JObject Snapshot() => new JObject();
            public void Close(string reason) => Disconnected?.Invoke(reason);
            public void Dispose() { }
        }

        /// <summary>Prevents the Unity SDK from drifting away from the fixed three-channel protocol.</summary>
        [Test]
        public void UsesFixedRoomChannels()
        {
            Assert.That(OnlineProtocol.ClientProtocolVersion, Is.EqualTo(1));
            Assert.That(OnlineProtocol.ControlReliableId, Is.EqualTo(1));
            Assert.That(OnlineProtocol.GameReliableId, Is.EqualTo(2));
            Assert.That(OnlineProtocol.StateUnreliableId, Is.EqualTo(3));
            Assert.That(OnlineProtocol.TransportLeave, Is.EqualTo("__cysj_room_leave"));
            Assert.That(OnlineProtocol.TransportLeft, Is.EqualTo("__cysj_room_left"));
            Assert.That(OnlineProtocol.ControlUpstreamErrorCode, Is.EqualTo("2002"));
            Assert.That(OnlineProtocol.ClientServerVersionUnsupportedErrorCode, Is.EqualTo("2003"));
            Assert.That(ControlMessages.MatchJoinRoom, Is.EqualTo("match_join_room_v2"));
            Assert.That(ControlMessages.MatchJoinPool, Is.EqualTo("match_join_pool_v2"));
            Assert.That(ControlMessages.MatchJoinRankPool, Is.EqualTo("match_join_rank_pool_v2"));
        }

        /// <summary>WSS may be triggered only by an explicit WebRTC failure and must use the complete short-lived material issued by the Gateway.</summary>
        [Test]
        public void TransportFallbackKeepsFailureAndCredentialFences()
        {
            Assert.That(
                OnlineSocket.IsWebRtcFallbackEligible(new OnlineException("WEBRTC_CHANNEL_TIMEOUT", "timeout")),
                Is.True);
            Assert.That(
                OnlineSocket.IsWebRtcFallbackEligible(new OnlineException("ROOM_SIGNALING_FAILED", "signaling")),
                Is.False);
            Assert.That(
                OnlineSocket.IsWebRtcFallbackEligible(new OnlineException("AUTH_FAILED", "auth")),
                Is.False);
            Assert.That(
                OnlineSocket.RoomTransportDisconnectError("ROOM_WEBSOCKET_AUTH_REJECTED").Code,
                Is.EqualTo("ROOM_WEBSOCKET_AUTH_REJECTED"));
            Assert.That(
                OnlineSocket.RoomTransportDisconnectError("websocket_1006").Code,
                Is.EqualTo("ROOM_TRANSPORT_DISCONNECTED"));

            var issued = new JObject
            {
                ["degraded_transport"] = new JObject
                {
                    ["transport"] = "websocket_degraded",
                    ["endpoint"] = "wss://room.invalid/room/cysj-room-worker-0",
                    ["room_id"] = "room-1",
                    ["token"] = "short-lived-token",
                    ["transport_epoch"] = 4,
                },
            };
            Assert.That(OnlineSocket.TryGetWebSocketTransport(issued, out var degraded), Is.True);
            Assert.That(degraded.Value<long>("transport_epoch"), Is.EqualTo(4));
            issued["degraded_transport"]["endpoint"] = "https://invalid.example";
            Assert.That(OnlineSocket.TryGetWebSocketTransport(issued, out _), Is.False);

            Assert.That(NativeWebSocketRoomTransport.ChannelId(OnlineProtocol.ControlReliable), Is.EqualTo(1));
            Assert.That(NativeWebSocketRoomTransport.ChannelName(3), Is.EqualTo(OnlineProtocol.StateUnreliable));
        }

        /// <summary>The WebGL bridge must keep standalone WSS in a table separate from Gateway/Peer, and cap the unreliable state backlog.</summary>
        [Test]
        public void WebGlFallbackBridgeUsesIndependentBoundedRoomSocket()
        {
            var root = FindUnitySdkRoot();
            var bridge = File.ReadAllText(Path.Combine(root, "Runtime", "Plugins", "WebGL", "CysjOnlineWebGL.jslib"));
            Assert.That(bridge, Does.Contain("websocketRooms: {}"));
            Assert.That(bridge, Does.Contain("CysjOnline_RoomWebSocketConnect__deps"));
            Assert.That(bridge, Does.Contain("channelName === \"state_unreliable\" && socket.bufferedAmount > 262144"));
            Assert.That(bridge, Does.Contain("socket.bufferedAmount > 1048576"));
        }

        /// <summary>The public JSON helper must preserve UTF-8 data and support decoding a RoomMessage directly.</summary>
        [Test]
        public void RoomJsonRoundTripsUtf8Payload()
        {
            var encoded = RoomJson.Encode(new { message = "你好，Room", score = 7 });
            var decoded = RoomJson.Decode<JObject>(encoded);
            var message = new RoomMessage { Data = encoded };

            Assert.That(decoded.Value<string>("message"), Is.EqualTo("你好，Room"));
            Assert.That(decoded.Value<int>("score"), Is.EqualTo(7));
            Assert.That(message.Json<JObject>().Value<int>("score"), Is.EqualTo(7));
            Assert.Throws<Newtonsoft.Json.JsonReaderException>(() => RoomJson.Decode<JObject>(new byte[] { 0x7b }));
        }

        /// <summary>Gateway cold connections must have a uniform, bounded default wait budget.</summary>
        [Test]
        public void UsesThirtySecondGatewayConnectTimeout()
        {
            var config = new OnlineClientConfig();
            Assert.That(config.GatewayConnectTimeout, Is.EqualTo(TimeSpan.FromSeconds(30)));
            Assert.That(config.GatewayRecoveryConnectTimeout, Is.EqualTo(TimeSpan.FromSeconds(5)));
            Assert.That(config.GatewayRecoveryAttempts, Is.EqualTo(3));
        }

        /// <summary>After a half-open Gateway times out, the transport must be discarded first, and only safe requests are replayed, boundedly.</summary>
        [Test]
        public void HalfOpenGatewayRecoveryKeepsReplayPolicyExplicit()
        {
            var root = FindUnitySdkRoot();
            var socket = File.ReadAllText(Path.Combine(root, "Runtime", "Client", "OnlineSocket.cs"));
            Assert.That(socket, Does.Contain("control.Abort(\"request_timeout\")"));
            Assert.That(socket, Does.Contain("ControlRequestPolicy.ReplayOnce"));
            Assert.That(socket, Does.Contain("CONTROL_OUTCOME_UNKNOWN"));
            Assert.That(socket, Does.Contain("RequestAsync(type, payload, cancellationToken)"));
        }

        /// <summary>Requeue and cancel races must be recognized as errors that let settling continue, and the settle budget is bounded.</summary>
        [Test]
        public void TicketSettlementRecognisesRequeueAndCancelRaces()
        {
            Assert.That(OnlineSocket.IsRequeuedMatchTicketException(new OnlineException("MATCH_ROOM_NOT_READY", "waiting")), Is.True);
            Assert.That(OnlineSocket.IsRequeuedMatchTicketException(new OnlineException("WEBRTC_CHANNEL_TIMEOUT", "timeout")), Is.False);
            foreach (var code in new[] { "MATCH_TICKET_STALE", "MATCH_ASSIGNMENT_STALE", "MATCH_TICKET_MOVING" })
                Assert.That(OnlineSocket.IsMatchTicketCancelRaceException(new OnlineException(code, code)), Is.True, code);
            Assert.That(OnlineSocket.IsMatchTicketCancelRaceException(new OnlineException("MATCH_TICKET_NOT_FOUND", "gone")), Is.False);

            var startedAt = DateTimeOffset.FromUnixTimeMilliseconds(1_000_000);
            Assert.That(
                OnlineSocket.MatchSettleDeadline(new JObject(), startedAt),
                Is.EqualTo(startedAt + TimeSpan.FromSeconds(90)));
            var lateDeadline = startedAt + TimeSpan.FromSeconds(200);
            Assert.That(
                OnlineSocket.MatchSettleDeadline(new JObject
                {
                    ["confirm_deadline_at_millis"] = lateDeadline.ToUnixTimeMilliseconds(),
                }, startedAt),
                Is.EqualTo(lateDeadline + TimeSpan.FromSeconds(30)));

            var root = FindUnitySdkRoot();
            var socket = File.ReadAllText(Path.Combine(root, "Runtime", "Client", "OnlineSocket.cs"));
            Assert.That(socket, Does.Contain("public async Task<OnlineRoom> WaitAndConnectMatchedRoomAsync("));
            Assert.That(socket, Does.Contain("public async Task<JObject> SettleMatchTicketAsync("));
            Assert.That(socket, Does.Contain("$\"{operationKey}-round-{round}\""));
            Assert.That(socket, Does.Contain("public async Task<OnlineRoom> CreateAndConnectPrivateRoomAsync("));
            Assert.That(socket, Does.Not.Contain("TransferPrivateRoomOwnerAsync"), "private Room no longer has owner transfer");
        }

        /// <summary>The ICE gathering budget must leave signaling time for the short-lived Room connection credential.</summary>
        [Test]
        public void IceGatheringTimeoutLeavesCredentialSignalingBudget()
        {
            Assert.That(NativeRoomTransport.IceGatheringTimeout, Is.EqualTo(TimeSpan.FromSeconds(10)));
            Assert.That(NativeRoomTransport.HasUsableIceCandidate("v=0\r\n"), Is.False);
            Assert.That(
                NativeRoomTransport.HasUsableIceCandidate("v=0\r\na=candidate:1 1 udp 1 192.0.2.1 10000 typ host\r\n"),
                Is.True
            );
            var root = FindUnitySdkRoot();
            var webGlBridge = File.ReadAllText(Path.Combine(root, "Runtime", "Plugins", "WebGL", "CysjOnlineWebGL.jslib"));
            Assert.That(webGlBridge, Does.Contain("setTimeout(finish, 10000)"));
            Assert.That(webGlBridge, Does.Contain("ICE gathering timed out without a usable candidate"));
        }

        /// <summary>The main Unity SDK assembly must be usable on WebGL; only the native WebRTC adapter excludes WebGL.</summary>
        [Test]
        public void UnitySdkKeepsWebGLInsideCSharpPackage()
        {
            var root = FindUnitySdkRoot();
            var mainAsmdef = File.ReadAllText(Path.Combine(root, "Runtime", "Cysj.Online.asmdef"));
            var nativeAsmdef = File.ReadAllText(Path.Combine(root, "Runtime", "Transport", "Native", "Cysj.Online.NativeWebRTC.asmdef"));
            Assert.That(mainAsmdef, Does.Not.Contain("\"Unity.WebRTC\""));
            Assert.That(mainAsmdef, Does.Not.Contain("\"excludePlatforms\": [\"WebGL\"]"));
            Assert.That(nativeAsmdef, Does.Contain("\"Unity.WebRTC\""));
            Assert.That(nativeAsmdef, Does.Contain("\"excludePlatforms\": [\"WebGL\"]"));
            Assert.That(File.Exists(Path.Combine(root, "Runtime", "Plugins", "WebGL", "CysjOnlineWebGL.jslib")), Is.True);
        }

        /// <summary>Room migration must advance the generation and Presence fences before reconnecting.</summary>
        [Test]
        public void RoomMigrationAdvancesFencesBeforeReconnect()
        {
            var socket = new OnlineSocket(new OnlineClientConfig
            {
                GatewayUrl = "wss://gateway.invalid/ws",
                GameId = "game-1",
                DefaultQueueName = "default",
            });
            var transport = new FakeRoomTransport();
            var credential = new JObject
            {
                ["room_id"] = "room-migrate",
                ["room_generation"] = 4,
                ["presence_epoch"] = 2,
            };
            socket.rooms["room-migrate"] = new OnlineSocket.RoomEntry
            {
                Transport = transport,
                Issued = new JObject { ["credential"] = credential },
            };
            RoomTransferStartedEvent started = null;
            socket.RoomTransferStarted += value => started = value;

            var applied = socket.TryApplyRoomMigrationFence(
                "room-migrate",
                new JObject { ["generation"] = 5, ["presence_epoch"] = 3 },
                out var sourceTransport);

            Assert.That(applied, Is.True);
            Assert.That(sourceTransport, Is.SameAs(transport));
            Assert.That(credential.Value<long>("room_generation"), Is.EqualTo(5));
            Assert.That(credential.Value<long>("presence_epoch"), Is.EqualTo(3));
            Assert.That(started, Is.Not.Null);
            Assert.That(started.RoomId, Is.EqualTo("room-migrate"));
            Assert.That(started.TargetGeneration, Is.EqualTo(5));
            var staleApplied = socket.TryApplyRoomMigrationFence(
                "room-migrate",
                new JObject { ["generation"] = 4, ["presence_epoch"] = 9 },
                out _);
            Assert.That(staleApplied, Is.False);
            Assert.That(credential.Value<long>("room_generation"), Is.EqualTo(5));
            Assert.That(credential.Value<long>("presence_epoch"), Is.EqualTo(3));
            socket.Dispose();
        }

        private sealed class RecordingChatGroupBridge : IHostChatGroupBridge
        {
            public bool IsAvailable { get; set; } = true;
            public System.Collections.Generic.List<string> Calls { get; } = new System.Collections.Generic.List<string>();
            public HostChatGroupResponse FailNext { get; set; }
            public Action<HostChatMessage> Handler { get; private set; }
            public int Subscriptions { get; private set; }

            public IDisposable SubscribeMessages(Action<HostChatMessage> handler)
            {
                Handler = handler;
                Subscriptions += 1;
                return new Unsubscriber(this, handler);
            }

            private sealed class Unsubscriber : IDisposable
            {
                private readonly RecordingChatGroupBridge bridge;
                private readonly Action<HostChatMessage> handler;
                internal Unsubscriber(RecordingChatGroupBridge bridge, Action<HostChatMessage> handler) { this.bridge = bridge; this.handler = handler; }
                public void Dispose() { if (bridge.Handler == handler) bridge.Handler = null; }
            }

            public Task<HostChatGroupResponse> RequestAsync(string command, string groupId, int teamId, TimeSpan timeout, CancellationToken cancellationToken)
            {
                Calls.Add($"{command}:{groupId}:{teamId}");
                if (FailNext != null)
                {
                    var failure = FailNext;
                    FailNext = null;
                    return Task.FromResult(failure);
                }
                return Task.FromResult(HostChatGroupResponse.Success());
            }

            public bool IsRoomNotificationAvailable { get; set; } = true;
            public System.Collections.Generic.List<string> RoomCalls { get; } = new System.Collections.Generic.List<string>();

            public Task<HostChatGroupResponse> NotifyRoomAsync(string command, string roomId, TimeSpan timeout, CancellationToken cancellationToken)
            {
                RoomCalls.Add($"{command}:{roomId}");
                return Task.FromResult(HostChatGroupResponse.Success());
            }

            public bool IsRoomInviteAvailable { get; set; } = true;
            public System.Collections.Generic.Queue<HostRoomInviteResponse> InviteResponses { get; } = new System.Collections.Generic.Queue<HostRoomInviteResponse>();
            public int InviteTakes { get; private set; }

            public Task<HostRoomInviteResponse> TakeRoomInviteAsync(TimeSpan timeout, CancellationToken cancellationToken)
            {
                InviteTakes += 1;
                return Task.FromResult(InviteResponses.Count > 0 ? InviteResponses.Dequeue() : HostRoomInviteResponse.Success(null));
            }
        }

        /// <summary>The launch invitation is returned only once; Available=false when the host lacks the capability or the bridge is unavailable, and a host rejection passes through a stable error code.</summary>
        [Test]
        public void TakeRoomInviteIsOneShotAndDegrades()
        {
            var bridge = new RecordingChatGroupBridge();
            bridge.InviteResponses.Enqueue(HostRoomInviteResponse.Success(new RoomInvite
            {
                RoomId = "room-9",
                Inviter = new RoomInviter { Id = "r9", Name = "N9", Avatar = "https://a/9.png" },
            }));
            bridge.InviteResponses.Enqueue(HostRoomInviteResponse.Success(null));
            bridge.InviteResponses.Enqueue(HostRoomInviteResponse.Failure("HOST_UNAVAILABLE", "no host"));
            bridge.InviteResponses.Enqueue(HostRoomInviteResponse.Failure("BAD_RESPONSE", "broken"));
            var socket = CreateChatGroupSocket(bridge);

            var first = Sync(socket.TakeRoomInviteAsync());
            Assert.That(first.Available, Is.True);
            Assert.That(first.Invite.RoomId, Is.EqualTo("room-9"));
            Assert.That(first.Invite.Inviter.Id, Is.EqualTo("r9"));
            Assert.That(first.Invite.Inviter.Name, Is.EqualTo("N9"));
            Assert.That(first.Invite.Inviter.Avatar, Is.EqualTo("https://a/9.png"));
            var second = Sync(socket.TakeRoomInviteAsync());
            Assert.That(second.Available, Is.True);
            Assert.That(second.Invite, Is.Null);
            var noHost = Sync(socket.TakeRoomInviteAsync());
            Assert.That(noHost.Available, Is.False);
            var rejected = Assert.Throws<OnlineException>(() => Sync(socket.TakeRoomInviteAsync()));
            Assert.That(rejected.Code, Is.EqualTo("BAD_RESPONSE"));
            Assert.That(bridge.InviteTakes, Is.EqualTo(4));

            bridge.IsRoomInviteAvailable = false;
            var silent = Sync(socket.TakeRoomInviteAsync());
            Assert.That(silent.Available, Is.False);
            Assert.That(bridge.InviteTakes, Is.EqualTo(4), "must not send requests when the host lacks invite capability");
            socket.Dispose();
        }

        /// <summary>Builds a Room entry that has not yet received room_joined, to verify the first-entry notification.</summary>
        private static OnlineSocket CreateJoiningSocket(RecordingChatGroupBridge bridge, params string[] roomIds)
        {
            var socket = CreateChatGroupSocket(bridge);
            foreach (var roomId in roomIds)
            {
                socket.rooms[roomId] = new OnlineSocket.RoomEntry
                {
                    Transport = new FakeRoomTransport(),
                    Issued = new JObject { ["credential"] = new JObject { ["room_id"] = roomId, ["room_generation"] = 1 } },
                };
            }
            return socket;
        }

        private static RoomFrame RoomJoinedFrame(int sequence) => new RoomFrame
        {
            Type = "room_joined",
            Sequence = sequence,
            Payload = RoomFrameCodec.EncodeJson(new JObject { ["generation"] = 1, ["session_id"] = $"s-{sequence}", ["presences"] = new JArray() }),
        };

        /// <summary>The first room_joined auto-notifies the host of enterRoom without repeating on reconnect; Room close, reconnect grace exhaustion, and Socket close each notify leaveRoom once.</summary>
        [Test]
        public void HostRoomPresenceFollowsRoomLifecycle()
        {
            var bridge = new RecordingChatGroupBridge();
            var socket = CreateJoiningSocket(bridge, "room-closed", "room-timeout", "room-socket");
            foreach (var roomId in new[] { "room-closed", "room-timeout", "room-socket" })
            {
                var joined = new TaskCompletionSource<OnlineRoom>();
                socket.HandleRoomEnvelope(roomId, socket.rooms[roomId].Transport, OnlineProtocol.ControlReliable, RoomJoinedFrame(1), joined);
                Assert.That(joined.Task.IsCompleted, Is.True, roomId);
            }
            Assert.That(bridge.RoomCalls, Is.EqualTo(new[] { "enterRoom:room-closed", "enterRoom:room-timeout", "enterRoom:room-socket" }));

            socket.HandleRoomEnvelope("room-closed", socket.rooms["room-closed"].Transport, OnlineProtocol.ControlReliable, RoomJoinedFrame(2), new TaskCompletionSource<OnlineRoom>());
            Assert.That(bridge.RoomCalls.Count, Is.EqualTo(3), "room_joined after reconnect must not notify enterRoom again");

            var closedEntry = socket.rooms["room-closed"];
            socket.HandleRoomEnvelope("room-closed", closedEntry.Transport, OnlineProtocol.ControlReliable, new RoomFrame
            {
                Type = "room_closed",
                Sequence = 3,
                Payload = RoomFrameCodec.EncodeJson(new JObject { ["reason"] = "finished", ["error_code"] = "ROOM_CLOSED" }),
            }, new TaskCompletionSource<OnlineRoom>());
            socket.FinishRoomReconnectTimeout("room-timeout", socket.rooms["room-timeout"]);
            socket.CloseAsync().GetAwaiter().GetResult();

            var leaves = bridge.RoomCalls.Where(call => call.StartsWith("leaveRoom:", StringComparison.Ordinal)).OrderBy(call => call).ToArray();
            Assert.That(leaves, Is.EqualTo(new[] { "leaveRoom:room-closed", "leaveRoom:room-socket", "leaveRoom:room-timeout" }));
            Assert.That(bridge.Calls, Is.Empty, "Room notifications must not trigger chat group requests");
            socket.Dispose();

            var silentBridge = new RecordingChatGroupBridge { IsRoomNotificationAvailable = false };
            var silentSocket = CreateJoiningSocket(silentBridge, "room-silent");
            var silentJoined = new TaskCompletionSource<OnlineRoom>();
            silentSocket.HandleRoomEnvelope("room-silent", silentSocket.rooms["room-silent"].Transport, OnlineProtocol.ControlReliable, RoomJoinedFrame(1), silentJoined);
            Assert.That(silentJoined.Task.IsCompleted, Is.True, "missing host Room notification capability must not affect room entry");
            silentSocket.CloseAsync().GetAwaiter().GetResult();
            Assert.That(silentBridge.RoomCalls, Is.Empty);
            silentSocket.Dispose();
        }

        private static OnlineSocket CreateChatGroupSocket(RecordingChatGroupBridge bridge, params string[] roomIds)
        {
            var socket = new OnlineSocket(new OnlineClientConfig
            {
                GatewayUrl = "wss://gateway.invalid/ws",
                GameId = "game-1",
                DefaultQueueName = "default",
            });
            socket.chatGroupBridge = bridge;
            foreach (var roomId in roomIds)
            {
                socket.rooms[roomId] = new OnlineSocket.RoomEntry
                {
                    Transport = new FakeRoomTransport(),
                    Issued = new JObject { ["credential"] = new JObject { ["room_id"] = roomId } },
                    Room = new OnlineRoom(roomId, socket),
                };
            }
            return socket;
        }

        /// <summary>Waits synchronously for SDK tasks, for compatibility with Unity Test Framework versions that do not support async test methods.</summary>
        private static T Sync<T>(Task<T> task) => task.GetAwaiter().GetResult();

        /// <summary>Chat groups use the Room ID as the group ID and teamId comes from the game; an unconnected Room, a missing host, and a host rejection all have stable semantics.</summary>
        [Test]
        public void ChatGroupRequiresConnectedRoomAndHost()
        {
            var bridge = new RecordingChatGroupBridge();
            var socket = CreateChatGroupSocket(bridge, "room-chat");
            var missing = Assert.Throws<OnlineException>(() => Sync(socket.JoinChatGroupAsync("room-missing", 1)));
            Assert.That(missing.Code, Is.EqualTo("CHAT_GROUP_ROOM_NOT_CONNECTED"));

            bridge.IsAvailable = false;
            var unavailable = Sync(socket.rooms["room-chat"].Room.JoinChatGroupAsync(1));
            Assert.That(unavailable.Available, Is.False);
            Assert.That(socket.rooms.ContainsKey("room-chat"), Is.True);
            Assert.That(bridge.Calls, Is.Empty);

            bridge.IsAvailable = true;
            bridge.FailNext = HostChatGroupResponse.Failure("INVALID_REQUEST", "teamId must be an integer.");
            var rejected = Assert.Throws<OnlineException>(() => Sync(socket.JoinChatGroupAsync("room-chat", 1)));
            Assert.That(rejected.Code, Is.EqualTo("INVALID_REQUEST"));

            var joined = Sync(socket.rooms["room-chat"].Room.JoinChatGroupAsync(2));
            Assert.That(joined.Available, Is.True);
            var switched = Sync(socket.JoinChatGroupAsync("room-chat", 3));
            Assert.That(switched.Available, Is.True);
            Assert.That(bridge.Calls, Is.EqualTo(new[]
            {
                "joinChatGroup:room-chat:1",
                "joinChatGroup:room-chat:2",
                "quitChatGroup:room-chat:2",
                "joinChatGroup:room-chat:3",
            }));
            var quit = Sync(socket.rooms["room-chat"].Room.QuitChatGroupAsync());
            Assert.That(quit.Available, Is.True);
            Sync(socket.QuitChatGroupAsync("room-chat"));
            Assert.That(bridge.Calls.Count, Is.EqualTo(5));
            socket.Dispose();
        }

        /// <summary>Host chat messages are subscribed to only while a Room is in a group, only messages for Rooms in a group are dispatched, and the subscription ends once every group is quit.</summary>
        [Test]
        public void ChatMessagesFollowMemberships()
        {
            var bridge = new RecordingChatGroupBridge();
            var socket = CreateChatGroupSocket(bridge, "room-a", "room-b");
            var received = new System.Collections.Generic.List<ChatMessage>();
            socket.ChatMessageReceived += received.Add;

            Assert.That(bridge.Handler, Is.Null);
            Sync(socket.JoinChatGroupAsync("room-a", 1));
            Sync(socket.JoinChatGroupAsync("room-b", 2));
            Assert.That(bridge.Subscriptions, Is.EqualTo(1));
            bridge.Handler(new HostChatMessage { GroupId = "room-a", TeamId = 1, SenderId = "role-9", Text = "hello" });
            bridge.Handler(new HostChatMessage { GroupId = "room-other", TeamId = 1, SenderId = "role-9", Text = "ignored" });
            Assert.That(received.Count, Is.EqualTo(1));
            Assert.That(received[0].RoomId, Is.EqualTo("room-a"));
            Assert.That(received[0].TeamId, Is.EqualTo(1));
            Assert.That(received[0].SenderId, Is.EqualTo("role-9"));
            Assert.That(received[0].Text, Is.EqualTo("hello"));

            Sync(socket.QuitChatGroupAsync("room-a"));
            Assert.That(bridge.Handler, Is.Not.Null);
            Sync(socket.QuitChatGroupAsync("room-b"));
            Assert.That(bridge.Handler, Is.Null);
            socket.Dispose();
        }

        /// <summary>Room close, reconnect grace exhaustion, and Socket close must all quit the group in the background, once per Room.</summary>
        [Test]
        public void ChatGroupMembershipFollowsRoomLifecycle()
        {
            var bridge = new RecordingChatGroupBridge();
            var socket = CreateChatGroupSocket(bridge, "room-closed", "room-timeout", "room-socket");
            Sync(socket.JoinChatGroupAsync("room-closed", 1));
            Sync(socket.JoinChatGroupAsync("room-timeout", 2));
            Sync(socket.JoinChatGroupAsync("room-socket", 3));

            var closedEntry = socket.rooms["room-closed"];
            socket.HandleRoomEnvelope(
                "room-closed",
                closedEntry.Transport,
                OnlineProtocol.ControlReliable,
                new RoomFrame
                {
                    Type = "room_closed",
                    Sequence = 1,
                    Payload = RoomFrameCodec.EncodeJson(new JObject { ["reason"] = "finished", ["error_code"] = "ROOM_CLOSED" }),
                },
                new TaskCompletionSource<OnlineRoom>());
            socket.FinishRoomReconnectTimeout("room-timeout", socket.rooms["room-timeout"]);
            socket.CloseAsync().GetAwaiter().GetResult();

            var quits = bridge.Calls.FindAll(call => call.StartsWith("quitChatGroup:", StringComparison.Ordinal));
            quits.Sort(StringComparer.Ordinal);
            Assert.That(quits, Is.EqualTo(new[]
            {
                "quitChatGroup:room-closed:1",
                "quitChatGroup:room-socket:3",
                "quitChatGroup:room-timeout:2",
            }));
            socket.Dispose();
        }

        /// <summary>An abnormal Room terminal state must keep both the close event and the stable error code to help users troubleshoot.</summary>
        [Test]
        public void RoomClosedDispatchesStableBudgetErrorCode()
        {
            var socket = new OnlineSocket(new OnlineClientConfig
            {
                GatewayUrl = "wss://gateway.invalid/ws",
                GameId = "game-1",
                DefaultQueueName = "default",
            });
            socket.rooms["room-budget"] = new OnlineSocket.RoomEntry
            {
                Transport = new FakeRoomTransport(),
                Issued = new JObject(),
            };
            var closed = new System.Collections.Generic.List<Tuple<string, string>>();
            OnlineException received = null;
            socket.RoomClosed += (roomId, reason) => closed.Add(Tuple.Create(roomId, reason));
            socket.ErrorReceived += error => received = error;
            var transport = socket.rooms["room-budget"].Transport;

            socket.HandleRoomEnvelope(
                "room-budget",
                transport,
                OnlineProtocol.ControlReliable,
                new RoomFrame
                {
                    Type = "room_closed",
                    Payload = RoomFrameCodec.EncodeJson(new JObject {
                        ["reason"] = "budget_exceeded",
                        ["error_code"] = "ROOM_RESOURCE_BUDGET_EXCEEDED",
                        ["message"] = "Room logic exceeded the platform resource budget",
                    }),
                },
                new TaskCompletionSource<OnlineRoom>());
            Assert.That(closed.Count, Is.EqualTo(1));
            Assert.That(closed[0].Item1, Is.EqualTo("room-budget"));
            Assert.That(closed[0].Item2, Is.EqualTo("budget_exceeded"));
            Assert.That(received, Is.Not.Null);
            Assert.That(received.Code, Is.EqualTo("ROOM_RESOURCE_BUDGET_EXCEEDED"));
            Assert.That(received.Message, Is.EqualTo("Room logic exceeded the platform resource budget"));
            Assert.That(socket.rooms.ContainsKey("room-budget"), Is.False);
            socket.Dispose();
        }

        /// <summary>Reconnect grace exhaustion dispatches only the Room terminal state and must not trigger a global error.</summary>
        [Test]
        public void ReconnectTimeoutIsSingleRecoverableRoomTerminalEvent()
        {
            var socket = new OnlineSocket(new OnlineClientConfig
            {
                GatewayUrl = "wss://gateway.invalid/ws",
                GameId = "game-1",
                DefaultQueueName = "default",
            });
            socket.rooms["room-timeout"] = new OnlineSocket.RoomEntry
            {
                Transport = new FakeRoomTransport(),
                Issued = new JObject(),
            };
            var closed = new System.Collections.Generic.List<Tuple<string, string>>();
            OnlineException received = null;
            socket.RoomClosed += (roomId, reason) => closed.Add(Tuple.Create(roomId, reason));
            socket.ErrorReceived += error => received = error;

            var previous = socket.rooms["room-timeout"];
            socket.FinishRoomReconnectTimeout("room-timeout", previous);
            socket.FinishRoomReconnectTimeout("room-timeout", previous);

            Assert.That(closed.Count, Is.EqualTo(1));
            Assert.That(closed[0].Item1, Is.EqualTo("room-timeout"));
            Assert.That(closed[0].Item2, Is.EqualTo("reconnect_timeout"));
            Assert.That(received, Is.Null);
            Assert.That(socket.rooms.ContainsKey("room-timeout"), Is.False);
            socket.Dispose();
        }

        /// <summary>Late frames from an old Room transport must not pollute the current connection under the same roomId.</summary>
        [Test]
        public void StaleRoomTransportCannotMutateOrNotifyCurrentLineage()
        {
            var socket = new OnlineSocket(new OnlineClientConfig
            {
                GatewayUrl = "wss://gateway.invalid/ws",
                GameId = "game-1",
                DefaultQueueName = "default",
            });
            var oldTransport = new FakeRoomTransport();
            var currentTransport = new FakeRoomTransport();
            var currentRoom = new OnlineRoom("room-aba", socket) { Generation = 2, SessionId = "current" };
            var current = new OnlineSocket.RoomEntry
            {
                Transport = currentTransport,
                Issued = new JObject { ["credential"] = new JObject { ["room_generation"] = 2 } },
                Room = currentRoom,
            };
            socket.rooms["room-aba"] = current;
            var closed = 0;
            var errors = 0;
            var presences = 0;
            var messages = 0;
            socket.RoomClosed += (_, __) => closed++;
            socket.ErrorReceived += _ => errors++;
            socket.RoomPresenceChanged += (_, __) => presences++;
            socket.RoomMessageReceived += _ => messages++;
            var joined = new TaskCompletionSource<OnlineRoom>();

            foreach (var frame in new[]
            {
                new RoomFrame { Type = "room_joined", Payload = RoomFrameCodec.EncodeJson(new JObject { ["generation"] = 1, ["session_id"] = "stale" }) },
                new RoomFrame { Type = OnlineProtocol.TransportLeft, Payload = RoomFrameCodec.EncodeJson(new JObject()) },
                new RoomFrame { Type = "room_presence", Payload = RoomFrameCodec.EncodeJson(new JObject { ["status"] = "left" }) },
                new RoomFrame { Type = "42", Payload = RoomFrameCodec.EncodeJson(new JObject { ["stale"] = true }) },
                new RoomFrame { Type = "room_closed", Payload = RoomFrameCodec.EncodeJson(new JObject { ["reason"] = "stale", ["error_code"] = "ROOM_TERMINATED" }) },
            }) socket.HandleRoomEnvelope("room-aba", oldTransport, OnlineProtocol.ControlReliable, frame, joined);

            Assert.That(socket.rooms["room-aba"], Is.SameAs(current));
            Assert.That(current.Room.SessionId, Is.EqualTo("current"));
            Assert.That(joined.Task.IsCompleted, Is.False);
            Assert.That(closed, Is.Zero);
            Assert.That(errors, Is.Zero);
            Assert.That(presences, Is.Zero);
            Assert.That(messages, Is.Zero);
            socket.Dispose();
        }

        /// <summary>The connection-setup phase can be woken by pending; later waits still honor timeout and cancellation.</summary>
        [Test]
        public async Task PendingActivationWaitSupportsTimeoutAndCancellation()
        {
            var joined = new TaskCompletionSource<bool>();
            var pending = new TaskCompletionSource<bool>();
            pending.SetResult(true);
            Assert.That(await UnityAsync.TryWaitAsync(joined.Task, TimeSpan.FromSeconds(15), default, pending.Task), Is.True);
            Assert.That(joined.Task.IsCompleted, Is.False);
            Assert.That(await UnityAsync.TryWaitAsync(joined.Task, TimeSpan.Zero), Is.False);
            using (var cancellation = new CancellationTokenSource())
            {
                cancellation.Cancel();
                var observedCancellation = false;
                try
                {
                    await UnityAsync.TryWaitAsync(joined.Task, TimeSpan.FromSeconds(15), cancellation.Token);
                }
                catch (OperationCanceledException)
                {
                    observedCancellation = true;
                }
                Assert.That(observedCancellation, Is.True);
            }
            joined.SetResult(true);
            Assert.That(await UnityAsync.TryWaitAsync(joined.Task, TimeSpan.Zero), Is.True);
        }

        /// <summary>Matchmaking activation-wait control frames must not be dispatched as gameplay messages.</summary>
        [Test]
        public void MatchConnectionPendingDoesNotReachGameMessages()
        {
            var socket = new OnlineSocket(new OnlineClientConfig
            {
                GatewayUrl = "wss://gateway.invalid/ws",
                GameId = "game-1",
                DefaultQueueName = "default",
            });
            var transport = new FakeRoomTransport();
            socket.rooms["room-pending"] = new OnlineSocket.RoomEntry
            {
                Transport = transport,
                Issued = new JObject(),
            };
            var messages = 0;
            socket.RoomMessageReceived += _ => messages++;

            socket.HandleRoomEnvelope(
                "room-pending",
                transport,
                OnlineProtocol.ControlReliable,
                new RoomFrame
                {
                    Type = "match_connection_pending",
                    Payload = RoomFrameCodec.EncodeJson(new JObject { ["room_id"] = "room-pending" }),
                },
                new TaskCompletionSource<OnlineRoom>());
            socket.HandleRoomEnvelope(
                "room-pending",
                transport,
                OnlineProtocol.ControlReliable,
                new RoomFrame { Type = "future_platform_control", Payload = Array.Empty<byte>() },
                new TaskCompletionSource<OnlineRoom>());

            Assert.That(messages, Is.Zero);
            Assert.That(socket.rooms["room-pending"].ActivationPending.Task.IsCompleted, Is.True);
            socket.Dispose();
        }

        /// <summary>When an old reconnect task is exhausted, it must not delete a new connection already established under the same roomId.</summary>
        [Test]
        public void StaleReconnectTimeoutCannotDeleteCurrentRoomLineage()
        {
            var socket = new OnlineSocket(new OnlineClientConfig
            {
                GatewayUrl = "wss://gateway.invalid/ws",
                GameId = "game-1",
                DefaultQueueName = "default",
            });
            var previous = new OnlineSocket.RoomEntry { Transport = new FakeRoomTransport(), Issued = new JObject() };
            var current = new OnlineSocket.RoomEntry { Transport = new FakeRoomTransport(), Issued = new JObject() };
            socket.rooms["room-aba"] = current;
            var closed = 0;
            socket.RoomClosed += (_, __) => closed++;

            socket.FinishRoomReconnectTimeout("room-aba", previous);

            Assert.That(socket.rooms["room-aba"], Is.SameAs(current));
            Assert.That(closed, Is.Zero);
            socket.Dispose();
        }

        /// <summary>PC-10: late control frames from the old R1 Peer must not clean up R2 or re-dispatch the R1 terminal state.</summary>
        [Test]
        public void PC10_LateR1PeerFrameCannotClearR2OrDuplicateTerminalEvent()
        {
            var socket = new OnlineSocket(new OnlineClientConfig
            {
                GatewayUrl = "wss://gateway.invalid/ws",
                GameId = "game-1",
                DefaultQueueName = "default",
            });
            var oldTransport = new FakeRoomTransport();
            var newTransport = new FakeRoomTransport();
            var previous = new OnlineSocket.RoomEntry { Transport = oldTransport, Issued = new JObject() };
            socket.rooms["r1"] = previous;
            socket.rooms["r2"] = new OnlineSocket.RoomEntry { Transport = newTransport, Issued = new JObject() };
            var closed = new System.Collections.Generic.List<Tuple<string, string>>();
            socket.RoomClosed += (roomId, reason) => closed.Add(Tuple.Create(roomId, reason));

            socket.FinishRoomReconnectTimeout("r1", previous);
            socket.HandleRoomEnvelope(
                "r1",
                oldTransport,
                OnlineProtocol.ControlReliable,
                new RoomFrame
                {
                    Type = "room_closed",
                    Payload = RoomFrameCodec.EncodeJson(new JObject
                    {
                        ["reason"] = "late_old_peer",
                        ["error_code"] = "ROOM_CLOSED",
                    }),
                },
                new TaskCompletionSource<OnlineRoom>());

            Assert.That(closed.Count, Is.EqualTo(1));
            Assert.That(closed[0].Item1, Is.EqualTo("r1"));
            Assert.That(closed[0].Item2, Is.EqualTo("reconnect_timeout"));
            Assert.That(socket.rooms["r2"].Transport, Is.SameAs(newTransport));
            socket.Dispose();
        }

        /// <summary>Room frames must preserve non-UTF-8 payloads losslessly.</summary>
        [Test]
        public void RoomFramePreservesOpaqueBinaryPayload()
        {
            var decoded = RoomFrameCodec.Decode(RoomFrameCodec.Encode("42", 7, new byte[] { 0, 255, 1 }));
            Assert.That(decoded.Type, Is.EqualTo("42"));
            Assert.That(decoded.Sequence, Is.EqualTo(7));
            Assert.That(decoded.Payload, Is.EqualTo(new byte[] { 0, 255, 1 }));
        }

        /// <summary>Room frames must reject messages over 65535 bytes before they enter the DataChannel.</summary>
        [Test]
        public void RoomFrameRejectsMoreThan65535Bytes()
        {
            Assert.That(RoomFrameCodec.Encode("104", 1, new byte[65518]).Length, Is.EqualTo(65535));
            var error = Assert.Throws<OnlineException>(() => RoomFrameCodec.Encode("104", 2, new byte[65519]));
            Assert.That(error.Code, Is.EqualTo("ROOM_FRAME_TOO_LARGE"));
        }

        /// <summary>Wire normalization must handle numeric-only 2003/2002/2001/1002 and explicit JSON nulls, and redaction must strip URLs, SDP/ICE, headers, and JSON secrets.</summary>
        [Test]
        public void ErrorNormalizationAndDiagnosticRedactionHandleEdgeCases()
        {
            Assert.That(OnlineProtocol.NormalizeErrorCode(new JObject { ["code"] = 2003, ["error_code"] = JValue.CreateNull() }), Is.EqualTo(OnlineProtocol.ClientServerVersionUnsupportedCode));
            Assert.That(OnlineProtocol.NormalizeErrorCode(new JObject { ["code"] = 2002 }), Is.EqualTo(OnlineProtocol.UpstreamUnavailableCode));
            Assert.That(OnlineProtocol.NormalizeErrorCode(new JObject { ["code"] = 2001 }), Is.EqualTo(OnlineProtocol.AuthRequiredCode));
            Assert.That(OnlineProtocol.NormalizeErrorCode(new JObject { ["code"] = 1002 }), Is.EqualTo(OnlineProtocol.InvalidMessageCode));

            var redactionCases = new[]
            {
                (Input: "v=0 o=- 999 2 IN IP4 10.1.2.3 s=- c=IN IP4 10.1.2.3 a=setup:actpass", Forbidden: new[] { "10.1.2.3", "actpass" }, Keep: Array.Empty<string>()),
                (Input: "v=0\nkeep-non-sdp-line", Forbidden: new[] { "v=0" }, Keep: new[] { "keep-non-sdp-line" }),
                (Input: "Failed wss://alice:secretpwd@internal-room.example/room/r1?token=tok_q#frag", Forbidden: new[] { "alice", "secretpwd", "internal-room.example", "tok_q" }, Keep: new[] { "Failed" }),
                (Input: "Relay turn:u1:p1@turn.internal:3478?transport=udp", Forbidden: new[] { "turn.internal", "u1:p1" }, Keep: new[] { "Relay" }),
                (Input: "Path /ws?X-Amz-Signature=sig999&a=1", Forbidden: new[] { "sig999" }, Keep: new[] { "Path", "/ws" }),
                (Input: "Authorization: Basic dXNlcjpwYXNz\nnext-diag-line", Forbidden: new[] { "dXNlcjpwYXNz" }, Keep: new[] { "next-diag-line" }),
                (Input: "Authorization: Digest username=\"digestUser\", response=\"digestHash999\"\nstill-here", Forbidden: new[] { "digestUser", "digestHash999" }, Keep: new[] { "still-here" }),
                (Input: "Header bearer lowerTok999 ended", Forbidden: new[] { "lowerTok999" }, Keep: new[] { "Header", "ended" }),
                (Input: "Cookie: sid=\"quotedCookieSecret\"; a=1; session_id=cookieSecret777; other=secret2\nafter-cookie", Forbidden: new[] { "quotedCookieSecret", "cookieSecret777", "secret2" }, Keep: new[] { "after-cookie" }),
                (Input: "{\"room_id\":\"room-safe\",\"token\":\"json\\\"EscTok\",\"resume_token\":\"jsonResume\",\"sdp\":\"v=0 o=- 1\"}", Forbidden: new[] { "EscTok", "jsonResume", "v=0 o=-" }, Keep: new[] { "room-safe" }),
                (Input: "Nested {\\\"room_id\\\":\\\"room-esc\\\",\\\"token\\\":\\\"escapedJsonTok\\\",\\\"roomToken\\\":\\\"escapedRoomTok\\\"} done", Forbidden: new[] { "escapedJsonTok", "escapedRoomTok" }, Keep: new[] { "room-esc", "done" }),
                (Input: "Dict {'room_id':'room-sq','token':'singleQuotedTok','role_token':'singleRoleTok'} ok", Forbidden: new[] { "singleQuotedTok", "singleRoleTok" }, Keep: new[] { "room-sq", "ok" }),
                (Input: "Quoted token=\"quotedValTok\" password: \"quotedPass 123\" roomToken=camelTok runtimeToken=\"rtTok\" role_token=roleTok ok", Forbidden: new[] { "quotedValTok", "quotedPass", "camelTok", "rtTok", "roleTok" }, Keep: new[] { "Quoted", "ok" }),
                (Input: "Bare JWT eyJhbGciOiJIUzI1NiIsInR5cCI6IkpXVCJ9.eyJzdWIiOiJ1c2VyMSIsImV4cCI6OTk5fQ.sigSecretPart99 failed", Forbidden: new[] { "eyJhbGci", "sigSecretPart99" }, Keep: new[] { "Bare JWT", "failed" }),
                (Input: "Header x-api-key: apiKeyHeaderSecret99\nnext-line", Forbidden: new[] { "apiKeyHeaderSecret99" }, Keep: new[] { "Header", "next-line" }),
                (Input: "Encoded a%3Dice-pwd%3AencPwdSecret99&ice-ufrag%3AencUfragSecret99&keep=1", Forbidden: new[] { "encPwdSecret99", "encUfragSecret99" }, Keep: new[] { "Encoded" }),
                (Input: "v=0\r\no=- 123 2 IN IP4 10.0.0.1\r\na=ice-ufrag:ufragSecret\r\na=ice-pwd:pwdSecret\r\na=candidate:1 1 UDP 1 10.0.0.1 54321 typ host", Forbidden: new[] { "10.0.0.1", "ufragSecret", "pwdSecret", "54321" }, Keep: Array.Empty<string>()),
                (Input: "ICE candidate:2 1 UDP 999 10.0.0.2 54322 typ srflx", Forbidden: new[] { "10.0.0.2", "54322" }, Keep: new[] { "ICE" }),
                (Input: "Query token=plainTok123 ok", Forbidden: new[] { "plainTok123" }, Keep: new[] { "Query", "ok" }),
            };
            foreach (var sample in redactionCases)
            {
                var clean = OnlineProtocol.SanitizeDiagnosticText(sample.Input, 512);
                foreach (var leaked in sample.Forbidden)
                    Assert.That(clean, Does.Not.Contain(leaked), $"must redact {leaked}");
                foreach (var preserved in sample.Keep)
                    Assert.That(clean, Does.Contain(preserved), $"must preserve {preserved}");
            }

            var socket = new OnlineSocket(new OnlineClientConfig { GatewayUrl = "wss://gateway.invalid/ws", GameId = "game-1" });
            var closed = new System.Collections.Generic.List<OnlineRoomClosedEvent>();
            socket.RoomClosedDetail += evt => closed.Add(evt);
            var entry = new OnlineSocket.RoomEntry { Transport = new FakeRoomTransport(), Issued = new JObject() };
            socket.rooms["r-diag"] = entry;
            socket.FinishRoomReconnectTimeout("r-diag", entry, "ROOM_CREDENTIAL_EXPIRED", "Failed Bearer secretTok", "room_credential", 3, "trace-u1");
            Assert.That(closed.Count, Is.EqualTo(1));
            Assert.That(closed[0].ErrorCode, Is.EqualTo(OnlineProtocol.RoomReconnectTimeoutCode));
            Assert.That(closed[0].LastErrorCode, Is.EqualTo("ROOM_CREDENTIAL_EXPIRED"));
            Assert.That(socket.LastRoomFailure("r-diag").LastErrorCode, Is.EqualTo("ROOM_CREDENTIAL_EXPIRED"));
            var exported = socket.ExportDiagnostics("r-diag");
            Assert.That(exported.ToString(), Does.Not.Contain("secretTok"));
            Assert.That(exported["last_room_failure"]?["last_error_code"]?.Value<string>(), Is.EqualTo("ROOM_CREDENTIAL_EXPIRED"));
            socket.Dispose();
        }

        /// <summary>Locates the SDK root from tests inside the Unity package, without depending on the caller's current working directory.</summary>
        /// <summary>Locates the installed SDK package root; embedded, local UPM, and repository source layouts must all work.</summary>
        private static string FindUnitySdkRoot()
        {
            var package = UnityEditor.PackageManager.PackageInfo.FindForAssembly(typeof(OnlineSocket).Assembly);
            if (package != null && Directory.Exists(package.resolvedPath)) return package.resolvedPath;
            // Fallback path when running directly from the platform repository source.
            var directory = new DirectoryInfo(TestContext.CurrentContext.TestDirectory);
            while (directory != null)
            {
                var candidate = Path.Combine(directory.FullName, "users", "sdk", "client", "unity");
                if (File.Exists(Path.Combine(candidate, "package.json"))) return candidate;
                directory = directory.Parent;
            }
            throw new DirectoryNotFoundException("Builda Online Unity SDK package root not found");
        }
    }
}
