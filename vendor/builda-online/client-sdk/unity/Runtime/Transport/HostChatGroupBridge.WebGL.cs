#if UNITY_WEBGL && !UNITY_EDITOR
using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using Newtonsoft.Json.Linq;

namespace Cysj.Online
{
    /// <summary>In Unity WebGL, calls the Builda SDK's internal chat group interface through the browser plugin.</summary>
    internal sealed class WebGLHostChatGroupBridge : IHostChatGroupBridge, WebGLBridge.IWebGLBridgeTarget
    {
        private readonly int handle;
        private readonly Dictionary<int, TaskCompletionSource<HostChatGroupResponse>> pending = new Dictionary<int, TaskCompletionSource<HostChatGroupResponse>>();
        private readonly Dictionary<int, TaskCompletionSource<HostRoomInviteResponse>> pendingInvites = new Dictionary<int, TaskCompletionSource<HostRoomInviteResponse>>();
        private int nextRequestId;
        private Action<HostChatMessage> messageHandler;

        internal WebGLHostChatGroupBridge()
        {
            handle = WebGLBridge.Register(this);
            WebGLBridge.CysjOnline_SetCallback(WebGLBridge.Callback);
        }

        /// <summary>Feature-detects again on every call: the host may be injected later than the game script.</summary>
        public bool IsAvailable => WebGLBridge.CysjOnline_ChatGroupAvailable() == 1;

        /// <summary>Issues one group join or quit request; host exceptions, rejections, and timeouts are all returned as stable error codes without throwing.</summary>
        public async Task<HostChatGroupResponse> RequestAsync(string command, string groupId, int teamId, TimeSpan timeout, CancellationToken cancellationToken)
        {
            if (!IsAvailable) return HostChatGroupResponse.Failure("CHAT_GROUP_UNAVAILABLE", "Builda host does not provide chat groups");
            var requestId = ++nextRequestId;
            var completion = UnityAsync.NewCompletionSource<HostChatGroupResponse>();
            pending[requestId] = completion;
            try
            {
                WebGLBridge.CysjOnline_ChatGroupRequest(handle, requestId, command, groupId, teamId);
                if (!await UnityAsync.TryWaitAsync(completion.Task, timeout, cancellationToken))
                    return HostChatGroupResponse.Failure("CHAT_GROUP_TIMEOUT", "Timed out waiting for the Builda host chat group response");
                return await completion.Task;
            }
            finally
            {
                pending.Remove(requestId);
            }
        }

        /// <summary>Feature-detects the host's enterRoom/leaveRoom again on every call.</summary>
        public bool IsRoomNotificationAvailable => WebGLBridge.CysjOnline_HostRoomAvailable() == 1;

        /// <summary>Notifies the host of entering or leaving a Room; host exceptions, rejections, and timeouts are all returned as stable error codes without throwing.</summary>
        public async Task<HostChatGroupResponse> NotifyRoomAsync(string command, string roomId, TimeSpan timeout, CancellationToken cancellationToken)
        {
            if (!IsRoomNotificationAvailable) return HostChatGroupResponse.Failure("HOST_ROOM_UNAVAILABLE", "Builda host does not provide room notifications");
            var requestId = ++nextRequestId;
            var completion = UnityAsync.NewCompletionSource<HostChatGroupResponse>();
            pending[requestId] = completion;
            try
            {
                WebGLBridge.CysjOnline_HostRoomRequest(handle, requestId, command, roomId);
                if (!await UnityAsync.TryWaitAsync(completion.Task, timeout, cancellationToken))
                    return HostChatGroupResponse.Failure("HOST_ROOM_TIMEOUT", "Timed out waiting for the Builda host room notification response");
                return await completion.Task;
            }
            finally
            {
                pending.Remove(requestId);
            }
        }

        /// <summary>Feature-detects the host's takeInviteInfo again on every call.</summary>
        public bool IsRoomInviteAvailable => WebGLBridge.CysjOnline_HostRoomInviteAvailable() == 1;

        /// <summary>Reads the launch invitation once; the plugin side has already filled in the inviter profile with Builda.getRoleInfo.</summary>
        public async Task<HostRoomInviteResponse> TakeRoomInviteAsync(TimeSpan timeout, CancellationToken cancellationToken)
        {
            if (!IsRoomInviteAvailable) return HostRoomInviteResponse.Failure("ROOM_INVITE_UNAVAILABLE", "Builda host does not provide room invites");
            var requestId = ++nextRequestId;
            var completion = UnityAsync.NewCompletionSource<HostRoomInviteResponse>();
            pendingInvites[requestId] = completion;
            try
            {
                WebGLBridge.CysjOnline_HostRoomInviteTake(handle, requestId, (int)timeout.TotalMilliseconds);
                if (!await UnityAsync.TryWaitAsync(completion.Task, timeout, cancellationToken))
                    return HostRoomInviteResponse.Failure("ROOM_INVITE_TIMEOUT", "Timed out waiting for the Builda host room invite");
                return await completion.Task;
            }
            finally
            {
                pendingInvites.Remove(requestId);
            }
        }

        /// <summary>Subscribes to host chat messages; when an older host lacks onChatMessage the plugin returns 0, and this method returns null.</summary>
        public IDisposable SubscribeMessages(Action<HostChatMessage> handler)
        {
            if (handler == null) return null;
            messageHandler = handler;
            if (WebGLBridge.CysjOnline_ChatMessageSubscribe(handle) != 1)
            {
                messageHandler = null;
                return null;
            }
            return new MessageSubscription(this);
        }

        private sealed class MessageSubscription : IDisposable
        {
            private WebGLHostChatGroupBridge bridge;

            internal MessageSubscription(WebGLHostChatGroupBridge bridge) { this.bridge = bridge; }

            public void Dispose()
            {
                var current = bridge;
                bridge = null;
                if (current == null) return;
                current.messageHandler = null;
                WebGLBridge.CysjOnline_ChatMessageUnsubscribe(current.handle);
            }
        }

        /// <summary>Receives host responses and messages relayed by the browser plugin, and wakes waiters by request ID.</summary>
        public void HandleBridgeEvent(string type, string payload)
        {
            if (type == "chat_message")
            {
                var message = WebGLBridge.ParseObject(payload);
                var groupId = message.Value<string>("group_id") ?? string.Empty;
                if (groupId.Length == 0) return;
                messageHandler?.Invoke(new HostChatMessage
                {
                    GroupId = groupId,
                    TeamId = message.Value<int?>("team_id") ?? 0,
                    SenderId = message.Value<string>("sender_id") ?? string.Empty,
                    Text = message.Value<string>("text") ?? string.Empty,
                });
                return;
            }
            if (type == "room_invite_result")
            {
                var inviteData = WebGLBridge.ParseObject(payload);
                var inviteRequestId = inviteData.Value<int?>("request_id") ?? 0;
                if (!pendingInvites.TryGetValue(inviteRequestId, out var inviteCompletion)) return;
                if (inviteData.Value<bool?>("ok") != true)
                {
                    inviteCompletion.TrySetResult(HostRoomInviteResponse.Failure(
                        string.IsNullOrEmpty(inviteData.Value<string>("error_code")) ? "ROOM_INVITE_HOST_ERROR" : inviteData.Value<string>("error_code"),
                        string.IsNullOrEmpty(inviteData.Value<string>("message")) ? "Builda host rejected the room invite request" : inviteData.Value<string>("message")));
                    return;
                }
                var invite = inviteData["invite"] as JObject;
                var roomId = invite?.Value<string>("room_id") ?? string.Empty;
                var inviterId = invite?.Value<string>("inviter_id") ?? string.Empty;
                inviteCompletion.TrySetResult(HostRoomInviteResponse.Success(
                    roomId.Length == 0 || inviterId.Length == 0
                        ? null
                        : new RoomInvite
                        {
                            RoomId = roomId,
                            Inviter = new RoomInviter
                            {
                                Id = inviterId,
                                Name = invite.Value<string>("inviter_name") ?? string.Empty,
                                Avatar = invite.Value<string>("inviter_avatar") ?? string.Empty,
                            },
                        }));
                return;
            }
            if (type != "chat_group_result") return;
            var data = WebGLBridge.ParseObject(payload);
            var requestId = data.Value<int?>("request_id") ?? 0;
            if (!pending.TryGetValue(requestId, out var completion)) return;
            if (data.Value<bool?>("ok") == true)
            {
                completion.TrySetResult(HostChatGroupResponse.Success());
                return;
            }
            completion.TrySetResult(HostChatGroupResponse.Failure(
                string.IsNullOrEmpty(data.Value<string>("error_code")) ? "CHAT_GROUP_HOST_ERROR" : data.Value<string>("error_code"),
                string.IsNullOrEmpty(data.Value<string>("message")) ? "Builda host rejected the chat group request" : data.Value<string>("message")));
        }
    }
}
#endif
