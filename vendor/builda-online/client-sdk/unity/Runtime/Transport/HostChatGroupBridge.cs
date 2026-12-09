using System;
using System.Threading;
using System.Threading.Tasks;

namespace Cysj.Online
{
    /// <summary>One response from the host chat group bridge; on failure it carries a stable error code and never passes through host payloads.</summary>
    internal sealed class HostChatGroupResponse
    {
        internal bool Ok;
        internal string ErrorCode = string.Empty;
        internal string Message = string.Empty;

        internal static HostChatGroupResponse Success() => new HostChatGroupResponse { Ok = true };

        internal static HostChatGroupResponse Failure(string code, string message) =>
            new HostChatGroupResponse { Ok = false, ErrorCode = code, Message = message };
    }

    /// <summary>Response to the host's one-time invitation read; on success Invite may be null, meaning there is no invitation.</summary>
    internal sealed class HostRoomInviteResponse
    {
        internal bool Ok;
        internal string ErrorCode = string.Empty;
        internal string Message = string.Empty;
        internal RoomInvite Invite;

        internal static HostRoomInviteResponse Success(RoomInvite invite) => new HostRoomInviteResponse { Ok = true, Invite = invite };

        internal static HostRoomInviteResponse Failure(string code, string message) =>
            new HostRoomInviteResponse { Ok = false, ErrorCode = code, Message = message };
    }

    /// <summary>One chat group message pushed by the host; GroupId is the Room ID, and SenderId is the sender's roleId.</summary>
    internal sealed class HostChatMessage
    {
        internal string GroupId = string.Empty;
        internal int TeamId;
        internal string SenderId = string.Empty;
        internal string Text = string.Empty;
    }

    /// <summary>The SDK accesses the Builda host's internal chat group interface only through these methods and is unaware of the host protocol.</summary>
    internal interface IHostChatGroupBridge
    {
        bool IsAvailable { get; }

        Task<HostChatGroupResponse> RequestAsync(string command, string groupId, int teamId, TimeSpan timeout, CancellationToken cancellationToken);

        /// <summary>Subscribes to host chat messages and returns an unsubscribe handle; returns null when the host does not support message push.</summary>
        IDisposable SubscribeMessages(Action<HostChatMessage> handler);

        /// <summary>Whether the host provides enterRoom/leaveRoom notifications; probed separately from chat groups.</summary>
        bool IsRoomNotificationAvailable { get; }

        /// <summary>Notifies the host of entering or leaving a Room; the result affects only the host side, and the SDK does not return it to the game.</summary>
        Task<HostChatGroupResponse> NotifyRoomAsync(string command, string roomId, TimeSpan timeout, CancellationToken cancellationToken);

        /// <summary>Whether the host provides an interface for reading the launch invitation once.</summary>
        bool IsRoomInviteAvailable { get; }

        /// <summary>Reads, once, the Room invitation that launched this page; host exceptions, rejections, or timeouts are returned as stable error codes without throwing.</summary>
        Task<HostRoomInviteResponse> TakeRoomInviteAsync(TimeSpan timeout, CancellationToken cancellationToken);
    }

    /// <summary>Host chat group command names, kept consistent with the Builda SDK internal interface.</summary>
    internal static class HostChatGroupCommands
    {
        internal const string Join = "joinChatGroup";
        internal const string Quit = "quitChatGroup";
        internal const string EnterRoom = "enterRoom";
        internal const string LeaveRoom = "leaveRoom";
    }

    /// <summary>Selects the bridge for the current runtime: only WebGL running inside the real app has a Builda host; other platforms are explicitly unavailable.</summary>
    internal static class HostChatGroupBridgeFactory
    {
        internal static IHostChatGroupBridge Create()
        {
#if UNITY_WEBGL && !UNITY_EDITOR
            return new WebGLHostChatGroupBridge();
#else
            return new UnavailableHostChatGroupBridge();
#endif
        }
    }

    /// <summary>The editor, Native, and test environments have no Builda host, so chat groups are always unavailable.</summary>
    internal sealed class UnavailableHostChatGroupBridge : IHostChatGroupBridge
    {
        public bool IsAvailable => false;

        public Task<HostChatGroupResponse> RequestAsync(string command, string groupId, int teamId, TimeSpan timeout, CancellationToken cancellationToken) =>
            Task.FromResult(HostChatGroupResponse.Failure("CHAT_GROUP_UNAVAILABLE", "Builda host does not provide chat groups"));

        public IDisposable SubscribeMessages(Action<HostChatMessage> handler) => null;

        public bool IsRoomNotificationAvailable => false;

        public Task<HostChatGroupResponse> NotifyRoomAsync(string command, string roomId, TimeSpan timeout, CancellationToken cancellationToken) =>
            Task.FromResult(HostChatGroupResponse.Failure("HOST_ROOM_UNAVAILABLE", "Builda host does not provide room notifications"));

        public bool IsRoomInviteAvailable => false;

        public Task<HostRoomInviteResponse> TakeRoomInviteAsync(TimeSpan timeout, CancellationToken cancellationToken) =>
            Task.FromResult(HostRoomInviteResponse.Failure("ROOM_INVITE_UNAVAILABLE", "Builda host does not provide room invites"));
    }
}
