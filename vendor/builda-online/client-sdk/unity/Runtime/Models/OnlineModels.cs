using System;
using System.Collections.Generic;
using Newtonsoft.Json.Linq;

namespace Cysj.Online
{
    /// <summary>Holds the stable public configuration needed to create an Online client.</summary>
    public sealed class OnlineClientConfig
    {
        public string GatewayUrl { get; set; } = string.Empty;
        public string GameId { get; set; } = string.Empty;
        public string DefaultQueueName { get; set; } = string.Empty;
        /// <summary>Covers DNS, TCP, and TLS handshake time during mobile-network cold start.</summary>
        public TimeSpan GatewayConnectTimeout { get; set; } = TimeSpan.FromSeconds(30);
        public TimeSpan GatewayRecoveryConnectTimeout { get; set; } = TimeSpan.FromSeconds(5);
        public int GatewayRecoveryAttempts { get; set; } = 3;
        public TimeSpan RequestTimeout { get; set; } = TimeSpan.FromSeconds(20);
        /// <summary>Optional SDK version override for diagnostics export when running from source.</summary>
        public string SdkVersion { get; set; } = string.Empty;
    }

    /// <summary>Holds the platform player session, kept in memory only.</summary>
    public sealed class OnlineSession
    {
        internal OnlineSession(string token) { Token = token; }
        internal string Token { get; }
        public string UserId { get; internal set; } = string.Empty;
        public string GameId { get; internal set; } = string.Empty;
        public long OnlineCompatibilityRevision { get; internal set; }
        public long ExpiresAtUnixSeconds { get; internal set; }
        public string ConnectionId { get; internal set; } = string.Empty;
        public string AuthTraceId { get; internal set; } = string.Empty;
    }

    /// <summary>Describes the regular preferences a client may choose in a Match Admission.</summary>
    public sealed class MatchJoinOptions
    {
        /// <summary>Solo faction choice for a faction matchKey; null means no faction.</summary>
        public string FactionId { get; set; }
        /// <summary>Party leader's exact role-ID to faction-ID map for the current authoritative Party snapshot.</summary>
        public Dictionary<string, string> MemberFactions { get; set; }
        /// <summary>Single-player rank score, range 0..9007199254740991; authenticity is not verified.</summary>
        public long? RankScore { get; set; }
        /// <summary>For a ranked Party, the party leader supplies every member's score; mutually exclusive with RankScore.</summary>
        public Dictionary<string, long> MemberRankScores { get; set; }
        public JObject Preferences { get; set; } = new JObject();
        public string PartyId { get; set; } = string.Empty;
        public long? PartyRevision { get; set; }
        public string IdempotencyKey { get; set; } = string.Empty;
        public string TargetRoomId { get; set; } = string.Empty;
        public bool AllowCreate { get; set; } = true;
    }

    /// <summary>Provides a stable error code and optional allowlisted diagnostic fields without carrying tokens, SDP, or full payloads.</summary>
    public sealed class OnlineException : Exception
    {
        public OnlineException(
            string code,
            string message,
            string requestId = "",
            int? wireCode = null,
            string errorKind = "",
            int? upstreamStatusCode = null,
            long? retryAfterMs = null,
            string traceId = "",
            string authReason = "",
            string busyKind = "",
            string conflictReason = "",
            string stage = "") : base(message)
        {
            Code = code;
            RequestId = requestId ?? string.Empty;
            WireCode = wireCode;
            ErrorKind = errorKind ?? string.Empty;
            UpstreamStatusCode = upstreamStatusCode;
            RetryAfterMs = retryAfterMs;
            TraceId = traceId ?? string.Empty;
            AuthReason = authReason ?? string.Empty;
            BusyKind = busyKind ?? string.Empty;
            ConflictReason = conflictReason ?? string.Empty;
            Stage = stage ?? string.Empty;
        }

        public string Code { get; }
        public string RequestId { get; }
        public int? WireCode { get; }
        public string ErrorKind { get; }
        public int? UpstreamStatusCode { get; }
        public long? RetryAfterMs { get; }
        public string TraceId { get; }
        public string AuthReason { get; }
        public string BusyKind { get; }
        public string ConflictReason { get; }
        public string Stage { get; }

        /// <summary>Parses a Gateway control error payload into an OnlineException with normalized error code and allowlisted fields.</summary>
        internal static OnlineException FromPayload(JToken payload, string requestId = "", string fallbackMessage = "Control request failed")
        {
            var code = OnlineProtocol.NormalizeErrorCode(payload);
            var message = payload?["message"]?.Value<string>();
            if (string.IsNullOrEmpty(message)) message = fallbackMessage;
            int? wireCode = null;
            var rawCode = payload?["code"];
            if (rawCode != null && (rawCode.Type == JTokenType.Integer || rawCode.Type == JTokenType.Float))
                wireCode = rawCode.Value<int>();
            int? upstreamStatusCode = null;
            var rawStatus = payload?["upstream_status_code"];
            if (rawStatus != null && (rawStatus.Type == JTokenType.Integer || rawStatus.Type == JTokenType.Float))
                upstreamStatusCode = rawStatus.Value<int>();
            long? retryAfterMs = null;
            var rawRetry = payload?["retry_after_millis"];
            if (rawRetry != null && (rawRetry.Type == JTokenType.Integer || rawRetry.Type == JTokenType.Float))
            {
                var parsedRetry = rawRetry.Value<long>();
                if (parsedRetry >= 0) retryAfterMs = parsedRetry;
            }
            return new OnlineException(
                code,
                message,
                requestId,
                wireCode,
                payload?["error_kind"]?.Value<string>()?.Trim() ?? string.Empty,
                upstreamStatusCode,
                retryAfterMs,
                payload?["trace_id"]?.Value<string>()?.Trim() ?? string.Empty,
                payload?["auth_reason"]?.Value<string>()?.Trim() ?? string.Empty,
                payload?["busy_kind"]?.Value<string>()?.Trim() ?? string.Empty,
                payload?["conflict_reason"]?.Value<string>()?.Trim() ?? string.Empty);
        }
    }

    /// <summary>Describes a terminal Room close with stable error code and optional last reconnect failure code.</summary>
    public sealed class OnlineRoomClosedEvent
    {
        public string RoomId { get; internal set; } = string.Empty;
        public string Reason { get; internal set; } = string.Empty;
        public string ErrorCode { get; internal set; } = string.Empty;
        public string LastErrorCode { get; internal set; } = string.Empty;
        public string LastStage { get; internal set; } = string.Empty;
        public int Attempts { get; internal set; }
        public string TraceId { get; internal set; } = string.Empty;
        public string Message { get; internal set; } = string.Empty;
        public long OccurredAtMs { get; internal set; }
    }

    /// <summary>Describes a Room user message whose channel source has been validated.</summary>
    public sealed class RoomMessage
    {
        public string RoomId { get; internal set; } = string.Empty;
        public string Channel { get; internal set; } = string.Empty;
        public int OpCode { get; internal set; }
        public byte[] Data { get; internal set; } = Array.Empty<byte>();
        public bool Reliable { get; internal set; }

        /// <summary>Parses the message payload into a user-specified JSON type.</summary>
        public T Json<T>() => RoomJson.Decode<T>(Data);
    }

    /// <summary>Confirms that Room credentials were issued and cached in the current Socket; contains no connection material or ICE configuration.</summary>
    public sealed class RoomCredentialReceipt
    {
        public string RoomId { get; internal set; } = string.Empty;
        public long RoomGeneration { get; internal set; }
        public long PresenceEpoch { get; internal set; }
        public long ExpiresAtMillis { get; internal set; }
    }

    /// <summary>Chat group operation result; Available=false means the current host has no chat group capability, and the game should hide related entry points.</summary>
    public sealed class ChatGroupResult
    {
        public bool Available { get; internal set; }
    }

    /// <summary>Public profile of the inviter; Name/Avatar may be empty strings, and the SDK makes a best effort to fill them from the host profile.</summary>
    public sealed class RoomInviter
    {
        public string Id { get; internal set; } = string.Empty;
        public string Name { get; internal set; } = string.Empty;
        public string Avatar { get; internal set; } = string.Empty;
    }

    /// <summary>The Room invitation that launched this page; RoomId is passed directly to JoinRoomByIdAsync, and the platform still decides whether the Room can be entered.</summary>
    public sealed class RoomInvite
    {
        public string RoomId { get; internal set; } = string.Empty;
        public RoomInviter Inviter { get; internal set; } = new RoomInviter();
    }

    /// <summary>Result of reading the invitation; Available=false means the host has no invitation capability, and Invite=null means this launch did not come from an invitation or it was already read.</summary>
    public sealed class RoomInviteResult
    {
        public bool Available { get; internal set; }
        public RoomInvite Invite { get; internal set; }
    }

    /// <summary>One host chat message received by a Room in a chat group; SenderId is the sender's roleId, including messages you sent yourself.</summary>
    public sealed class ChatMessage
    {
        public string RoomId { get; internal set; } = string.Empty;
        public int TeamId { get; internal set; }
        public string SenderId { get; internal set; } = string.Empty;
        public string Text { get; internal set; } = string.Empty;
    }

    /// <summary>Describes automatic reconnect progress within the Room offline grace.</summary>
    public sealed class RoomReconnectEvent
    {
        public string RoomId { get; internal set; } = string.Empty;
        public int Attempt { get; internal set; }
    }

    /// <summary>Tells the game to pause sending input to a Room that is switching generation.</summary>
    public sealed class RoomTransferStartedEvent
    {
        public string RoomId { get; internal set; } = string.Empty;
        public long TargetGeneration { get; internal set; }
    }

    /// <summary>Tells the game that the Room has recovered at a new platform runtime location, with the actual pause duration.</summary>
    public sealed class RoomTransferCompletedEvent
    {
        public string RoomId { get; internal set; } = string.Empty;
        public long Generation { get; internal set; }
        public long PauseMilliseconds { get; internal set; }
    }
}
