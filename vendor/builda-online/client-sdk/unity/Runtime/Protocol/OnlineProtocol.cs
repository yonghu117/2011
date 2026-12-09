using System;
using System.Text.RegularExpressions;
using Newtonsoft.Json.Linq;

namespace Cysj.Online
{
    /// <summary>Defines the public wire protocol that all three clients must keep in sync.</summary>
    public static class OnlineProtocol
    {
        public const int ClientProtocolVersion = 1;
        /// <summary>Deprecated numeric wire code; match UpstreamUnavailableCode instead.</summary>
        public const string ControlUpstreamErrorCode = "2002";
        /// <summary>Deprecated numeric wire code; match ClientServerVersionUnsupportedCode instead.</summary>
        public const string ClientServerVersionUnsupportedErrorCode = "2003";
        public const string UpstreamUnavailableCode = "UPSTREAM_UNAVAILABLE";
        public const string ClientServerVersionUnsupportedCode = "CLIENT_SERVER_VERSION_UNSUPPORTED";
        public const string RoomReconnectTimeoutCode = "ROOM_RECONNECT_TIMEOUT";
        public const string AuthRequiredCode = "AUTH_REQUIRED";
        public const string InvalidMessageCode = "INVALID_MESSAGE";
        public const string RoomBandwidthLimitExceededErrorCode = "ROOM_BANDWIDTH_LIMIT_EXCEEDED";
        public const string ControlReliable = "control_reliable";
        public const string GameReliable = "game_reliable";
        public const string StateUnreliable = "state_unreliable";
        public const int ControlReliableId = 1;
        public const int GameReliableId = 2;
        public const int StateUnreliableId = 3;
        public const string TransportPing = "__cysj_transport_ping";
        public const string TransportPong = "__cysj_transport_pong";
        public const string TransportLeave = "__cysj_room_leave";
        public const string TransportLeft = "__cysj_room_left";
        public const string MatchConnectionPending = "match_connection_pending";

        private static readonly Regex SdpLinePattern = new Regex(@"(?:^|[\r\n])[ \t]*(?:v=0(?:[ \t][^\r\n]*)?|o=[^\r\n]*|s=[^\r\n]*|c=[^\r\n]*|t=[^\r\n]*|m=[^\r\n]*|a=(?:ice-ufrag|ice-pwd|fingerprint|candidate|crypto|setup|mid|msid|ssrc|rtpmap|fmtp|extmap|group)[^\r\n]*)", RegexOptions.Compiled | RegexOptions.IgnoreCase | RegexOptions.Multiline);
        private static readonly Regex WhitespaceLinePattern = new Regex(@"[\r\n\t]+", RegexOptions.Compiled);
        private static readonly Regex JwtPattern = new Regex(@"\beyJ[A-Za-z0-9_-]{8,}\.[A-Za-z0-9_-]{8,}\.[A-Za-z0-9_-]*", RegexOptions.Compiled);
        private static readonly Regex InlineSdpBlockPattern = new Regex(@"\bv=0\s+o=[^""'\r\n]+", RegexOptions.Compiled | RegexOptions.IgnoreCase);
        private static readonly Regex InlineSdpAttrPattern = new Regex(@"\ba=(?:ice-ufrag|ice-pwd|fingerprint|crypto):[^\s""',;}\r\n]+", RegexOptions.Compiled | RegexOptions.IgnoreCase);
        private static readonly Regex IceCandidatePattern = new Regex(@"\b(?:a=)?candidate:[^""',;}\r\n]+", RegexOptions.Compiled | RegexOptions.IgnoreCase);
        private static readonly Regex EncodedSdpAttrPattern = new Regex(@"(?:a%3D)?(?:ice-ufrag|ice-pwd|fingerprint|crypto|candidate)%3A[^&\s""',;}\r\n]+", RegexOptions.Compiled | RegexOptions.IgnoreCase);
        private static readonly Regex EncodedSdpBlockPattern = new Regex(@"v%3D0(?:%0D|%0A|%20|\+)+o%3D[^&\s""',;}\r\n]+", RegexOptions.Compiled | RegexOptions.IgnoreCase);
        private static readonly Regex UrlPattern = new Regex(@"\b(?:https?|wss?)://[^\s""'<>)\]}]+", RegexOptions.Compiled | RegexOptions.IgnoreCase);
        private static readonly Regex TurnStunUrlPattern = new Regex(@"\b(?:turns?|stuns?):[^\s""'<>)\]}]+", RegexOptions.Compiled | RegexOptions.IgnoreCase);
        private static readonly Regex RelativeQueryPattern = new Regex(@"(/[^\s?#""'<>]+)[?#][^\s""'<>]*", RegexOptions.Compiled);
        private static readonly Regex QueryParamPattern = new Regex(@"([?&])([^=&\s""'<>]+)=([^&\s#""'<>]+)", RegexOptions.Compiled);
        private static readonly Regex EscapedJsonSecretPattern = new Regex(@"\\""(authorization|cookie|set-cookie|x-api-key|x-amz-[a-z0-9-]+|ossaccesskeyid|signature|sdp|candidate|ice[_-]?pwd|ice[_-]?ufrag|[a-z0-9_-]*(?:token|secret|password|passwd|credentials?|api[_-]?key))\\""\s*:\s*\\""(?:[^""\\]|\\[^""])*\\""", RegexOptions.Compiled | RegexOptions.IgnoreCase);
        private static readonly Regex JsonSecretPattern = new Regex(@"""(authorization|cookie|set-cookie|x-api-key|x-amz-[a-z0-9-]+|ossaccesskeyid|signature|sdp|candidate|ice[_-]?pwd|ice[_-]?ufrag|[a-z0-9_-]*(?:token|secret|password|passwd|credentials?|api[_-]?key))""\s*:\s*""(?:[^""\\]|\\.)*""", RegexOptions.Compiled | RegexOptions.IgnoreCase);
        private static readonly Regex SingleQuotedJsonSecretPattern = new Regex(@"'(authorization|cookie|set-cookie|x-api-key|x-amz-[a-z0-9-]+|ossaccesskeyid|signature|sdp|candidate|ice[_-]?pwd|ice[_-]?ufrag|[a-z0-9_-]*(?:token|secret|password|passwd|credentials?|api[_-]?key))'\s*:\s*'(?:[^'\\]|\\.)*'", RegexOptions.Compiled | RegexOptions.IgnoreCase);
        private static readonly Regex BearerPattern = new Regex(@"\bBearer\s+[^\s""',;}\r\n]+", RegexOptions.Compiled | RegexOptions.IgnoreCase);
        private static readonly Regex AuthorizationHeaderPattern = new Regex(@"\bAuthorization[ \t]*[:=][ \t]*[^\r\n}]+", RegexOptions.Compiled | RegexOptions.IgnoreCase);
        private static readonly Regex CookieHeaderPattern = new Regex(@"\b(Set-Cookie|Cookie)[ \t]*[:=][ \t]*[^\r\n}]+", RegexOptions.Compiled | RegexOptions.IgnoreCase);
        private static readonly Regex ApiKeyHeaderPattern = new Regex(@"\b(X-Api-Key)[ \t]*[:=][ \t]*(?:""(?:[^""\\]|\\.)*""|'(?:[^'\\]|\\.)*'|[^\s""',;}\r\n]+)", RegexOptions.Compiled | RegexOptions.IgnoreCase);
        private static readonly Regex QuotedSecretFieldPattern = new Regex(@"\b(x-api-key|OSSAccessKeyId|X-Amz-[A-Za-z0-9-]+|Expires|signature|ice[_-]?pwd|ice[_-]?ufrag|[A-Za-z0-9_-]*(?:token|secret|password|passwd|credentials?|api[_-]?key))\s*[:=]\s*(?:""(?:[^""\\]|\\.)*""|'(?:[^'\\]|\\.)*')", RegexOptions.Compiled | RegexOptions.IgnoreCase);
        private static readonly Regex SecretFieldPattern = new Regex(@"\b(x-api-key|OSSAccessKeyId|X-Amz-[A-Za-z0-9-]+|Expires|signature|ice[_-]?pwd|ice[_-]?ufrag|[A-Za-z0-9_-]*(?:token|secret|password|passwd|credentials?|api[_-]?key))\s*[:=]\s*[^\s&;,""'}\r\n]+", RegexOptions.Compiled | RegexOptions.IgnoreCase);
        private static readonly Regex MultiSpacePattern = new Regex(@"\s{2,}", RegexOptions.Compiled);

        /// <summary>Normalizes wire error payloads so numeric-only 2003/2002/2001/1002 responses map to stable string codes.</summary>
        public static string NormalizeErrorCode(JToken payload)
        {
            var errorCode = payload?["error_code"]?.Type == JTokenType.Null ? null : payload?["error_code"]?.Value<string>()?.Trim();
            if (!string.IsNullOrEmpty(errorCode))
            {
                if (errorCode == ClientServerVersionUnsupportedErrorCode) return ClientServerVersionUnsupportedCode;
                if (errorCode == ControlUpstreamErrorCode) return UpstreamUnavailableCode;
                if (errorCode == "2001") return AuthRequiredCode;
                if (errorCode == "1002") return InvalidMessageCode;
                return errorCode;
            }
            var rawCode = payload?["code"];
            if (rawCode != null && (rawCode.Type == JTokenType.Integer || rawCode.Type == JTokenType.Float))
            {
                var numeric = rawCode.Value<long>();
                if (numeric == 2003) return ClientServerVersionUnsupportedCode;
                if (numeric == 2002) return UpstreamUnavailableCode;
                if (numeric == 2001) return AuthRequiredCode;
                if (numeric == 1002) return InvalidMessageCode;
                return numeric.ToString();
            }
            var codeText = rawCode == null || rawCode.Type == JTokenType.Null ? null : rawCode.Value<string>()?.Trim();
            if (codeText == ClientServerVersionUnsupportedErrorCode) return ClientServerVersionUnsupportedCode;
            if (codeText == ControlUpstreamErrorCode) return UpstreamUnavailableCode;
            if (codeText == "2001") return AuthRequiredCode;
            if (codeText == "1002") return InvalidMessageCode;
            return string.IsNullOrEmpty(codeText) ? "CONTROL_ERROR" : codeText;
        }

        /// <summary>Redacts tokens, credentials, URLs, headers, and SDP/ICE snippets before recording diagnostic text.</summary>
        public static string SanitizeDiagnosticText(string text, int maxChars = 512)
        {
            if (string.IsNullOrWhiteSpace(text)) return string.Empty;
            var sanitized = SdpLinePattern.Replace(text, " [redacted-sdp]");
            sanitized = EscapedJsonSecretPattern.Replace(sanitized, "\\\"$1\\\":\\\"[redacted]\\\"");
            sanitized = JsonSecretPattern.Replace(sanitized, "\"$1\":\"[redacted]\"");
            sanitized = SingleQuotedJsonSecretPattern.Replace(sanitized, "'$1':'[redacted]'");
            sanitized = BearerPattern.Replace(sanitized, "Bearer [redacted]");
            sanitized = AuthorizationHeaderPattern.Replace(sanitized, "Authorization: [redacted]");
            sanitized = CookieHeaderPattern.Replace(sanitized, "$1: [redacted]");
            sanitized = ApiKeyHeaderPattern.Replace(sanitized, "$1: [redacted]");
            sanitized = WhitespaceLinePattern.Replace(sanitized, " ");
            sanitized = JwtPattern.Replace(sanitized, "[redacted-jwt]");
            sanitized = InlineSdpBlockPattern.Replace(sanitized, "[redacted-sdp]");
            sanitized = InlineSdpAttrPattern.Replace(sanitized, "[redacted-sdp]");
            sanitized = IceCandidatePattern.Replace(sanitized, "[redacted-sdp]");
            sanitized = EncodedSdpAttrPattern.Replace(sanitized, "[redacted-sdp]");
            sanitized = EncodedSdpBlockPattern.Replace(sanitized, "[redacted-sdp]");
            sanitized = UrlPattern.Replace(sanitized, "[redacted-url]");
            sanitized = TurnStunUrlPattern.Replace(sanitized, "[redacted-url]");
            sanitized = RelativeQueryPattern.Replace(sanitized, "$1");
            sanitized = QueryParamPattern.Replace(sanitized, "$1$2=[redacted]");
            sanitized = QuotedSecretFieldPattern.Replace(sanitized, "$1=[redacted]");
            sanitized = SecretFieldPattern.Replace(sanitized, "$1=[redacted]");
            sanitized = MultiSpacePattern.Replace(sanitized, " ").Trim();
            return sanitized.Length > maxChars ? sanitized.Substring(0, maxChars) : sanitized;
        }
    }

    /// <summary>Centralizes the Gateway control message types.</summary>
    internal static class ControlMessages
    {
        public const string Auth = "auth";
        public const string MatchJoinRoom = "match_join_room_v2";
        public const string MatchJoinPool = "match_join_pool_v2";
        public const string MatchJoinFactionPool = "match_join_pool_v3";
        public const string MatchJoinFactionRankPool = "match_join_rank_pool_v3";
        public const string MatchJoinRankPool = "match_join_rank_pool_v2";
        public const string NetworkClustersGet = "network_clusters_get";
        public const string NetworkQualityReport = "network_quality_report_v1";
        public const string RoomSwitchState = "room_switch_state";
        public const string RoomSwitchCurrent = "room_switch_current";
        public const string MatchTicketGet = "match_ticket_get";
        public const string MatchTicketHeartbeat = "match_ticket_heartbeat";
        public const string MatchTicketCancel = "match_ticket_cancel";
        public const string MatchTicketUpdated = "match_ticket_updated";
        public const string PartyCreate = "party_create";
        public const string PartyCurrent = "party_current";
        public const string PartyGet = "party_get";
        public const string PartyJoin = "party_join";
        public const string PartyInvite = "party_invite";
        public const string PartyInviteList = "party_invite_list";
        public const string PartyInviteReject = "party_invite_reject";
        public const string PartyInviteRevoke = "party_invite_revoke";
        public const string PartyInvitesUpdated = "party_invites_updated";
        public const string PartyLeave = "party_leave";
        public const string PartyTransferLeader = "party_transfer_leader";
        public const string PartyHeartbeat = "party_heartbeat";
        public const string PartySetState = "party_set_state";
        public const string PartyUpdated = "party_updated";
        public const string RoomGet = "room_get";
        public const string RoomList = "room_list_v2";
        public const string RoomPrivateCreate = "room_private_create";
        public const string RoomCredential = "room_credential";
        public const string RoomLeave = "room_leave";
        public const string RoomConnect = "room_connect";
        public const string LocalRoomJoin = "local_room_join";
        public const string LocalRoomData = "local_room_data";
        public const string LocalRoomLeave = "local_room_leave";
        public const string LocalRoomMessage = "local_room_message";
        public const string Error = "error";
        public const string Ping = "ping";
        public const string Pong = "pong";
    }
}
