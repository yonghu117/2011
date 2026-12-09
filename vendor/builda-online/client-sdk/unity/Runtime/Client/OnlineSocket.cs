using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Diagnostics;
using System.Linq;
using System.Runtime.ExceptionServices;
using System.Threading;
using System.Threading.Tasks;
using Newtonsoft.Json.Linq;
#if UNITY_5_3_OR_NEWER
using UnityEngine;
using UnityEngine.Networking;
#endif

namespace Cysj.Online
{
    /// <summary>Represents a joined authoritative Room and hides the platform runtime location, credentials, and signaling details.</summary>
    public sealed class OnlineRoom
    {
        private readonly OnlineSocket socket;
        internal bool Left;

        internal OnlineRoom(string roomId, OnlineSocket socket)
        {
            RoomId = roomId;
            this.socket = socket;
        }

        public string RoomId { get; }
        public int Generation { get; internal set; }
        public string SessionId { get; internal set; } = string.Empty;
        public IReadOnlyList<JObject> Presences { get; internal set; } = Array.Empty<JObject>();

        /// <summary>Sends a message over the reliable gameplay channel.</summary>
        public void SendReliable(int opCode, byte[] data) => socket.SendRoomData(RoomId, OnlineProtocol.GameReliable, opCode, data);

        /// <summary>Sends a critical intent over the reliable control channel.</summary>
        public void SendControl(int opCode, byte[] data) => socket.SendRoomData(RoomId, OnlineProtocol.ControlReliable, opCode, data);

        /// <summary>Sends latest-wins state over the unreliable channel.</summary>
        public void SendUnreliable(int opCode, byte[] data) => socket.SendRoomData(RoomId, OnlineProtocol.StateUnreliable, opCode, data);

        /// <summary>Actively leaves the Room and disables automatic reconnect.</summary>
        public Task LeaveAsync() => Left ? Task.CompletedTask : socket.LeaveRoomHandleAsync(this);

        /// <summary>Joins the host chat group using the current Room ID as the group ID; teamId is decided by the game.</summary>
        public Task<ChatGroupResult> JoinChatGroupAsync(int teamId, CancellationToken cancellationToken = default) =>
            socket.JoinChatGroupAsync(RoomId, teamId, cancellationToken);

        /// <summary>Actively quits the host chat group of the current Room; succeeds idempotently when not in the group.</summary>
        public Task<ChatGroupResult> QuitChatGroupAsync(CancellationToken cancellationToken = default) =>
            socket.QuitChatGroupAsync(RoomId, cancellationToken);
    }

    /// <summary>Implements Match, Party, Room, invitations, and automatic reconnect on the Unity side.</summary>
    public sealed partial class OnlineSocket : IDisposable
    {
        private enum ControlRequestPolicy
        {
            ReplayOnce,
            AmbiguousMutation,
            TransportBound,
        }
        internal sealed class RoomEntry
        {
            internal string ResumeToken;
            internal string Region;
            internal string ClusterId;
            internal IRoomTransport Transport;
            internal JObject Issued;
            internal OnlineRoom Room;
            internal bool Terminal;
            internal bool InitialStateReceived;
            internal bool SwitchDisconnected;
            internal bool Reconnecting;
            internal string LeaveOperation;
            internal Task LeaveTask;
            internal readonly TaskCompletionSource<bool> ActivationPending = UnityAsync.NewCompletionSource<bool>();
            internal long TransferTargetGeneration;
            internal long TransferStartedAtMilliseconds;
        }

        /// <summary>
        /// Authentication failure seen by pipelined requests. Definite: the Gateway answered auth with an error (or auth was never
        /// written), so pipelined requests had no effect. Otherwise the role may have been bound and pipelined requests may have run.
        /// </summary>
        private sealed class AuthenticationFailure
        {
            internal Exception Error;
            internal bool Definite;
        }

        /// <summary>The in-flight ConnectAsync: requests issued meanwhile are written right after the auth frame.</summary>
        private sealed class PendingAuthentication
        {
            internal readonly TaskCompletionSource<bool> AuthSent = UnityAsync.NewCompletionSource<bool>();
            /// <summary>Null on success, otherwise the classified failure; it never faults.</summary>
            internal readonly TaskCompletionSource<AuthenticationFailure> Outcome = UnityAsync.NewCompletionSource<AuthenticationFailure>();
            internal volatile bool AuthWritten;

            internal void Fail(Exception error)
            {
                AuthSent.TrySetException(error);
                _ = AuthSent.Task.Exception;
                var code = (error as OnlineException)?.Code;
                Outcome.TrySetResult(new AuthenticationFailure
                {
                    Error = error,
                    Definite = !AuthWritten || (code != null && !AuthOutcomeUnknownCodes.Contains(code)),
                });
            }
        }

        /// <summary>Errors that leave an already written auth frame with an unknown server-side outcome.</summary>
        private static readonly HashSet<string> AuthOutcomeUnknownCodes = new HashSet<string> { "CONTROL_OUTCOME_UNKNOWN", "REQUEST_TIMEOUT", "GATEWAY_CLOSED", "AUTH_FAILED" };
        private static readonly HashSet<string> AdmissionRequestTypes = new HashSet<string> { "match_join_room", "match_join_pool", "match_join_rank_pool", "match_join_room_v2", "match_join_pool_v2", "match_join_rank_pool_v2", "match_join_pool_v3", "match_join_rank_pool_v3", "room_private_create" };
        /// <summary>How long an SDK-generated idempotency key is kept for an identical retry after an unknown pipelined outcome.</summary>
        private const long AmbiguousAdmissionKeyTtlMilliseconds = 300_000;
        private const int AmbiguousAdmissionKeyLimit = 32;
        /// <summary>Server Room WebSocket authentication window; a pre-opened socket must deliver its first frame well inside it.</summary>
        private const long RoomWebSocketServerAuthWindowMilliseconds = 5000;
        /// <summary>Above this control RTT the pre-open idle budget becomes too tight on lossy links, so reconnect opens normally.</summary>
        private const long RoomWebSocketPreopenMaxRttMilliseconds = 1000;
        private const long RoomWebSocketPreopenMaxIdleMilliseconds = 2000;
        private readonly object ambiguousAdmissionSync = new object();
        private readonly Dictionary<string, KeyValuePair<string, long>> ambiguousAdmissionKeys = new Dictionary<string, KeyValuePair<string, long>>();
        private readonly LinkedList<string> ambiguousAdmissionOrder = new LinkedList<string>();
        private volatile PendingAuthentication authenticating;
        private long authRttMillis = -1;

        private readonly OnlineClientConfig config;
        private readonly ControlConnection control;
        private readonly SynchronizationContext mainContext;
        private readonly Dictionary<string, long> completedLeaves = new Dictionary<string, long>();
        private readonly Dictionary<string, JObject> credentials = new Dictionary<string, JObject>();
        private readonly ConcurrentDictionary<string, JObject> latestMatchTickets = new ConcurrentDictionary<string, JObject>();
        private readonly ConcurrentDictionary<string, TaskCompletionSource<bool>> matchTicketSignals = new ConcurrentDictionary<string, TaskCompletionSource<bool>>();
        internal readonly ConcurrentDictionary<string, RoomEntry> rooms = new ConcurrentDictionary<string, RoomEntry>();
        private readonly Dictionary<string, long> roomRttMillis = new Dictionary<string, long>();
        private sealed class PendingRoomPong
        {
            internal string RoomId;
            internal string Nonce;
            internal IRoomTransport Transport;
            internal Stopwatch Watch = Stopwatch.StartNew();
            internal TaskCompletionSource<long> Completion = UnityAsync.NewCompletionSource<long>();
        }
        private readonly ConcurrentDictionary<string, PendingRoomPong> pendingRoomPongs = new ConcurrentDictionary<string, PendingRoomPong>();
        private readonly RoomNetworkMonitor roomNetwork = new RoomNetworkMonitor();
        private Task roomHeartbeatTask;
        private readonly Dictionary<string, TaskCompletionSource<bool>> pendingRoomLeaves = new Dictionary<string, TaskCompletionSource<bool>>();
        // Rooms whose chat group was joined successfully, with their teamId; used to auto-quit the group on leave, Room close, and Socket close.
        private readonly Dictionary<string, int> chatGroups = new Dictionary<string, int>();
        internal IHostChatGroupBridge chatGroupBridge = HostChatGroupBridgeFactory.Create();
        // Subscribe to host messages only while at least one Room is in a chat group; unsubscribe once every group has been quit.
        private IDisposable chatMessageSubscription;
        internal static readonly TimeSpan ChatGroupRequestTimeout = TimeSpan.FromSeconds(10);
        // Rooms whose enterRoom was notified to the host; leaveRoom is auto-notified on leave, Room close, reconnect grace exhaustion, and Socket close.
        private readonly HashSet<string> hostRooms = new HashSet<string>();
        internal static readonly TimeSpan HostRoomRequestTimeout = TimeSpan.FromSeconds(10);
        internal static readonly TimeSpan RoomInviteRequestTimeout = TimeSpan.FromSeconds(10);
        private long sequence;
        private long? gatewayRttMillis;
        private OnlineSession session;
        private readonly string clientSessionId = Guid.NewGuid().ToString("N");
        private readonly Stopwatch diagnosticClock = Stopwatch.StartNew();
        private string serverConnectionId = string.Empty;
        private string authTraceId = string.Empty;
        private string lastTraceId = string.Empty;
        private readonly object diagnosticSync = new object();
        private long diagnosticSequence;
        private readonly Queue<JObject> diagnosticsHistory = new Queue<JObject>();
        private readonly Dictionary<string, OnlineRoomClosedEvent> roomFailures = new Dictionary<string, OnlineRoomClosedEvent>();
        private readonly LinkedList<string> roomFailureOrder = new LinkedList<string>();
        private OnlineRoomClosedEvent latestRoomFailure;
        private const int DiagnosticHistoryLimit = 64;
        private const int RoomFailureHistoryLimit = 32;
        private readonly object gatewayRecoveryGate = new object();
        private Task gatewayRecoveryTask;
        private bool closing;
        private bool closedRaised;
        private bool partyInvitesSubscribed;
        private readonly Dictionary<string, JObject> partyInvites = new Dictionary<string, JObject>();
        // The WebSocket receive thread and main-thread APIs read and write the two invitation projections concurrently; every access must hold this lock.
        private readonly object inviteSync = new object();
        private JObject currentParty;
        private CancellationTokenSource leaseLifetime;
        private Task leaseHeartbeatTask;
        private CancellationTokenSource networkProbeLifetime;
        private readonly NetworkProbeSchedule networkProbeSchedule = new NetworkProbeSchedule();
        private JObject networkQuality = EmptyNetworkQuality();
        private int networkReachability = -1;
        /// <summary>Grace period for recovering an authoritative terminal Ticket after the Match deadline.</summary>
        private static readonly TimeSpan MatchRecoveryGrace = TimeSpan.FromSeconds(30);
        /// <summary>Cadence for actively querying snapshots when pushes are missing while settling a non-cancelable Ticket.</summary>
        private static readonly TimeSpan MatchSettlePollInterval = TimeSpan.FromSeconds(2);
        /// <summary>Minimum wait budget for settling, covering formation and Room cold start; when the authoritative deadline is later, the authoritative deadline plus grace applies.</summary>
        private static readonly TimeSpan MatchSettleMinTimeout = TimeSpan.FromSeconds(90);
        /// <summary>Bounded retry count for cancellations that race with server versions.</summary>
        private const int MatchSettleCancelAttempts = 5;

        internal OnlineSocket(OnlineClientConfig config)
        {
            this.config = config;
            mainContext = SynchronizationContext.Current;
            control = new ControlConnection(config.GatewayUrl, config.GatewayConnectTimeout, config.RequestTimeout);
            control.PushReceived += HandleControlPush;
            control.Closed += (code, reason) =>
            {
                if (closing) RaiseClosed(code, reason);
            };
            LoadNetworkQualityCache();
        }

        public event Action Connected;
        public event Action<int, string> Closed;
        public event Action<int> GatewayReconnecting;
        public event Action GatewayReconnected;
        public event Action<OnlineException> ErrorReceived;
        public event Action<JObject> MatchTicketUpdated;
        public event Action<JObject> PartyUpdated;
        public event Action<JObject> PartyInviteReceived;
        public event Action<IReadOnlyList<JObject>> PartyInvitesUpdated;
        public event Action<RoomMessage> RoomMessageReceived;
        public event Action<string, JObject> RoomPresenceChanged;
        public event Action<string, string> RoomClosed;
        public event Action<OnlineRoomClosedEvent> RoomClosedDetail;
        public event Action<RoomReconnectEvent> RoomReconnecting;
        public event Action<string> RoomReconnected;
        public event Action<RoomNetworkStatus> RoomNetworkUpdated;
        public event Action<RoomTransferStartedEvent> RoomTransferStarted;
        public event Action<RoomTransferCompletedEvent> RoomTransferCompleted;
        public event Action<string, JObject> MatchPresenceChanged;
        public event Action<ChatMessage> ChatMessageReceived;

        /// <summary>Connects to the Gateway and authenticates with the platform runtime token.</summary>
        public async Task ConnectAsync(OnlineSession onlineSession, CancellationToken cancellationToken = default)
        {
            if (onlineSession == null) throw new ArgumentNullException(nameof(onlineSession));
            closing = false;
            closedRaised = false;
            // Requests issued before this completes (such as a Match admission) are written right after the auth frame; the
            // Gateway handles one connection's messages in order, so they run as the authenticated role or fail with auth.
            var pending = new PendingAuthentication();
            authenticating = pending;
            try
            {
                await ConnectAndAuthenticateAsync(onlineSession, config.GatewayConnectTimeout, true, cancellationToken, pending);
            }
            catch (Exception error)
            {
                pending.Fail(error);
                throw;
            }
            finally
            {
                if (ReferenceEquals(authenticating, pending)) authenticating = null;
            }
            StartNetworkProbe();
        }

        /// <summary>Establishes and authenticates one Gateway connection; the recovery path does not re-dispatch the initial Connected.</summary>
        private async Task ConnectAndAuthenticateAsync(OnlineSession onlineSession, TimeSpan timeout, bool emitConnected, CancellationToken cancellationToken, PendingAuthentication pending = null)
        {
            await control.ConnectAsync(cancellationToken, timeout);
            JObject result;
            var authStarted = Stopwatch.StartNew();
            RecordDiagnostic("control_auth_started");
            try
            {
                var authentication = RequestAsync(ControlMessages.Auth, new JObject
                {
                    ["token"] = onlineSession.Token,
                    ["game_id"] = config.GameId,
                }, cancellationToken);
                if (pending != null) pending.AuthWritten = true;
                pending?.AuthSent.TrySetResult(true);
                result = (JObject)await authentication;
            }
            catch (Exception error)
            {
                RecordDiagnosticError("control_auth_failed", error, durationMs: authStarted.ElapsedMilliseconds);
                control.Abort("authentication_failed");
                throw;
            }
            onlineSession.UserId = result.Value<string>("user_id") ?? string.Empty;
            onlineSession.GameId = result.Value<string>("game_id") ?? string.Empty;
            onlineSession.OnlineCompatibilityRevision = result.Value<long?>("online_compatibility_revision") ?? 0;
            onlineSession.ExpiresAtUnixSeconds = result.Value<long?>("expires_at_unix_seconds") ?? 0;
            var connectionId = result.Value<string>("connection_id") ?? string.Empty;
            if (!string.IsNullOrEmpty(connectionId))
            {
                onlineSession.ConnectionId = connectionId;
                serverConnectionId = connectionId;
            }
            var traceId = result.Value<string>("trace_id") ?? string.Empty;
            if (!string.IsNullOrEmpty(traceId))
            {
                onlineSession.AuthTraceId = traceId;
                authTraceId = traceId;
                lastTraceId = traceId;
            }
            if (string.IsNullOrEmpty(onlineSession.UserId) || onlineSession.GameId != config.GameId)
            {
                var authReason = string.IsNullOrEmpty(onlineSession.UserId) ? "token_invalid" : "game_mismatch";
                var mismatch = new OnlineException(
                    "AUTH_FAILED",
                    "Builda Online authentication failed",
                    traceId: authTraceId,
                    authReason: authReason,
                    stage: "control_auth");
                RecordDiagnosticError("control_auth_failed", mismatch, durationMs: authStarted.ElapsedMilliseconds);
                control.Abort("authentication_failed");
                throw mismatch;
            }
            session = onlineSession;
            Interlocked.Exchange(ref authRttMillis, authStarted.ElapsedMilliseconds);
            RecordDiagnostic("control_authenticated", durationMs: authStarted.ElapsedMilliseconds, traceId: authTraceId);
            if (pending != null)
            {
                // Later requests use the normal path; follow-up reads inside connect never wait on themselves.
                if (ReferenceEquals(authenticating, pending)) authenticating = null;
                pending.Outcome.TrySetResult(null);
            }
            // A fresh connect has no Room to protect, so the best-effort switch restore runs in the background; Gateway
            // recovery keeps awaiting it because existing Rooms may depend on the result.
            if (emitConnected) _ = RestoreRoomSwitchAsync();
            else await RestoreRoomSwitchAsync();
            StartLeaseHeartbeat();
            // The invitation snapshot is only a best-effort projection; a failure must not break the authenticated Gateway session, and later pushes realign it.
            if (partyInvitesSubscribed)
            {
                try { ApplyPartyInvites(await RequestObjectAsync(ControlMessages.PartyInviteList, new JObject(), cancellationToken)); }
                catch (OperationCanceledException) { throw; }
                catch { /* keep the local projection */ }
            }
            if (emitConnected) Dispatch(() => Connected?.Invoke());
        }

        /// <summary>Creates a Match Ticket with a Room Admission.</summary>
        public Task<JObject> JoinRoomAsync(string matchKey, MatchJoinOptions options = null, CancellationToken cancellationToken = default)
        {
            options ??= new MatchJoinOptions();
            var payload = JoinPayload(matchKey, options);
            if (!string.IsNullOrEmpty(options.TargetRoomId)) payload["target_room_id"] = options.TargetRoomId;
            payload["allow_create"] = options.AllowCreate;
            return RequestObjectAsync(ControlMessages.MatchJoinRoom, StableAdmissionKey(ControlMessages.MatchJoinRoom, payload, options.IdempotencyKey), cancellationToken, ControlRequestPolicy.ReplayOnce);
        }

        /// <summary>Joins a Room-mode or private Room with its Room ID; the Room ID itself is the Online admission credential.</summary>
        public async Task<JObject> JoinRoomByIdAsync(string roomId, MatchJoinOptions options = null, CancellationToken cancellationToken = default)
        {
            var room = await GetRoomAsync(roomId, cancellationToken);
            var activity = room["activity"] as JObject;
            var matchKey = activity?["queue_name"]?.Value<string>() ?? string.Empty;
            var mode = activity?["mode"]?.Value<string>() ?? string.Empty;
            var accessKind = room["access_kind"]?.Value<string>() ?? string.Empty;
            if (string.IsNullOrEmpty(matchKey) || !(accessKind == "private" || (accessKind == "public" && mode == "room")))
                throw new OnlineException("ROOM_ID_NOT_JOINABLE", "Room ID does not identify a directly joinable room");
            options ??= new MatchJoinOptions();
            var directJoin = new MatchJoinOptions
            {
                Preferences = options.Preferences,
                PartyId = options.PartyId,
                PartyRevision = options.PartyRevision,
                FactionId = options.FactionId,
                MemberFactions = options.MemberFactions,
                IdempotencyKey = options.IdempotencyKey,
                TargetRoomId = roomId,
                AllowCreate = false,
            };
            return await JoinRoomAsync(matchKey, directJoin, cancellationToken);
        }

        /// <summary>Creates a Match Ticket with a regular pool Admission.</summary>
        public Task<JObject> JoinPoolAsync(string matchKey, MatchJoinOptions options = null, CancellationToken cancellationToken = default)
        {
            options ??= new MatchJoinOptions();
            var type = options.FactionId != null || options.MemberFactions != null ? ControlMessages.MatchJoinFactionPool : ControlMessages.MatchJoinPool;
            return RequestObjectAsync(type, StableAdmissionKey(type, JoinPayload(matchKey, options), options.IdempotencyKey), cancellationToken, ControlRequestPolicy.ReplayOnce);
        }

        /// <summary>Creates a ranked Ticket with a client-supplied score; omitting the score is only for legacy-call compatibility.</summary>
        public Task<JObject> JoinRankPoolAsync(string matchKey, MatchJoinOptions options = null, CancellationToken cancellationToken = default)
        {
            options ??= new MatchJoinOptions();
            var payload = JoinPayload(matchKey, options);
            if (options.RankScore.HasValue) payload["rank_score"] = options.RankScore.Value;
            if (options.MemberRankScores != null) payload["member_rank_scores"] = JObject.FromObject(options.MemberRankScores);
            var type = options.FactionId != null || options.MemberFactions != null ? ControlMessages.MatchJoinFactionRankPool : ControlMessages.MatchJoinRankPool;
            return RequestObjectAsync(type, StableAdmissionKey(type, payload, options.IdempotencyKey), cancellationToken, ControlRequestPolicy.ReplayOnce);
        }

        /// <summary>Queries and restores the authoritative Ticket snapshot.</summary>
        public async Task<JObject> GetMatchTicketAsync(string ticketId, long? ticketVersion = null, CancellationToken cancellationToken = default)
        {
            var payload = new JObject { ["ticket_id"] = ticketId };
            if (ticketVersion.HasValue) payload["ticket_version"] = ticketVersion.Value;
            var ticket = await RequestObjectAsync(ControlMessages.MatchTicketGet, payload, cancellationToken, ControlRequestPolicy.ReplayOnce);
            RememberMatchTicket(ticket);
            return ticket;
        }

        /// <summary>Renews a Ticket that can still wait or confirm.</summary>
        public Task<JObject> HeartbeatMatchTicketAsync(string ticketId, long ticketVersion, string idempotencyKey = "", CancellationToken cancellationToken = default)
            => TicketMutationAsync(ControlMessages.MatchTicketHeartbeat, ticketId, ticketVersion, idempotencyKey, cancellationToken);

        /// <summary>Waits for the Ticket to reach RoomReady, renewing it automatically during waiting, formation, and Room cold start.</summary>
        public async Task<JObject> WaitForMatchTicketReadyAsync(JObject ticket, TimeSpan? heartbeatInterval = null, CancellationToken cancellationToken = default)
        {
            if (ticket == null) throw new ArgumentNullException(nameof(ticket));
            var ticketId = ticket.Value<string>("ticket_id") ?? string.Empty;
            var ticketVersion = ticket.Value<long>("ticket_version");
            if (string.IsNullOrEmpty(ticketId) || ticketVersion < 0)
                throw new OnlineException("MATCH_TICKET_INVALID", "Ticket identifier is invalid");
            RememberMatchTicket(ticket);
            var interval = heartbeatInterval ?? TimeSpan.FromSeconds(5);
            if (interval < TimeSpan.FromSeconds(1)) interval = TimeSpan.FromSeconds(1);
            var matchDeadlineMillis = ticket.Value<long?>("match_deadline_at_millis") ?? 0;
            var recoveryDeadline = matchDeadlineMillis > 0
                ? DateTimeOffset.FromUnixTimeMilliseconds(matchDeadlineMillis).AddSeconds(30)
                : DateTimeOffset.MaxValue;
            var heartbeatSequence = 0;
            var nextHeartbeatAt = DateTimeOffset.UtcNow + interval;
            while (!closing)
            {
                cancellationToken.ThrowIfCancellationRequested();
                if (DateTimeOffset.UtcNow >= recoveryDeadline)
                    throw new OnlineException("MATCH_RECOVERY_TIMEOUT", "Authoritative terminal state is still unavailable after the Ticket deadline");
                if (!control.IsOpen)
                {
                    await RecoverGatewayAsync(cancellationToken);
                    try
                    {
                        ticket = await GetMatchTicketAsync(ticketId, ticketVersion, cancellationToken);
                        nextHeartbeatAt = DateTimeOffset.UtcNow + interval;
                    }
                    catch (OnlineException error) when (IsStaleMatchTicketException(error))
                    {
                        var resynced = await ResyncStaleMatchTicketAsync(ticketId, cancellationToken);
                        if (resynced != null) ticket = resynced;
                        nextHeartbeatAt = DateTimeOffset.UtcNow + interval;
                        continue;
                    }
                    catch (OnlineException error) when (IsRecoverableControlException(error))
                    {
                        continue;
                    }
                }
                var latest = latestMatchTickets.TryGetValue(ticketId, out var cached) ? cached : ticket;
                var status = latest.Value<string>("status") ?? string.Empty;
                if (status == "room_ready" || status == "confirmed" || IsTerminalMatchTicket(status))
                    return latest;
                if (latest.Value<long>("ticket_version") != ticketVersion)
                {
                    // Requeue only raises the fencing version of the same Ticket; the waiting state must keep renewing its lease.
                    ticket = latest;
                    ticketVersion = latest.Value<long>("ticket_version");
                    continue;
                }
                // The heartbeat is an unconditional wall-clock lease-renewal cadence; pushes only wake it early and must not postpone the next renewal.
                var waitFor = nextHeartbeatAt - DateTimeOffset.UtcNow;
                if (waitFor < TimeSpan.Zero) waitFor = TimeSpan.Zero;
                await WaitForMatchTicketUpdateAsync(ticketId, latest, waitFor, cancellationToken);
                if (latestMatchTickets.TryGetValue(ticketId, out var refreshed) && !ReferenceEquals(refreshed, latest)) continue;
                if (DateTimeOffset.UtcNow < nextHeartbeatAt) continue;
                if (!control.IsOpen) continue;
                try
                {
                    // A RoomReady push that lands while the renewal is in flight ends the wait at once instead of one round trip later.
                    var renewed = await RaceMatchTicketWaitEndAsync(ticketId, HeartbeatMatchTicketAsync(
                        ticketId,
                        ticketVersion,
                        $"sdk-wait-{ticketId}-{++heartbeatSequence}",
                        cancellationToken), cancellationToken);
                    if (renewed == null) continue;
                    ticket = renewed;
                    nextHeartbeatAt = DateTimeOffset.UtcNow + interval;
                }
                catch (OnlineException error) when (IsStaleMatchTicketException(error))
                {
                    // A STALE heartbeat means requeue raised the version without renewing; resync the latest snapshot with an unversioned get and renew.
                    var resynced = await ResyncStaleMatchTicketAsync(ticketId, cancellationToken);
                    if (resynced != null) ticket = resynced;
                    nextHeartbeatAt = DateTimeOffset.UtcNow + interval;
                }
                catch (OnlineException error) when (IsRecoverableControlException(error))
                {
                    // Brief network jitter or a platform rolling release only affects this heartbeat; keep recovering the original Ticket without creating a new Admission.
                    nextHeartbeatAt = DateTimeOffset.UtcNow + interval;
                }
            }
            throw new OnlineException("GATEWAY_CLOSED", "Gateway closed while waiting for Match");
        }

        /// <summary>Cancels a Ticket that is still cancelable.</summary>
        public Task<JObject> CancelMatchTicketAsync(string ticketId, long ticketVersion, string idempotencyKey = "", CancellationToken cancellationToken = default)
            => TicketMutationAsync(ControlMessages.MatchTicketCancel, ticketId, ticketVersion, idempotencyKey, cancellationToken);

        /// <summary>
        /// Settles a possibly still-alive Ticket into an authoritative terminal state: a waiting Ticket is canceled directly with version races handled; non-cancelable states such as formed or RoomReady
        /// wait, bounded, for a terminal state or a requeue back to waiting. "confirmed" means the Room was already entered; it is returned as is, and the caller should actively leave through the Room handle.
        /// </summary>
        public async Task<JObject> SettleMatchTicketAsync(JObject ticket, string idempotencyKey = "", CancellationToken cancellationToken = default)
        {
            if (ticket == null) throw new ArgumentNullException(nameof(ticket));
            var ticketId = ticket.Value<string>("ticket_id") ?? string.Empty;
            if (string.IsNullOrEmpty(ticketId)) throw new OnlineException("MATCH_TICKET_INVALID", "Ticket identifier is invalid");
            var operationKey = EnsureKey(idempotencyKey);
            RememberMatchTicket(ticket);
            var current = latestMatchTickets.TryGetValue(ticketId, out var cached) ? cached : ticket;
            var startedAt = DateTimeOffset.UtcNow;
            var cancelSequence = 0;
            while (!closing)
            {
                cancellationToken.ThrowIfCancellationRequested();
                var status = current.Value<string>("status") ?? string.Empty;
                if (IsTerminalMatchTicket(status) || status == "confirmed") return current;
                if (DateTimeOffset.UtcNow >= MatchSettleDeadline(current, startedAt))
                    throw new OnlineException("MATCH_RECOVERY_TIMEOUT", "Ticket did not reach an authoritative terminal state before its deadline");
                if (!control.IsOpen) await RecoverGatewayAsync(cancellationToken);
                if (status == "waiting")
                {
                    if (cancelSequence >= MatchSettleCancelAttempts)
                        throw new OnlineException("MATCH_CANCEL_NOT_SETTLED", "Ticket cancellation kept racing with server-side updates");
                    cancelSequence++;
                    try
                    {
                        current = await CancelMatchTicketAsync(
                            ticketId,
                            current.Value<long>("ticket_version"),
                            $"{operationKey}-cancel-{cancelSequence}",
                            cancellationToken);
                        continue;
                    }
                    catch (OnlineException error) when (IsMatchTicketCancelRaceException(error) || IsRecoverableControlException(error))
                    {
                        // Version race, formation in progress, or queue migration: back off, re-read the latest snapshot, then decide whether to keep canceling or wait for a terminal state.
                        await UnityAsync.Delay(WithRetryJitter(250 * cancelSequence, 100), cancellationToken);
                        current = await ResyncStaleMatchTicketAsync(ticketId, cancellationToken) ?? current;
                        continue;
                    }
                }
                // matched/room_ready cannot be canceled: wait for pushes and actively query when the cadence elapses, until a terminal state or a requeue back to waiting.
                await WaitForMatchTicketUpdateAsync(ticketId, current, MatchSettlePollInterval, cancellationToken);
                if (latestMatchTickets.TryGetValue(ticketId, out var latest) && !ReferenceEquals(latest, current))
                    current = latest;
                else
                    current = await ResyncStaleMatchTicketAsync(ticketId, cancellationToken) ?? current;
            }
            throw new OnlineException("GATEWAY_CLOSED", "Gateway closed while settling the Ticket");
        }

        /// <summary>Queries the authoritative RoomDirectory snapshot.</summary>
        public Task<JObject> GetRoomAsync(string roomId, CancellationToken cancellationToken = default)
            => RequestObjectAsync(ControlMessages.RoomGet, new JObject { ["room_id"] = roomId }, cancellationToken, ControlRequestPolicy.ReplayOnce);

        /// <summary>Returns the currently public, joinable Rooms of a Room Activity.</summary>
        public Task<JObject> ListAvailableRoomsAsync(string matchKey, int limit = 20, CancellationToken cancellationToken = default)
            => RequestObjectAsync(ControlMessages.RoomList, new JObject
            {
                ["match_key"] = matchKey,
                ["limit"] = limit,
            }, cancellationToken, ControlRequestPolicy.ReplayOnce);

        /// <summary>Creates a private Room joinable only by Room ID and returns the authoritative directory and the creator Seat; usually use CreateAndConnectPrivateRoomAsync instead.</summary>
        public Task<JObject> CreatePrivateRoomAsync(string matchKey, string idempotencyKey = "", CancellationToken cancellationToken = default)
            => RequestObjectAsync(ControlMessages.RoomPrivateCreate, StableAdmissionKey(ControlMessages.RoomPrivateCreate, new JObject
            {
                ["match_key"] = matchKey,
                ["idempotency_key"] = EnsureKey(idempotencyKey),
            }, idempotencyKey), cancellationToken, ControlRequestPolicy.ReplayOnce);

        /// <summary>
        /// Creates a private Room and enters it as the creator: a private Room can be joined only by Room ID, and the creator and later members are equals inside the Room.
        /// Credential issuance and connection are handled by the SDK; the game keeps only the returned Room handle.
        /// </summary>
        public async Task<OnlineRoom> CreateAndConnectPrivateRoomAsync(string matchKey, string idempotencyKey = "", CancellationToken cancellationToken = default)
        {
            var operationKey = EnsureKey(idempotencyKey);
            // Only a caller-supplied key is forwarded so that an SDK-kept key can be reused after an unknown outcome.
            var created = await CreatePrivateRoomAsync(matchKey, idempotencyKey, cancellationToken);
            var room = created["room"] as JObject;
            // Older servers still return owner_seat; both mean the same thing: the creator's first Seat.
            var seat = created["creator_seat"] as JObject ?? created["owner_seat"] as JObject;
            var roomId = room?.Value<string>("room_id") ?? string.Empty;
            if (roomId.Length == 0 || seat == null)
                throw new OnlineException("PRIVATE_ROOM_RESPONSE_INVALID", "Private Room creation did not return a Room and creator Seat");
            var receipt = await IssueRoomCredentialAsync(
                roomId,
                room.Value<long?>("room_generation") ?? 0,
                seat.Value<long?>("presence_epoch") ?? 0,
                $"{operationKey}-credential",
                cancellationToken);
            if (receipt.RoomId != roomId)
                throw new OnlineException("ROOM_CREDENTIAL_INVALID", "Credential receipt does not match the created Room");
            return await ConnectRoomAsync(roomId, cancellationToken);
        }

        /// <summary>Issues first-connect or reconnect credentials and caches them only in memory.</summary>
        public async Task<RoomCredentialReceipt> IssueRoomCredentialAsync(string roomId, long generation, long expectedPresenceEpoch, string idempotencyKey = "", CancellationToken cancellationToken = default)
        {
            var issued = await RequestObjectAsync(ControlMessages.RoomCredential, new JObject
            {
                ["room_id"] = roomId,
                ["room_generation"] = generation,
                ["expected_presence_epoch"] = expectedPresenceEpoch,
                ["idempotency_key"] = EnsureKey(idempotencyKey),
            }, cancellationToken, ControlRequestPolicy.ReplayOnce);
            credentials[roomId] = issued;
            return PublicCredentialReceipt(issued);
        }

        /// <summary>Joins the Room with the credentials most recently issued or obtained by accepting an invitation.</summary>
        public async Task<OnlineRoom> ConnectRoomAsync(string roomId, CancellationToken cancellationToken = default)
            => await ConnectRoomWithFallbackAsync(roomId, false, cancellationToken);

        // 普通建连与转场重连使用相同降级门禁，重连保留当前目标句柄与宿主身份。
        private async Task<OnlineRoom> ConnectRoomWithFallbackAsync(string roomId, bool reconnecting, CancellationToken cancellationToken)
        {
            if (!credentials.TryGetValue(roomId, out var issued)) throw new OnlineException("ROOM_CREDENTIAL_MISSING", "Issue a Room credential first");
            try
            {
                return await ConnectRoomInternalAsync(roomId, issued, reconnecting, cancellationToken);
            }
            catch (Exception error) when ((issued.Value<string>("room_transport") ?? "webrtc") == "webrtc"
                && IsWebRtcFallbackEligible(error) && TryGetWebSocketTransport(issued, out _))
            {
                var credential = issued["credential"] as JObject ?? new JObject();
                await IssueRoomCredentialAsync(
                    roomId,
                    credential.Value<long>("room_generation"),
                    credential.Value<long>("presence_epoch"),
                    $"websocket-fallback-{roomId}-{DateTimeOffset.UtcNow.ToUnixTimeMilliseconds()}",
                    cancellationToken);
                return await ConnectRoomInternalAsync(roomId, credentials[roomId], reconnecting, cancellationToken, true);
            }
        }

        /// <summary>Idempotently creates a Party by the partyKey declared at deploy time.</summary>
        public async Task<JObject> CreatePartyAsync(string partyKey, string idempotencyKey = "", CancellationToken cancellationToken = default)
        {
            currentParty = await RequestObjectAsync(ControlMessages.PartyCreate, new JObject { ["party_key"] = partyKey, ["idempotency_key"] = EnsureKey(idempotencyKey) }, cancellationToken, ControlRequestPolicy.ReplayOnce);
            return currentParty;
        }

        /// <summary>Gets the authoritative Party snapshot.</summary>
        public async Task<JObject> GetPartyAsync(string partyId, CancellationToken cancellationToken = default)
        {
            currentParty = await RequestObjectAsync(ControlMessages.PartyGet, new JObject { ["party_id"] = partyId }, cancellationToken, ControlRequestPolicy.ReplayOnce);
            return currentParty;
        }

        /// <summary>Restores the Party of the current authenticated role; returns null when the role is not in a Party.</summary>
        public async Task<JObject> GetCurrentPartyAsync(CancellationToken cancellationToken = default)
        {
            var result = await RequestObjectAsync(ControlMessages.PartyCurrent, new JObject(), cancellationToken, ControlRequestPolicy.ReplayOnce);
            currentParty = result["party"] as JObject;
            return currentParty;
        }

        /// <summary>The party leader creates a time-limited Party invitation.</summary>
        public Task<JObject> InvitePartyMemberAsync(string partyId, long expectedRevision, string targetRoleId, string idempotencyKey = "", int expiresInMillis = 60000, CancellationToken cancellationToken = default)
            => RequestObjectAsync(ControlMessages.PartyInvite, new JObject
            {
                ["party_id"] = partyId, ["expected_revision"] = expectedRevision, ["target_role_id"] = targetRoleId,
                ["idempotency_key"] = EnsureKey(idempotencyKey), ["expires_in_millis"] = expiresInMillis,
            }, cancellationToken, ControlRequestPolicy.ReplayOnce);

        /// <summary>Subscribes to Party invitations and immediately restores currently pending invitations; call after registering events.</summary>
        public async Task<IReadOnlyList<JObject>> SubscribePartyInvitesAsync(CancellationToken cancellationToken = default)
        {
            partyInvitesSubscribed = true;
            var snapshot = await RequestObjectAsync(ControlMessages.PartyInviteList, new JObject(), cancellationToken, ControlRequestPolicy.ReplayOnce);
            return ApplyPartyInvites(snapshot);
        }

        /// <summary>Rejects a Party invitation received by the current role.</summary>
        public async Task<JObject> RejectPartyInviteAsync(string partyId, string inviteId, CancellationToken cancellationToken = default)
        {
            var result = await RequestObjectAsync(ControlMessages.PartyInviteReject, new JObject { ["party_id"] = partyId, ["invite_id"] = inviteId }, cancellationToken);
            RemovePartyInvite(inviteId);
            return result;
        }

        /// <summary>Joins the Party with a received authoritative invitation and immediately updates the local invitation snapshot.</summary>
        public async Task<JObject> AcceptPartyInviteAsync(JObject invitation, CancellationToken cancellationToken = default)
        {
            if (invitation == null) throw new ArgumentNullException(nameof(invitation));
            var result = await RequestObjectAsync(ControlMessages.PartyJoin, new JObject
            {
                ["party_id"] = invitation.Value<string>("party_id") ?? string.Empty,
                ["invite_token"] = invitation.Value<string>("invite_token") ?? string.Empty,
            }, cancellationToken);
            RemovePartyInvite(invitation.Value<string>("invite_id") ?? string.Empty);
            currentParty = result;
            return result;
        }

        /// <summary>The party leader revokes a still-pending Party invitation.</summary>
        public Task<JObject> RevokePartyInviteAsync(string partyId, string inviteId, CancellationToken cancellationToken = default)
            => RequestObjectAsync(ControlMessages.PartyInviteRevoke, new JObject { ["party_id"] = partyId, ["invite_id"] = inviteId }, cancellationToken);

        /// <summary>Leaves the Party with the membership epoch.</summary>
        public async Task<JObject> LeavePartyAsync(string partyId, long expectedRevision, long membershipEpoch, CancellationToken cancellationToken = default)
        {
            var result = await RequestObjectAsync(ControlMessages.PartyLeave, new JObject { ["party_id"] = partyId, ["expected_revision"] = expectedRevision, ["membership_epoch"] = membershipEpoch }, cancellationToken);
            currentParty = null;
            return result;
        }

        /// <summary>The current party leader transfers leadership to another member of the Party.</summary>
        public Task<JObject> TransferPartyLeaderAsync(string partyId, long expectedRevision, string newLeaderRoleId, CancellationToken cancellationToken = default)
            => RequestObjectAsync(ControlMessages.PartyTransferLeader, new JObject { ["party_id"] = partyId, ["expected_revision"] = expectedRevision, ["new_leader_role_id"] = newLeaderRoleId }, cancellationToken);

        /// <summary>Refreshes the Party member lease and acknowledges the processed version.</summary>
        public async Task<JObject> HeartbeatPartyAsync(string partyId, long membershipEpoch, long acknowledgedStateVersion, CancellationToken cancellationToken = default)
        {
            currentParty = await RequestObjectAsync(ControlMessages.PartyHeartbeat, new JObject { ["party_id"] = partyId, ["membership_epoch"] = membershipEpoch, ["acknowledged_state_version"] = acknowledgedStateVersion }, cancellationToken);
            return currentParty;
        }

        /// <summary>Switches the Party state under server-side binding-proof constraints.</summary>
        public Task<JObject> SetPartyStateAsync(string partyId, long expectedRevision, long expectedStateVersion, long expectedMemberVersion, string state, string ticketId = "", string roomId = "", CancellationToken cancellationToken = default)
            => RequestObjectAsync(ControlMessages.PartySetState, new JObject
            {
                ["party_id"] = partyId, ["expected_revision"] = expectedRevision, ["expected_state_version"] = expectedStateVersion,
                ["expected_member_version"] = expectedMemberVersion, ["state"] = state,
                ["ticket_id"] = string.IsNullOrEmpty(ticketId) ? JValue.CreateNull() : new JValue(ticketId),
                ["room_id"] = string.IsNullOrEmpty(roomId) ? JValue.CreateNull() : new JValue(roomId),
            }, cancellationToken);

        /// <summary>Issues credentials for a RoomReady Ticket and connects; Confirm completes automatically once the data plane arrives.</summary>
        public async Task<OnlineRoom> ConnectMatchedRoomAsync(JObject ticket, string idempotencyKey = "", CancellationToken cancellationToken = default)
        {
            if (ticket == null) throw new ArgumentNullException(nameof(ticket));
            var current = ticket;
            var expectedPresenceEpoch = (ticket["assignment"] as JObject)?.Value<long>("presence_epoch") ?? 0;
            Exception lastError = new OnlineException("ROOM_CONNECT_FAILED", "Failed to connect to Room");
            var allAttemptsEligibleForFallback = true;
            var attemptsMade = 0;
            JObject fallbackAssignment = ticket["assignment"] as JObject;
            for (var attempt = 1; attempt <= config.GatewayRecoveryAttempts; attempt++)
            {
                attemptsMade = attempt;
                cancellationToken.ThrowIfCancellationRequested();
                if (!control.IsOpen) await RecoverGatewayAsync(cancellationToken);
                try
                {
                    if (attempt > 1)
                    {
                        current = await GetMatchTicketAsync(
                            ticket.Value<string>("ticket_id") ?? string.Empty,
                            ticket.Value<long>("ticket_version"),
                            cancellationToken);
                    }
                    var status = current.Value<string>("status") ?? string.Empty;
                    if (IsTerminalMatchTicket(status))
                        throw new OnlineException("MATCH_TICKET_TERMINAL", $"Ticket has reached a terminal state: {status}");
                    if (status != "room_ready" && status != "confirmed")
                        throw new OnlineException("MATCH_ROOM_NOT_READY", $"Ticket is not ready to connect: {status}");
                    var assignment = current["assignment"] as JObject ?? ticket["assignment"] as JObject ??
                        throw new OnlineException("ASSIGNMENT_MISSING", "Ticket does not contain Assignment");
                    fallbackAssignment = assignment;
                    var roomId = assignment.Value<string>("room_id") ?? string.Empty;
                    // 初次建连失败后，仅沿用同票同代已签发的 epoch。
                    expectedPresenceEpoch = assignment.Value<long>("presence_epoch");
                    if (credentials.TryGetValue(roomId, out var cached)
                        && (cached["sdk_match_ticket"] as JObject)?.Value<string>("ticket_id") == current.Value<string>("ticket_id")
                        && cached["credential"] is JObject cachedCredential
                        && cachedCredential.Value<long?>("room_generation") == assignment.Value<long>("room_generation"))
                    {
                        var cachedEpoch = cachedCredential.Value<long?>("presence_epoch");
                        if (cachedEpoch.HasValue && cachedEpoch.Value >= expectedPresenceEpoch)
                            expectedPresenceEpoch = cachedEpoch.Value;
                    }
                    await IssueRoomCredentialAsync(
                        roomId,
                        assignment.Value<long>("room_generation"),
                        expectedPresenceEpoch,
                        $"mc-{assignment.Value<string>("assignment_id") ?? current.Value<string>("ticket_id")}-{assignment.Value<long>("room_generation")}-{expectedPresenceEpoch}",
                        cancellationToken);
                    var credential = credentials[roomId]["credential"] as JObject ?? new JObject();
                    expectedPresenceEpoch = credential.Value<long?>("presence_epoch") ?? expectedPresenceEpoch;
                    credentials[roomId]["sdk_match_ticket"] = new JObject { ["ticket_id"] = current["ticket_id"], ["ticket_version"] = current["ticket_version"] };
                    return await ConnectRoomInternalAsync(roomId, credentials[roomId], false, cancellationToken);
                }
                catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
                {
                    throw;
                }
                catch (OnlineException error) when (error.Code == "AUTH_FAILED" || error.Code == "AUTH_REQUIRED" || error.Code == OnlineProtocol.ClientServerVersionUnsupportedCode || error.Code == "ASSIGNMENT_MISSING" || error.Code == "MATCH_TICKET_TERMINAL")
                {
                    throw;
                }
                catch (Exception error)
                {
                    lastError = error;
                    allAttemptsEligibleForFallback &= IsWebRtcFallbackEligible(error);
                    if (attempt < config.GatewayRecoveryAttempts)
                        await UnityAsync.Delay(WithRetryJitter(250 * attempt, 100), cancellationToken);
                }
            }
            if (allAttemptsEligibleForFallback && fallbackAssignment != null)
            {
                var roomId = fallbackAssignment.Value<string>("room_id") ?? string.Empty;
                await IssueRoomCredentialAsync(
                    roomId,
                    fallbackAssignment.Value<long>("room_generation"),
                    expectedPresenceEpoch,
                    $"mc-{fallbackAssignment.Value<string>("assignment_id") ?? current.Value<string>("ticket_id")}-{fallbackAssignment.Value<long>("room_generation")}-{expectedPresenceEpoch}",
                    cancellationToken);
                if (TryGetWebSocketTransport(credentials[roomId], out _))
                {
                    credentials[roomId]["sdk_match_ticket"] = new JObject { ["ticket_id"] = current["ticket_id"], ["ticket_version"] = current["ticket_version"] };
                    return await ConnectRoomInternalAsync(roomId, credentials[roomId], false, cancellationToken, true);
                }
            }
            var failedRoomId = fallbackAssignment?.Value<string>("room_id") ?? string.Empty;
            if (!string.IsNullOrEmpty(failedRoomId))
            {
                var onlineError = lastError as OnlineException;
                RecordRoomFailure(new OnlineRoomClosedEvent
                {
                    RoomId = failedRoomId,
                    Reason = "room_connect_failed",
                    ErrorCode = onlineError?.Code ?? "ROOM_CONNECT_FAILED",
                    Attempts = attemptsMade,
                    TraceId = onlineError?.TraceId ?? string.Empty,
                    Message = OnlineProtocol.SanitizeDiagnosticText(lastError.Message),
                    OccurredAtMs = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds(),
                });
            }
            throw lastError;
        }

        /// <summary>
        /// Waits, connects, and automatically returns to waiting after a server requeue, until a Room handle is obtained or the Ticket reaches an authoritative terminal state.
        /// Each wait round is still bound by the original Ticket's Match deadline; other connection failures are rethrown as is, and the caller settles the Ticket.
        /// </summary>
        public async Task<OnlineRoom> WaitAndConnectMatchedRoomAsync(JObject ticket, TimeSpan? heartbeatInterval = null, string idempotencyKey = "", CancellationToken cancellationToken = default)
        {
            if (ticket == null) throw new ArgumentNullException(nameof(ticket));
            var operationKey = EnsureKey(idempotencyKey);
            var current = ticket;
            for (var round = 1; ; round++)
            {
                current = await WaitForMatchTicketReadyAsync(current, heartbeatInterval, cancellationToken);
                var status = current.Value<string>("status") ?? string.Empty;
                if (IsTerminalMatchTicket(status))
                    throw new OnlineException("MATCH_TICKET_TERMINAL", $"Ticket has reached a terminal state: {status}");
                try
                {
                    return await ConnectMatchedRoomAsync(current, $"{operationKey}-round-{round}", cancellationToken);
                }
                catch (OnlineException error) when (IsRequeuedMatchTicketException(error))
                {
                    // Requeue only sends the same Ticket back to waiting and raises its version; keep waiting on the latest snapshot and never create a new Admission.
                    var ticketId = current.Value<string>("ticket_id") ?? string.Empty;
                    if (latestMatchTickets.TryGetValue(ticketId, out var latest)) current = latest;
                }
            }
        }

        /// <summary>Measures the Gateway control-link RTT.</summary>
        public async Task<long> MeasureGatewayRttAsync(CancellationToken cancellationToken = default)
        {
            var stopwatch = Stopwatch.StartNew();
            await RequestAsync(ControlMessages.Ping, new JObject(), cancellationToken);
            stopwatch.Stop();
            gatewayRttMillis = stopwatch.ElapsedMilliseconds;
            return stopwatch.ElapsedMilliseconds;
        }

        /// <summary>Measures the DataChannel RTT of the given Room with reserved control messages.</summary>
        public async Task<long> MeasureRoomRttAsync(string roomId, CancellationToken cancellationToken = default)
        {
            if (!rooms.TryGetValue(roomId, out var entry) || entry.Room == null || entry.Terminal || entry.Reconnecting) throw new OnlineException("ROOM_NOT_CONNECTED", "Room is not connected");
            var nonce = $"{DateTimeOffset.UtcNow.ToUnixTimeMilliseconds()}-{Interlocked.Increment(ref sequence)}";
            var pending = new PendingRoomPong { RoomId = roomId, Nonce = nonce, Transport = entry.Transport };
            if (!pendingRoomPongs.TryAdd(roomId, pending)) throw new OnlineException("ROOM_PING_PENDING", "Room measurement already pending");
            try
            {
                entry.Transport.Send(OnlineProtocol.ControlReliable, OnlineProtocol.TransportPing, RoomFrameCodec.EncodeJson(new JObject { ["nonce"] = nonce }), sequence);
                var rtt = await UnityAsync.WaitAsync(
                    pending.Completion.Task,
                    TimeSpan.FromSeconds(5),
                    () => new OnlineException("ROOM_PING_TIMEOUT", "Room RTT measurement timed out"),
                    cancellationToken);
                if (closing || !rooms.TryGetValue(roomId, out var current) || current != entry || current.Terminal || current.Reconnecting)
                    throw new OnlineException("ROOM_NOT_CONNECTED", "Room connection changed");
                roomRttMillis[roomId] = rtt;
                return rtt;
            }
            finally
            {
                ((ICollection<KeyValuePair<string, PendingRoomPong>>)pendingRoomPongs).Remove(new KeyValuePair<string, PendingRoomPong>(roomId, pending));
            }
        }

        /// <summary>Reads cached measurements of the current Room connection without sending a request.</summary>
        public RoomNetworkStatus GetRoomNetworkStatus(string roomId) => roomNetwork.Get(roomId);

        private void PublishRoomNetwork(string roomId)
        {
            var value = roomNetwork.Publication(roomId);
            if (value != null) Dispatch(() =>
            {
                // A queued main-thread event must not outlive its connection generation.
                if (!closing && roomNetwork.IsCurrent(roomId, value.ConnectionIdentity)
                    && roomNetwork.Get(roomId).Status == value.Status) RoomNetworkUpdated?.Invoke(value);
            });
        }

        private void CancelRoomPongs(string roomId)
        {
            foreach (var pair in pendingRoomPongs.ToArray())
                if (pair.Value.RoomId == roomId && ((ICollection<KeyValuePair<string, PendingRoomPong>>)pendingRoomPongs).Remove(pair))
                    pair.Value.Completion.TrySetException(new OnlineException("ROOM_NOT_CONNECTED", "Room connection changed"));
        }

        private void DropRoomNetwork(string roomId)
        {
            CancelRoomPongs(roomId);
            var existed = roomNetwork.Get(roomId).Status != "closed";
            var value = roomNetwork.Remove(roomId);
            if (existed) Dispatch(() =>
            {
                if (roomNetwork.Get(roomId).Status == "closed") RoomNetworkUpdated?.Invoke(value);
            });
        }

        internal void TickRoomNetwork()
        {
            foreach (var pair in rooms.ToArray())
            {
                var entry = pair.Value;
                if (entry.Room == null || entry.Terminal || entry.Reconnecting) continue;
                roomNetwork.Tick(pair.Key, nonce => entry.Transport.Send(OnlineProtocol.ControlReliable,
                    OnlineProtocol.TransportPing, RoomFrameCodec.EncodeJson(new JObject { ["nonce"] = nonce }), Interlocked.Increment(ref sequence)), entry.Transport);
                PublishRoomNetwork(pair.Key);
            }
        }

        private async Task RunRoomHeartbeatAsync(CancellationToken token)
        {
            while (!token.IsCancellationRequested)
            {
                try { await UnityAsync.Delay(1000, token); }
                catch (OperationCanceledException) { return; }
                if (!token.IsCancellationRequested) TickRoomNetwork();
            }
        }

        /// <summary>Returns a network diagnostics snapshot that does not leak addresses, credentials, or SDP.</summary>
        public JObject NetworkSnapshot(string roomId = "")
        {
            var gateway = new JObject
            {
                ["transport"] = config.GatewayUrl.StartsWith("wss:", StringComparison.OrdinalIgnoreCase) ? "wss/tcp" : "ws/tcp",
                ["connection_state"] = control.IsOpen ? "connected" : "closed",
                ["rtt_millis"] = gatewayRttMillis.HasValue ? new JValue(gatewayRttMillis.Value) : new JValue("unavailable"),
            };
            var snapshot = new JObject { ["gateway"] = gateway };
            if (!string.IsNullOrEmpty(roomId) && rooms.TryGetValue(roomId, out var entry))
            {
                var room = entry.Transport.Snapshot();
                room["rtt_millis"] = roomRttMillis.TryGetValue(roomId, out var rtt) ? new JValue(rtt) : new JValue("unavailable");
                snapshot["room"] = room;
            }
            return snapshot;
        }

        /// <summary>Returns the latest sanitized Room failure summary for the given Room or for the Socket as a whole.</summary>
        public OnlineRoomClosedEvent LastRoomFailure(string roomId = "")
        {
            lock (diagnosticSync)
            {
                OnlineRoomClosedEvent source = string.IsNullOrEmpty(roomId)
                    ? latestRoomFailure
                    : (roomFailures.TryGetValue(roomId, out var found) ? found : null);
                if (source == null) return null;
                return new OnlineRoomClosedEvent
                {
                    RoomId = source.RoomId,
                    Reason = source.Reason,
                    ErrorCode = source.ErrorCode,
                    LastErrorCode = source.LastErrorCode,
                    LastStage = source.LastStage,
                    Attempts = source.Attempts,
                    TraceId = source.TraceId,
                    Message = source.Message,
                    OccurredAtMs = source.OccurredAtMs,
                };
            }
        }

        /// <summary>Exports a strictly allowlisted, redacted diagnostic bundle safe to attach to support reports.</summary>
        public JObject ExportDiagnostics(string roomId = "")
        {
            var snapshot = NetworkSnapshot(roomId);
            var failure = LastRoomFailure(roomId);
            var effectiveRoomId = !string.IsNullOrEmpty(roomId) ? roomId : (failure?.RoomId ?? string.Empty);
            var diagnostics = new JArray();
            string connId;
            string authTrace;
            string recentTrace;
            lock (diagnosticSync)
            {
                foreach (var item in diagnosticsHistory) diagnostics.Add(item.DeepClone());
                connId = serverConnectionId;
                authTrace = authTraceId;
                recentTrace = lastTraceId;
            }
            var bundle = new JObject
            {
                ["schema_version"] = 1,
                ["exported_at_ms"] = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds(),
                ["engine"] = OnlineSdkMetadata.Engine,
                ["sdk_package"] = OnlineSdkMetadata.PackageName,
                ["sdk_version"] = !string.IsNullOrEmpty(config.SdkVersion) ? config.SdkVersion : OnlineSdkMetadata.SdkVersion,
                ["game_id"] = config.GameId,
                ["client_session_id"] = clientSessionId,
                ["gateway"] = snapshot["gateway"],
                ["diagnostics"] = diagnostics,
            };
            if (!string.IsNullOrEmpty(session?.UserId)) bundle["user_id"] = session.UserId;
            if (!string.IsNullOrEmpty(connId)) bundle["server_connection_id"] = connId;
            if (!string.IsNullOrEmpty(authTrace)) bundle["auth_trace_id"] = authTrace;
            if (!string.IsNullOrEmpty(recentTrace)) bundle["last_trace_id"] = recentTrace;
            if (snapshot["room"] != null) bundle["room"] = snapshot["room"];
            if (!string.IsNullOrEmpty(effectiveRoomId))
            {
                var status = GetRoomNetworkStatus(effectiveRoomId);
                bundle["room_network"] = new JObject
                {
                    ["room_id"] = status.RoomId,
                    ["region"] = status.Region != null ? new JValue(status.Region) : JValue.CreateNull(),
                    ["cluster_id"] = status.ClusterId != null ? new JValue(status.ClusterId) : JValue.CreateNull(),
                    ["status"] = status.Status,
                    ["rtt_ms"] = status.RttMs.HasValue ? new JValue(status.RttMs.Value) : JValue.CreateNull(),
                    ["last_rtt_ms"] = status.LastRttMs.HasValue ? new JValue(status.LastRttMs.Value) : JValue.CreateNull(),
                    ["jitter_ms"] = status.JitterMs.HasValue ? new JValue(status.JitterMs.Value) : JValue.CreateNull(),
                    ["probe_timeout_rate"] = status.ProbeTimeoutRate.HasValue ? new JValue(status.ProbeTimeoutRate.Value) : JValue.CreateNull(),
                    ["sample_age_ms"] = status.SampleAgeMs.HasValue ? new JValue(status.SampleAgeMs.Value) : JValue.CreateNull(),
                };
            }
            if (failure != null)
            {
                var failureObj = new JObject
                {
                    ["room_id"] = failure.RoomId,
                    ["reason"] = failure.Reason,
                    ["error_code"] = failure.ErrorCode,
                    ["occurred_at_ms"] = failure.OccurredAtMs,
                };
                if (!string.IsNullOrEmpty(failure.LastErrorCode)) failureObj["last_error_code"] = failure.LastErrorCode;
                if (!string.IsNullOrEmpty(failure.LastStage)) failureObj["last_stage"] = failure.LastStage;
                if (failure.Attempts > 0) failureObj["attempts"] = failure.Attempts;
                if (!string.IsNullOrEmpty(failure.TraceId)) failureObj["trace_id"] = failure.TraceId;
                if (!string.IsNullOrEmpty(failure.Message)) failureObj["message"] = failure.Message;
                bundle["last_room_failure"] = failureObj;
            }
            return bundle;
        }

        /// <summary>Exports the sanitized diagnostic bundle serialized as a compact JSON string.</summary>
        public string ExportDiagnosticsJson(string roomId = "")
            => ExportDiagnostics(roomId).ToString(Newtonsoft.Json.Formatting.None);

        private static string DiagnosticStageForControlType(string type)
        {
            if (type == ControlMessages.Auth) return "control_auth";
            if (type.StartsWith("match_ticket_", StringComparison.Ordinal)) return "match_ticket";
            if (type.StartsWith("match_", StringComparison.Ordinal)) return "match_admission";
            if (type.StartsWith("party_", StringComparison.Ordinal)) return "party";
            if (type == ControlMessages.RoomCredential) return "room_credential";
            if (type == ControlMessages.RoomConnect) return "room_connect";
            if (type == ControlMessages.RoomPrivateCreate) return "room_admission";
            if (type == ControlMessages.RoomLeave) return "room_leave";
            return "control_request";
        }

        private void RecordDiagnostic(
            string stage,
            long? durationMs = null,
            string roomId = "",
            string ticketId = "",
            string errorCode = "",
            string lastErrorCode = "",
            int? wireCode = null,
            string authReason = "",
            string busyKind = "",
            string conflictReason = "",
            long? retryAfterMs = null,
            string errorKind = "",
            int? upstreamStatusCode = null,
            string traceId = "",
            string message = "")
        {
            var entry = new JObject
            {
                ["occurred_at_ms"] = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds(),
                ["elapsed_ms"] = diagnosticClock.ElapsedMilliseconds,
                ["stage"] = stage,
            };
            if (durationMs.HasValue) entry["duration_ms"] = durationMs.Value;
            if (!string.IsNullOrEmpty(roomId)) entry["room_id"] = roomId;
            if (!string.IsNullOrEmpty(ticketId)) entry["ticket_id"] = ticketId;
            if (!string.IsNullOrEmpty(errorCode)) entry["error_code"] = errorCode;
            if (!string.IsNullOrEmpty(lastErrorCode)) entry["last_error_code"] = lastErrorCode;
            if (wireCode.HasValue) entry["wire_code"] = wireCode.Value;
            if (!string.IsNullOrEmpty(authReason)) entry["auth_reason"] = authReason;
            if (!string.IsNullOrEmpty(busyKind)) entry["busy_kind"] = busyKind;
            if (!string.IsNullOrEmpty(conflictReason)) entry["conflict_reason"] = conflictReason;
            if (retryAfterMs.HasValue) entry["retry_after_millis"] = retryAfterMs.Value;
            if (!string.IsNullOrEmpty(errorKind)) entry["error_kind"] = errorKind;
            if (upstreamStatusCode.HasValue) entry["upstream_status_code"] = upstreamStatusCode.Value;
            if (!string.IsNullOrEmpty(traceId)) entry["trace_id"] = traceId;
            var safeMessage = OnlineProtocol.SanitizeDiagnosticText(message);
            if (!string.IsNullOrEmpty(safeMessage)) entry["message"] = safeMessage;
            lock (diagnosticSync)
            {
                entry["sequence"] = ++diagnosticSequence;
                if (!string.IsNullOrEmpty(traceId)) lastTraceId = traceId;
                diagnosticsHistory.Enqueue(entry);
                while (diagnosticsHistory.Count > DiagnosticHistoryLimit) diagnosticsHistory.Dequeue();
            }
        }

        private void RecordDiagnosticError(
            string stage,
            Exception error,
            long? durationMs = null,
            string roomId = "",
            string ticketId = "")
        {
            if (error is OnlineException online)
            {
                RecordDiagnostic(
                    stage,
                    durationMs: durationMs,
                    roomId: roomId,
                    ticketId: ticketId,
                    errorCode: online.Code,
                    wireCode: online.WireCode,
                    authReason: online.AuthReason,
                    busyKind: online.BusyKind,
                    conflictReason: online.ConflictReason,
                    retryAfterMs: online.RetryAfterMs,
                    errorKind: online.ErrorKind,
                    upstreamStatusCode: online.UpstreamStatusCode,
                    traceId: online.TraceId,
                    message: online.Message);
                return;
            }
            RecordDiagnostic(
                stage,
                durationMs: durationMs,
                roomId: roomId,
                ticketId: ticketId,
                message: error?.Message ?? string.Empty);
        }

        private void RecordRoomFailure(OnlineRoomClosedEvent failure)
        {
            if (failure == null || string.IsNullOrEmpty(failure.RoomId)) return;
            lock (diagnosticSync)
            {
                if (roomFailures.Remove(failure.RoomId)) roomFailureOrder.Remove(failure.RoomId);
                roomFailures[failure.RoomId] = failure;
                roomFailureOrder.AddLast(failure.RoomId);
                while (roomFailureOrder.Count > RoomFailureHistoryLimit)
                {
                    roomFailures.Remove(roomFailureOrder.First.Value);
                    roomFailureOrder.RemoveFirst();
                }
                latestRoomFailure = failure;
            }
        }

        internal Task LeaveRoomHandleAsync(OnlineRoom room)
        {
            if (rooms.TryGetValue(room.RoomId, out var current) && current.Room != room)
                throw new OnlineException("ROOM_LEAVE_STALE", "This handle belongs to an earlier Room membership");
            return LeaveRoomAsync(room.RoomId);
        }

        /// <summary>Retains a pending membership until authoritative leave confirmation.</summary>
        public async Task LeaveRoomAsync(string roomId)
        {
            var now = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds();
            foreach (var id in completedLeaves.Where(pair => pair.Value <= now).Select(pair => pair.Key).ToArray()) completedLeaves.Remove(id);
            if (!rooms.TryGetValue(roomId, out var entry))
            {
                if (completedLeaves.ContainsKey(roomId)) return;
                throw new OnlineException("ROOM_LEAVE_UNKNOWN", "No Room leave receipt is available");
            }
            entry.Terminal = true;
            if (entry.LeaveOperation == null) entry.LeaveOperation = Guid.NewGuid().ToString("N");
            Task task = entry.LeaveTask;
            if (task == null)
            {
                var completion = UnityAsync.NewCompletionSource<bool>();
                task = entry.LeaveTask = completion.Task;
                _ = RunRoomLeaveAsync(roomId, entry, completion);
            }
            if (!await UnityAsync.TryWaitAsync(task, TimeSpan.FromSeconds(10)))
                throw new OnlineException("ROOM_LEAVE_PENDING", "Room leave is pending; retry on the same handle");
            await task;
        }

        private async Task RunRoomLeaveAsync(string roomId, RoomEntry entry, TaskCompletionSource<bool> completion)
        {
            Exception failure = null;
            try { await CommitRoomLeaveAsync(roomId, entry); }
            catch (Exception error) { failure = error; }
            // A caller may retry as soon as completion is observed, including inline on WebGL.
            if (entry.LeaveTask == completion.Task) entry.LeaveTask = null;
            if (failure == null) completion.TrySetResult(true);
            else { completion.TrySetException(failure); _ = completion.Task.Exception; }
        }

        private async Task CommitRoomLeaveAsync(string roomId, RoomEntry entry)
        {
            var committed = entry.Transport is LocalRoomTransport;
            var budget = Stopwatch.StartNew();
            var handle = (entry.Issued?["credential"] as JObject)?.Value<string>("leave_handle") ?? string.Empty;
            for (var attempt = 0; !committed && attempt < 3 && budget.ElapsedMilliseconds < 10000; attempt++)
            {
                if (attempt > 0) await UnityAsync.Delay(WithRetryJitter(attempt == 1 ? 500 : 1000, 100));
                if (budget.ElapsedMilliseconds >= 10000) break;
                try
                {
                    if (!string.IsNullOrEmpty(handle))
                    {
                        var result = await RequestObjectAsync(ControlMessages.RoomLeave, new JObject
                        {
                            ["room_id"] = roomId, ["leave_handle"] = handle, ["leave_operation_id"] = entry.LeaveOperation,
                        }, CancellationToken.None, ControlRequestPolicy.TransportBound);
                        committed = result.Value<bool>("committed") && result.Value<string>("room_id") == roomId
                            && result.Value<string>("leave_operation_id") == entry.LeaveOperation;
                    }
                    else
                    {
                        var acknowledged = UnityAsync.NewCompletionSource<bool>();
                        pendingRoomLeaves[roomId] = acknowledged;
                        try
                        {
                            entry.Transport.Send(OnlineProtocol.ControlReliable, OnlineProtocol.TransportLeave, Array.Empty<byte>(), Interlocked.Increment(ref sequence));
                            committed = await UnityAsync.TryWaitAsync(acknowledged.Task, TimeSpan.FromMilliseconds(Math.Min(3000, Math.Max(1, 10000 - budget.ElapsedMilliseconds)))) && await acknowledged.Task;
                        }
                        finally { pendingRoomLeaves.Remove(roomId); }
                    }
                }
                catch (OnlineException error) when (error.Code == "ROOM_LEAVE_UNKNOWN" || error.Code == "ROOM_LEAVE_STALE" || error.Code == "ROOM_LEAVE_PROOF_INVALID" || error.Code == "ROOM_LEAVE_IDEMPOTENCY_CONFLICT") { throw; }
                catch { /* Keep the same operation through bounded retries. */ }
            }
            if (!committed) throw new OnlineException("ROOM_LEAVE_PENDING", "Room leave is pending; retry on the same handle");
            if (!rooms.TryGetValue(roomId, out var current) || current != entry) return;
            if (entry.Room != null) entry.Room.Left = true;
            rooms.TryRemove(roomId, out _);
            credentials.Remove(roomId);
            roomRttMillis.Remove(roomId);
            DropRoomNetwork(roomId);
            completedLeaves[roomId] = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds() + 300000;
            if (completedLeaves.Count > 128) completedLeaves.Remove(completedLeaves.First().Key);
            ReleaseChatGroup(roomId);
            ReleaseHostRoom(roomId);
            entry.Transport.Close("client_leave");
            entry.Transport.Dispose();
            Dispatch(() => RoomClosed?.Invoke(roomId, "client_leave"));
        }

        /// <summary>
        /// Reads, once, the Room invitation that launched this page: the first call returns the invitation, and the host returns null from then on. With the RoomId, call
        /// JoinRoomByIdAsync to request a Seat; Available=false when the host lacks this capability, and host rejection or timeout throws a stable error code.
        /// </summary>
        public async Task<RoomInviteResult> TakeRoomInviteAsync(CancellationToken cancellationToken = default)
        {
            if (!chatGroupBridge.IsRoomInviteAvailable) return new RoomInviteResult { Available = false, Invite = null };
            var response = await chatGroupBridge.TakeRoomInviteAsync(RoomInviteRequestTimeout, cancellationToken);
            if (!response.Ok)
            {
                if (response.ErrorCode == "HOST_UNAVAILABLE" || response.ErrorCode == "ROOM_INVITE_UNAVAILABLE")
                    return new RoomInviteResult { Available = false, Invite = null };
                throw new OnlineException(response.ErrorCode, response.Message);
            }
            return new RoomInviteResult { Available = true, Invite = response.Invite };
        }

        /// <summary>Joins the host chat group using the Room ID as the group ID; returns Available=false when the host does not support it, without affecting Room entry.</summary>
        public async Task<ChatGroupResult> JoinChatGroupAsync(string roomId, int teamId, CancellationToken cancellationToken = default)
        {
            if (!rooms.TryGetValue(roomId, out var entry) || entry.Room == null)
                throw new OnlineException("CHAT_GROUP_ROOM_NOT_CONNECTED", "Join the Room before joining its chat group");
            if (!chatGroupBridge.IsAvailable) return new ChatGroupResult { Available = false };
            if (chatGroups.TryGetValue(roomId, out var previous) && previous != teamId)
            {
                // When switching teams, quit the old group first; the host treats quitting a group you are not in as idempotent, and a failure does not block joining the new one.
                await chatGroupBridge.RequestAsync(HostChatGroupCommands.Quit, roomId, previous, ChatGroupRequestTimeout, cancellationToken);
                chatGroups.Remove(roomId);
            }
            var response = await chatGroupBridge.RequestAsync(HostChatGroupCommands.Join, roomId, teamId, ChatGroupRequestTimeout, cancellationToken);
            if (!response.Ok) throw new OnlineException(response.ErrorCode, response.Message);
            if (rooms.TryGetValue(roomId, out var current) && current == entry)
            {
                chatGroups[roomId] = teamId;
                SyncChatMessageSubscription();
            }
            else
            {
                ReleaseChatGroupMembership(roomId, teamId);
            }
            return new ChatGroupResult { Available = true };
        }

        /// <summary>Actively quits the Room's host chat group; returns idempotently when not in the group or when the host does not support it.</summary>
        public async Task<ChatGroupResult> QuitChatGroupAsync(string roomId, CancellationToken cancellationToken = default)
        {
            var available = chatGroupBridge.IsAvailable;
            if (!chatGroups.TryGetValue(roomId, out var teamId)) return new ChatGroupResult { Available = available };
            if (!available)
            {
                chatGroups.Remove(roomId);
                SyncChatMessageSubscription();
                return new ChatGroupResult { Available = false };
            }
            var response = await chatGroupBridge.RequestAsync(HostChatGroupCommands.Quit, roomId, teamId, ChatGroupRequestTimeout, cancellationToken);
            if (!response.Ok) throw new OnlineException(response.ErrorCode, response.Message);
            chatGroups.Remove(roomId);
            SyncChatMessageSubscription();
            return new ChatGroupResult { Available = true };
        }

        /// <summary>Toggles the host message subscription by current membership; forwards messages only for Rooms still in a group.</summary>
        private void SyncChatMessageSubscription()
        {
            if (chatGroups.Count > 0)
            {
                if (chatMessageSubscription != null) return;
                chatMessageSubscription = chatGroupBridge.SubscribeMessages(HandleChatMessage);
                return;
            }
            var subscription = chatMessageSubscription;
            chatMessageSubscription = null;
            subscription?.Dispose();
        }

        /// <summary>Maps host messages to public events; the group ID is the Room ID, and messages for Rooms not in a group are dropped.</summary>
        private void HandleChatMessage(HostChatMessage message)
        {
            if (message == null || !chatGroups.ContainsKey(message.GroupId)) return;
            var chat = new ChatMessage
            {
                RoomId = message.GroupId,
                TeamId = message.TeamId,
                SenderId = message.SenderId,
                Text = message.Text,
            };
            Dispatch(() => ChatMessageReceived?.Invoke(chat));
        }

        /// <summary>Auto-quits the group when the Room lifecycle ends: sent in the background with a bounded timeout, never throws, and never blocks leaving.</summary>
        private void ReleaseChatGroup(string roomId)
        {
            if (!chatGroups.TryGetValue(roomId, out var teamId)) return;
            chatGroups.Remove(roomId);
            SyncChatMessageSubscription();
            ReleaseChatGroupMembership(roomId, teamId);
        }

        /// <summary>Sends one background group quit to the host; the result affects only the host side and is not returned to the game.</summary>
        private void ReleaseChatGroupMembership(string roomId, int teamId)
        {
            if (!chatGroupBridge.IsAvailable) return;
            _ = chatGroupBridge.RequestAsync(HostChatGroupCommands.Quit, roomId, teamId, ChatGroupRequestTimeout, CancellationToken.None)
                .ContinueWith(_ => { }, TaskContinuationOptions.OnlyOnFaulted);
        }

        /// <summary>Auto-notifies the host of enterRoom after the first room_joined; silently skipped when the host lacks the interface, and the result is not returned to the game.</summary>
        private void NotifyHostRoomEnter(string roomId)
        {
            if (hostRooms.Contains(roomId)) return;
            if (!chatGroupBridge.IsRoomNotificationAvailable) return;
            hostRooms.Add(roomId);
            NotifyHostRoom(HostChatGroupCommands.EnterRoom, roomId);
        }

        /// <summary>Auto-notifies the host of leaveRoom when the Room lifecycle ends: sent once, only for Rooms whose enterRoom was notified.</summary>
        private void ReleaseHostRoom(string roomId)
        {
            if (!hostRooms.Remove(roomId)) return;
            if (!chatGroupBridge.IsRoomNotificationAvailable) return;
            NotifyHostRoom(HostChatGroupCommands.LeaveRoom, roomId);
        }

        /// <summary>Sends one background host Room notification: bounded timeout, never throws, and never blocks leaving.</summary>
        private void NotifyHostRoom(string command, string roomId)
        {
            _ = chatGroupBridge.NotifyRoomAsync(command, roomId, HostRoomRequestTimeout, CancellationToken.None)
                .ContinueWith(_ => { }, TaskContinuationOptions.OnlyOnFaulted);
        }

        /// <summary>Closes all Room and Gateway connections.</summary>
        public async Task CloseAsync()
        {
            networkProbeLifetime?.Cancel();
#if UNITY_5_3_OR_NEWER
            Application.focusChanged -= NetworkFocusChanged;
#endif
            switchLifetime.Cancel();
            ClearFinishedRoomSwitches();
            if (closing) return;
            closing = true;
            leaseLifetime?.Cancel();
            foreach (var pair in rooms.ToArray())
            {
                var entry = pair.Value;
                entry.Terminal = true;
                DropRoomNetwork(pair.Key);
                entry.Transport.Close("socket_close");
                entry.Transport.Dispose();
            }
            rooms.Clear();
            foreach (var roomId in roomNetwork.RoomIds()) DropRoomNetwork(roomId);
            foreach (var roomId in chatGroups.Keys.ToArray()) ReleaseChatGroup(roomId);
            foreach (var roomId in hostRooms.ToArray()) ReleaseHostRoom(roomId);
            currentParty = null;
            credentials.Clear();
            latestMatchTickets.Clear();
            foreach (var signal in matchTicketSignals.Values) signal.TrySetResult(true);
            matchTicketSignals.Clear();
            roomRttMillis.Clear();
            foreach (var pending in pendingRoomPongs.Values) pending.Completion.TrySetException(new OnlineException("ROOM_NOT_CONNECTED", "Socket closed"));
            pendingRoomPongs.Clear();
            roomNetwork.Clear();
            foreach (var pending in pendingRoomLeaves.Values) pending.TrySetResult(false);
            pendingRoomLeaves.Clear();
            await control.CloseAsync("client_close");
            RaiseClosed(1000, "client_close");
        }

        /// <summary>Rebuilds the Gateway within a bounded number of attempts and re-authenticates with the in-memory Session.</summary>
        private Task RecoverGatewayAsync(CancellationToken cancellationToken)
        {
            cancellationToken.ThrowIfCancellationRequested();
            if (control.IsOpen) return Task.CompletedTask;
            if (closing || session == null)
                return Task.FromException(new OnlineException("GATEWAY_CLOSED", "Gateway was closed by the client"));
            lock (gatewayRecoveryGate)
            {
                if (gatewayRecoveryTask != null && !gatewayRecoveryTask.IsCompleted) return gatewayRecoveryTask;
                gatewayRecoveryTask = RecoverGatewayCoreAsync();
                return gatewayRecoveryTask;
            }
        }

        /// <summary>Runs a single shared Gateway recovery task so that multiple Rooms/Tickets do not reconnect at the same time.</summary>
        private async Task RecoverGatewayCoreAsync()
        {
            Exception lastError = new OnlineException("GATEWAY_CONNECT_FAILED", "Gateway recovery failed");
            for (var attempt = 1; attempt <= config.GatewayRecoveryAttempts; attempt++)
            {
                if (closing) throw new OnlineException("GATEWAY_CLOSED", "Gateway was closed by the client");
                var currentAttempt = attempt;
                Dispatch(() => GatewayReconnecting?.Invoke(currentAttempt));
                try
                {
                    await ConnectAndAuthenticateAsync(session, config.GatewayRecoveryConnectTimeout, false, CancellationToken.None);
                    if (closing)
                    {
                        await control.CloseAsync("client_close");
                        throw new OnlineException("GATEWAY_CLOSED", "Gateway was closed by the client");
                    }
                    Dispatch(() => GatewayReconnected?.Invoke());
                    return;
                }
                catch (OnlineException error)
                {
                    lastError = error;
                    if (error.Code == "AUTH_FAILED" || error.Code == "AUTH_REQUIRED" || error.Code == OnlineProtocol.ClientServerVersionUnsupportedCode) throw;
                }
                catch (Exception error)
                {
                    lastError = error;
                }
                if (attempt < config.GatewayRecoveryAttempts)
                    await UnityAsync.Delay(WithRetryJitter(Math.Min(500 * attempt, 2000), 200));
            }
            throw lastError;
        }

        /// <summary>Sends a raw binary message on a channel of the given Room.</summary>
        internal void SendRoomData(string roomId, string channel, int opCode, byte[] data)
        {
            if (switchSources.ContainsKey(roomId)) return;
            if (opCode < 0) throw new ArgumentOutOfRangeException(nameof(opCode));
            if (!rooms.TryGetValue(roomId, out var entry)) throw new OnlineException("ROOM_NOT_CONNECTED", "Room is not connected");
            if (entry.LeaveOperation != null) throw new OnlineException("ROOM_LEAVE_PENDING", "Room leave is pending");
            entry.Transport.Send(channel, opCode.ToString(), data ?? Array.Empty<byte>(), Interlocked.Increment(ref sequence));
        }

        private static JObject EmptyNetworkQuality() => new JObject
        {
            ["probe_version"] = 1,
            ["measured_at_millis"] = 0,
            ["clusters"] = new JArray(),
        };

        private JObject NetworkQualitySnapshot()
        {
            CheckNetworkEnvironment();
            var measured = networkQuality.Value<long?>("measured_at_millis") ?? 0;
            var now = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds();
            var samples = networkQuality["clusters"] as JArray;
            var ids = new HashSet<string>(StringComparer.Ordinal);
            var validSamples = samples != null && samples.Count > 0 && samples.Count <= 32
                && samples.All(value => value is JObject sample
                    && !string.IsNullOrEmpty(sample.Value<string>("cluster_id"))
                    && ids.Add(sample.Value<string>("cluster_id"))
                    && sample.Value<int?>("rtt_millis") is int rtt && rtt >= 1 && rtt <= 5000);
#if UNITY_5_3_OR_NEWER
            if (networkReachability >= 0 && networkReachability != (int)Application.internetReachability)
                return EmptyNetworkQuality();
#endif
            return validSamples && networkQuality.Value<int?>("probe_version") == 1
                && measured > 0 && measured <= now + 60000 && now - measured < 1800000
                ? (JObject)networkQuality.DeepClone()
                : EmptyNetworkQuality();
        }

        private void LoadNetworkQualityCache()
        {
#if UNITY_5_3_OR_NEWER
            try
            {
                var saved = PlayerPrefs.GetString("builda-online-network-quality-v1:" + config.GameId, string.Empty);
                if (!string.IsNullOrEmpty(saved)) networkQuality = JObject.Parse(saved);
                networkReachability = PlayerPrefs.GetInt("builda-online-network-quality-v1:" + config.GameId + ":reachability", -1);
                networkQuality = NetworkQualitySnapshot();
            }
            catch { networkQuality = EmptyNetworkQuality(); }
#endif
        }

        private void StartNetworkProbe()
        {
            networkProbeLifetime?.Cancel();
            networkProbeLifetime?.Dispose();
            networkProbeLifetime = new CancellationTokenSource();
            networkProbeSchedule.Invalidate();
#if UNITY_5_3_OR_NEWER
            Application.focusChanged -= NetworkFocusChanged;
            Application.focusChanged += NetworkFocusChanged;
#endif
            CheckNetworkEnvironment();
            _ = MonitorNetworkEnvironmentAsync(networkProbeLifetime.Token);
            if ((networkQuality["clusters"] as JArray)?.Count > 0)
                _ = ReportCachedNetworkQualityAsync(networkProbeLifetime.Token);
            _ = ProbeLoopAsync(networkProbeLifetime.Token);
        }

        private async Task ReportCachedNetworkQualityAsync(CancellationToken cancellationToken)
        {
            try { await RequestObjectAsync(ControlMessages.NetworkQualityReport, NetworkQualitySnapshot(), cancellationToken); }
            catch { /* Background probes will retry the report. */ }
        }

        private void ClearNetworkQuality()
        {
            networkQuality = EmptyNetworkQuality();
#if UNITY_5_3_OR_NEWER
            try { PlayerPrefs.DeleteKey("builda-online-network-quality-v1:" + config.GameId); }
            catch { /* Local cache is optional. */ }
#endif
        }

        private void CheckNetworkEnvironment()
        {
#if UNITY_5_3_OR_NEWER
            if (networkProbeSchedule.Observe(Application.internetReachability.ToString())) ClearNetworkQuality();
#endif
        }

#if UNITY_5_3_OR_NEWER
        private void NetworkFocusChanged(bool focused)
        {
            if (focused && !closing) { networkProbeSchedule.Invalidate(); ClearNetworkQuality(); }
        }
#endif

        private async Task MonitorNetworkEnvironmentAsync(CancellationToken cancellationToken)
        {
            while (!closing && !cancellationToken.IsCancellationRequested)
            {
                CheckNetworkEnvironment();
                try { await UnityAsync.Delay(1000, cancellationToken); }
                catch (OperationCanceledException) { break; }
            }
        }

        private static long ProbeClockMillis() => (long)(Stopwatch.GetTimestamp() * (1000.0 / Stopwatch.Frequency));

        private async Task ProbeLoopAsync(CancellationToken cancellationToken)
        {
            while (!closing && !cancellationToken.IsCancellationRequested)
            {
                try
                {
                    if (!networkProbeSchedule.Due(ProbeClockMillis()))
                    {
                        await UnityAsync.Delay(250, cancellationToken);
                        continue;
                    }
                    var generation = networkProbeSchedule.Begin(ProbeClockMillis());
                    var directory = await RequestObjectAsync(ControlMessages.NetworkClustersGet, new JObject(), cancellationToken);
                    if (!networkProbeSchedule.IsCurrent(generation)) continue;
                    var revision = directory.Value<string>("directory_revision") ?? string.Empty;
                    if (!string.IsNullOrEmpty(revision) && revision != networkQuality.Value<string>("directory_revision")) ClearNetworkQuality();
                    var targets = (directory["clusters"] as JArray)?.Take(32).OfType<JObject>() ?? Enumerable.Empty<JObject>();
                    var probes = targets.Select(target => ProbeClusterAsync(target, cancellationToken)).ToArray();
                    var results = await Task.WhenAll(probes);
                    var clusters = new JArray(results.Where(result => result != null));
                    if (clusters.Count > 0 && !cancellationToken.IsCancellationRequested && networkProbeSchedule.IsCurrent(generation))
                    {
                        networkQuality = new JObject
                        {
                            ["probe_version"] = 1,
                            ["measured_at_millis"] = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds(),
                            ["clusters"] = clusters,
                        };
                        if (!string.IsNullOrEmpty(revision)) networkQuality["directory_revision"] = revision;
#if UNITY_5_3_OR_NEWER
                        networkReachability = (int)Application.internetReachability;
                        try {
                            PlayerPrefs.SetString("builda-online-network-quality-v1:" + config.GameId, networkQuality.ToString(Newtonsoft.Json.Formatting.None));
                            PlayerPrefs.SetInt("builda-online-network-quality-v1:" + config.GameId + ":reachability", networkReachability);
                        }
                        catch { /* Local cache is optional. */ }
#endif
                        await RequestObjectAsync(ControlMessages.NetworkQualityReport, (JObject)networkQuality.DeepClone(), cancellationToken);
                    }
                }
                catch (OperationCanceledException) { break; }
                catch { /* Match Admission uses cached RTT or the service default. */ }
                try { await UnityAsync.Delay(250, cancellationToken); }
                catch (OperationCanceledException) { break; }
            }
        }

        private static async Task<JObject> ProbeClusterAsync(JObject target, CancellationToken cancellationToken)
        {
            var clusterId = target.Value<string>("cluster_id") ?? string.Empty;
            var probeUrl = target.Value<string>("probe_url") ?? string.Empty;
            if (clusterId.Length < 1 || clusterId.Length > 32
                || clusterId.Any(c => !(char.IsLetterOrDigit(c) && c <= 127) && c != '-' && c != '_')
                || !Uri.TryCreate(probeUrl, UriKind.Absolute, out var uri)
                || (uri.Scheme != "https" && uri.Scheme != "http")) return null;
#if UNITY_5_3_OR_NEWER
            using (var request = UnityWebRequest.Head(probeUrl))
            {
                request.timeout = 3;
                var started = Stopwatch.StartNew();
                var operation = request.SendWebRequest();
                while (!operation.isDone)
                {
                    cancellationToken.ThrowIfCancellationRequested();
                    await Task.Yield();
                }
                if (request.responseCode < 200 || request.responseCode >= 300 || !string.IsNullOrEmpty(request.error)) return null;
                return new JObject
                {
                    ["cluster_id"] = clusterId,
                    ["rtt_millis"] = Math.Max(1, Math.Min(5000, (int)started.ElapsedMilliseconds)),
                };
            }
#else
            await Task.CompletedTask;
            return null;
#endif
        }

        /// <summary>Builds Admission without letting the client override player count or bot policy.</summary>
        private JObject JoinPayload(string matchKey, MatchJoinOptions options)
        {
            var payload = new JObject
            {
                ["match_key"] = matchKey,
                ["preferences"] = options.Preferences,
                ["idempotency_key"] = EnsureKey(options.IdempotencyKey),
                ["network_quality"] = NetworkQualitySnapshot(),
            };
            if (!string.IsNullOrEmpty(options.PartyId) && options.PartyRevision.HasValue)
            {
                payload["party_id"] = options.PartyId;
                payload["party_revision"] = options.PartyRevision.Value;
            }
            if (options.FactionId != null) payload["faction_id"] = options.FactionId;
            if (options.MemberFactions != null) payload["member_factions"] = JObject.FromObject(options.MemberFactions);
            return payload;
        }

        /// <summary>Sends a versioned Ticket mutation.</summary>
        private async Task<JObject> TicketMutationAsync(string type, string ticketId, long ticketVersion, string key, CancellationToken cancellationToken)
        {
            var ticket = await RequestObjectAsync(type, new JObject
            {
                ["ticket_id"] = ticketId,
                ["ticket_version"] = ticketVersion,
                ["idempotency_key"] = EnsureKey(key),
            }, cancellationToken, ControlRequestPolicy.ReplayOnce);
            RememberMatchTicket(ticket);
            return ticket;
        }

        /// <summary>Sends a control request and requires an object response.</summary>
        private async Task<JObject> RequestObjectAsync(
            string type,
            JObject payload,
            CancellationToken cancellationToken,
            ControlRequestPolicy policy = ControlRequestPolicy.AmbiguousMutation)
        {
            if ((type == "match_join_room" || type == "match_join_pool" || type == "match_join_rank_pool" || type == "match_join_room_v2" || type == "match_join_pool_v2" || type == "match_join_rank_pool_v2" || type == "match_join_pool_v3" || type == "match_join_rank_pool_v3" || type == "room_private_create" || type == "room_credential")
                && rooms.Values.Any(entry => entry.LeaveOperation != null))
                throw new OnlineException("ROOM_LEAVE_PENDING", "Confirm the pending Room leave before entering another Room");
            var authentication = authenticating;
            if (authentication != null) return await RequestAfterAuthenticationAsync(authentication, type, payload, cancellationToken, policy);
            if (!control.IsOpen && session != null && !closing) await RecoverGatewayAsync(cancellationToken);
            JObject result;
            try
            {
                try
                {
                    result = await RequestAsync(type, payload, cancellationToken) as JObject ?? new JObject();
                }
                catch (OnlineException error) when (IsGatewayTransportException(error))
                {
                    result = await RecoverControlRequestAsync(error, type, payload, cancellationToken, policy);
                }
            }
            catch (Exception error) when (!(error is OperationCanceledException && cancellationToken.IsCancellationRequested))
            {
                if (type != ControlMessages.Auth)
                {
                    RecordDiagnosticError(
                        DiagnosticStageForControlType(type),
                        error,
                        roomId: payload?.Value<string>("room_id") ?? string.Empty,
                        ticketId: payload?.Value<string>("ticket_id") ?? string.Empty);
                }
                throw;
            }
            ForgetAmbiguousAdmission(type, payload);
            return result;
        }

        /// <summary>
        /// Pipelines a request behind the in-flight auth frame. Any failure first waits for the authentication outcome: a failed
        /// authentication is reported as is and never triggers replay or Gateway recovery with another identity.
        /// </summary>
        private async Task<JObject> RequestAfterAuthenticationAsync(
            PendingAuthentication authentication,
            string type,
            JObject payload,
            CancellationToken cancellationToken,
            ControlRequestPolicy policy)
        {
            await authentication.AuthSent.Task;
            var roomId = payload?.Value<string>("room_id") ?? string.Empty;
            var ticketId = payload?.Value<string>("ticket_id") ?? string.Empty;
            JObject result;
            try
            {
                // The response budget starts once auth settles, so a slow auth never eats into this request's deadline.
                result = await control.RequestAsync(type, payload, cancellationToken, authentication.Outcome.Task) as JObject ?? new JObject();
            }
            catch (Exception error) when (!(error is OperationCanceledException && cancellationToken.IsCancellationRequested))
            {
                var failure = await authentication.Outcome.Task;
                if (failure == null)
                {
                    if (!(error is OnlineException online && IsGatewayTransportException(online)))
                    {
                        RecordDiagnosticError(DiagnosticStageForControlType(type), error, roomId: roomId, ticketId: ticketId);
                        throw;
                    }
                    try
                    {
                        result = await RecoverControlRequestAsync(online, type, payload, cancellationToken, policy);
                    }
                    catch (Exception finalError) when (!(finalError is OperationCanceledException && cancellationToken.IsCancellationRequested))
                    {
                        RecordDiagnosticError(DiagnosticStageForControlType(type), finalError, roomId: roomId, ticketId: ticketId);
                        throw;
                    }
                    ForgetAmbiguousAdmission(type, payload);
                    return result;
                }
                if (failure.Definite)
                {
                    RecordDiagnosticError(DiagnosticStageForControlType(type), failure.Error, roomId: roomId, ticketId: ticketId);
                    ExceptionDispatchInfo.Capture(failure.Error).Throw();
                }
                // The Gateway may have bound the role and run this request. Keep an SDK-generated Admission key so an identical
                // retry reuses it and cannot create a second Ticket; never replay with another identity.
                if (AdmissionRequestTypes.Contains(type)) RememberAmbiguousAdmission(type, payload);
                var unknownError = new OnlineException("CONTROL_OUTCOME_UNKNOWN", $"Control request outcome is unknown: {type}", (error as OnlineException)?.RequestId ?? string.Empty);
                RecordDiagnosticError(DiagnosticStageForControlType(type), unknownError, roomId: roomId, ticketId: ticketId);
                throw unknownError;
            }
            ForgetAmbiguousAdmission(type, payload);
            return result;
        }

        /// <summary>Fingerprints an Admission without its idempotency key, so an identical retry can reuse the original key.</summary>
        private static string AdmissionFingerprint(string type, JObject payload)
        {
            var copy = (JObject)payload.DeepClone();
            copy.Remove("idempotency_key");
            return type + ":" + copy.ToString(Newtonsoft.Json.Formatting.None);
        }

        /// <summary>Reuses the key of an earlier identical Admission whose outcome is unknown when the caller did not supply one.</summary>
        private JObject StableAdmissionKey(string type, JObject payload, string callerKey)
        {
            if (!string.IsNullOrEmpty(callerKey)) return payload;
            var now = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds();
            var fingerprint = AdmissionFingerprint(type, payload);
            lock (ambiguousAdmissionSync)
            {
                foreach (var expired in ambiguousAdmissionKeys.Where(entry => entry.Value.Value <= now).Select(entry => entry.Key).ToList())
                {
                    ambiguousAdmissionKeys.Remove(expired);
                    ambiguousAdmissionOrder.Remove(expired);
                }
                if (ambiguousAdmissionKeys.TryGetValue(fingerprint, out var remembered)) payload["idempotency_key"] = remembered.Key;
            }
            return payload;
        }

        private void RememberAmbiguousAdmission(string type, JObject payload)
        {
            var fingerprint = AdmissionFingerprint(type, payload);
            lock (ambiguousAdmissionSync)
            {
                if (ambiguousAdmissionKeys.Remove(fingerprint)) ambiguousAdmissionOrder.Remove(fingerprint);
                ambiguousAdmissionKeys[fingerprint] = new KeyValuePair<string, long>(
                    payload.Value<string>("idempotency_key") ?? string.Empty,
                    DateTimeOffset.UtcNow.ToUnixTimeMilliseconds() + AmbiguousAdmissionKeyTtlMilliseconds);
                ambiguousAdmissionOrder.AddLast(fingerprint);
                while (ambiguousAdmissionOrder.Count > AmbiguousAdmissionKeyLimit)
                {
                    ambiguousAdmissionKeys.Remove(ambiguousAdmissionOrder.First.Value);
                    ambiguousAdmissionOrder.RemoveFirst();
                }
            }
        }

        private void ForgetAmbiguousAdmission(string type, JObject payload)
        {
            if (!AdmissionRequestTypes.Contains(type)) return;
            var fingerprint = AdmissionFingerprint(type, payload);
            lock (ambiguousAdmissionSync)
            {
                if (ambiguousAdmissionKeys.Remove(fingerprint)) ambiguousAdmissionOrder.Remove(fingerprint);
            }
        }

        /// <summary>Applies the request policy to a failed control request on an authenticated Gateway.</summary>
        private async Task<JObject> RecoverControlRequestAsync(
            OnlineException error,
            string type,
            JObject payload,
            CancellationToken cancellationToken,
            ControlRequestPolicy policy)
        {
            if (error.Code == "REQUEST_TIMEOUT") control.Abort("request_timeout");
            if (policy == ControlRequestPolicy.ReplayOnce)
            {
                await RecoverGatewayAsync(cancellationToken);
                try
                {
                    var replay = await RequestAsync(type, payload, cancellationToken);
                    return replay as JObject ?? new JObject();
                }
                catch (OnlineException replayError) when (replayError.Code == "REQUEST_TIMEOUT")
                {
                    control.Abort("request_timeout");
                    throw;
                }
            }
            if (error.Code == "REQUEST_TIMEOUT")
                throw new OnlineException("CONTROL_OUTCOME_UNKNOWN", $"Control request outcome is unknown: {type}", error.RequestId);
            ExceptionDispatchInfo.Capture(error).Throw();
            throw error;
        }

        /// <summary>Sends an arbitrary JSON control request.</summary>
        private Task<JToken> RequestAsync(string type, JObject payload, CancellationToken cancellationToken)
            => control.RequestAsync(type, payload, cancellationToken);

        /// <summary>Starts the single shared lease-renewal loop for ephemeral state.</summary>
        private void StartLeaseHeartbeat()
        {
            if (leaseHeartbeatTask != null && !leaseHeartbeatTask.IsCompleted) return;
            leaseLifetime?.Dispose();
            leaseLifetime = new CancellationTokenSource();
            leaseHeartbeatTask = RunLeaseHeartbeatAsync(leaseLifetime.Token);
            roomHeartbeatTask = RunRoomHeartbeatAsync(leaseLifetime.Token);
        }

        /// <summary>Periodically renews the current Party and online Room leases; brief failures are absorbed by server-side grace.</summary>
        private async Task RunLeaseHeartbeatAsync(CancellationToken cancellationToken)
        {
            while (!cancellationToken.IsCancellationRequested)
            {
                try { await UnityAsync.Delay(3000, cancellationToken); }
                catch (OperationCanceledException) { return; }
                var party = currentParty;
                var member = (party?["members"] as JArray)?.OfType<JObject>()
                    .FirstOrDefault(value => value.Value<string>("role_id") == session?.UserId);
                if (party != null && member != null)
                {
                    try
                    {
                        await HeartbeatPartyAsync(
                            party.Value<string>("party_id") ?? string.Empty,
                            member.Value<long>("membership_epoch"),
                            party.Value<long>("state_version"),
                            cancellationToken);
                    }
                    catch (OperationCanceledException) { return; }
                    catch { /* brief disconnects are absorbed by member grace */ }
                }
                foreach (var pair in rooms.ToArray())
                {
                    var roomId = pair.Key;
                    var entry = pair.Value;
                    if (entry.Terminal) continue;
                    var joiningTicket = entry.Issued?["sdk_match_ticket"] as JObject;
                    if (entry.Room == null && joiningTicket != null)
                    {
                        try
                        {
                            await HeartbeatMatchTicketAsync(joiningTicket.Value<string>("ticket_id"),
                                joiningTicket.Value<long>("ticket_version"), $"connect-lease-{roomId}-{DateTimeOffset.UtcNow.ToUnixTimeMilliseconds()}", cancellationToken);
                        }
                        catch (OperationCanceledException) { return; }
                        catch { /* the connection wait is still bound by the bounded budget and the authoritative terminal state. */ }
                    }

                }
            }
        }

        /// <summary>Establishes the local or online Room transport and waits for room_joined.</summary>
        private async Task<OnlineRoom> ConnectRoomInternalAsync(
            string roomId,
            JObject issued,
            bool reconnecting,
            CancellationToken cancellationToken,
            bool useWebSocketFallback = false,
            IRoomWebSocketPreconnect preconnect = null, string resumeToken = null)
        {
            rooms.TryGetValue(roomId, out var previous);
            if (previous?.LeaveOperation != null) throw new OnlineException("ROOM_LEAVE_PENDING", "Room leave is pending");
            completedLeaves.Remove(roomId);
            if (previous != null && !reconnecting) throw new OnlineException("ROOM_ALREADY_CONNECTED", "Room is already connected");
            var credential = issued["credential"] as JObject ?? new JObject();
            if (credential.Value<string>("room_id") != roomId) throw new OnlineException("ROOM_CREDENTIAL_INVALID", "Room credential does not match the target Room");
            var transportName = issued.Value<string>("transport") ?? credential.Value<string>("transport") ?? string.Empty;
            var configuredTransport = issued.Value<string>("room_transport") ?? "webrtc";
            var hasWebSocketTransport = TryGetWebSocketTransport(issued, out var websocketTransport);
            if ((useWebSocketFallback || configuredTransport == "websocket") && !hasWebSocketTransport)
                throw new OnlineException("ROOM_WEBSOCKET_CREDENTIAL_INVALID", "Room WebSocket fallback credential is unavailable");
            if (!string.IsNullOrEmpty(resumeToken) && hasWebSocketTransport) {
                websocketTransport = (JObject)websocketTransport.DeepClone();
                websocketTransport["token"] = resumeToken;
                websocketTransport["resume"] = true;
            }
            IRoomTransport transport = transportName == "local"
                ? new LocalRoomTransport(control, roomId)
                : (useWebSocketFallback || configuredTransport == "websocket")
                    ? RoomTransportFactory.CreateWebSocketTransport(websocketTransport)
                    : RoomTransportFactory.CreateOnlineTransport(
                        issued["ice_servers"] as JArray ?? new JArray(),
                        issued.Value<string>("ice_transport_policy") == "relay");
            if (transport is IWebSocketRoomTransport websocketRoom)
            {
                websocketRoom.Degraded = configuredTransport != "websocket";
                if (preconnect != null) websocketRoom.AdoptPreconnect(preconnect);
            }
            var entry = new RoomEntry
            {
                Transport = transport,
                Issued = issued,
                Room = previous?.Room,
                Reconnecting = reconnecting,
                TransferTargetGeneration = previous?.TransferTargetGeneration ?? 0,
                TransferStartedAtMilliseconds = previous?.TransferStartedAtMilliseconds ?? 0,
            };
            rooms[roomId] = entry;
            var joined = UnityAsync.NewCompletionSource<OnlineRoom>();
            transport.MessageReceived += (channel, envelope) => HandleRoomEnvelope(roomId, transport, channel, envelope, joined);
            transport.Disconnected += reason =>
            {
                if (!joined.Task.IsCompleted)
                    joined.TrySetException(RoomTransportDisconnectError(reason));
                HandleRoomDisconnected(roomId, transport, reason);
            };
            try
            {
                await transport.ConnectAsync(async (offerSdp, candidates) =>
                {
                    var answer = await RequestObjectAsync(ControlMessages.RoomConnect, new JObject { ["room_id"] = roomId, ["offer_sdp"] = offerSdp, ["candidates"] = candidates }, cancellationToken);
                    return answer.Value<string>("answer_sdp") ?? throw new OnlineException("ROOM_SIGNALING_FAILED", "Room signaling did not return SDP answer");
                }, cancellationToken);
                if (transport is LocalRoomTransport local)
                {
                    var payload = await RequestObjectAsync(ControlMessages.LocalRoomJoin, new JObject { ["room_id"] = roomId }, cancellationToken);
                    local.Receive(OnlineProtocol.ControlReliable, Convert.ToBase64String(RoomFrameCodec.Encode("room_joined", 0, RoomFrameCodec.EncodeJson(payload))));
                }
                if (!await UnityAsync.TryWaitAsync(
                    joined.Task, TimeSpan.FromSeconds(15), cancellationToken, entry.ActivationPending.Task))
                    throw new OnlineException("ROOM_JOIN_TIMEOUT", "Timed out waiting for Room join confirmation");
                var room = await UnityAsync.WaitAsync(
                    joined.Task,
                    TimeSpan.FromSeconds(90),
                    () => new OnlineException("ROOM_JOIN_TIMEOUT", "Timed out waiting for Room join confirmation"),
                    cancellationToken);
                entry.Reconnecting = false;
                CancelRoomPongs(roomId);
                roomNetwork.Start(roomId, transport, transport is LocalRoomTransport, entry.Region, entry.ClusterId);
                PublishRoomNetwork(roomId);
                TickRoomNetwork();
                if (previous != null && previous.Transport != transport)
                {
                    previous.Transport.Close("transport_replaced");
                    previous.Transport.Dispose();
                }
                return room;
            }
            catch
            {
                var restoreMembership = reconnecting && previous?.Room != null && !previous.Terminal
                    && !entry.Terminal && entry.LeaveOperation == null && !closing;
                entry.Terminal = true;
                if (rooms.TryGetValue(roomId, out var current))
                {
                    if (current == entry)
                    {
                        // 重连失败保留原入房句柄；不得覆盖新连接或丢失主动离房的重试状态。
                        if (restoreMembership) rooms.TryUpdate(roomId, previous, entry);
                        else if (entry.LeaveOperation == null)
                            ((ICollection<KeyValuePair<string, RoomEntry>>)rooms).Remove(new KeyValuePair<string, RoomEntry>(roomId, entry));
                    }
                    else credentials[roomId] = current.Issued;
                }
                transport.Close("room_connect_failed");
                transport.Dispose();
                throw;
            }
        }

        /// <summary>Only local WebRTC connection-setup failures are eligible for fallback; control-plane, auth, and business errors must be returned as is.</summary>
        internal static bool IsWebRtcFallbackEligible(Exception error)
        {
            if (!(error is OnlineException online)) return false;
            return online.Code == "WEBRTC_OFFER_FAILED"
                || online.Code == "WEBRTC_CONNECTION_FAILED"
                || online.Code == "WEBRTC_CHANNEL_TIMEOUT"
                || online.Code == "WEBRTC_FAILED"
                || online.Code == "UNITY_WEBRTC_UNAVAILABLE";
        }

        /// <summary>Converts a WSS auth close into a connection error so the caller does not wait for a room_joined timeout.</summary>
        internal static OnlineException RoomTransportDisconnectError(string reason)
        {
            var code = reason == "ROOM_WEBSOCKET_AUTH_INVALID"
                || reason == "ROOM_WEBSOCKET_AUTH_REJECTED"
                || reason == "ROOM_WEBSOCKET_ROOM_NOT_JOINABLE"
                ? reason
                : "ROOM_TRANSPORT_DISCONNECTED";
            return new OnlineException(code, $"Room transport disconnected before join confirmation: {reason}");
        }

        /// <summary>Validates the WSS material issued by the Gateway; game code never gets this object.</summary>
        internal static bool TryGetWebSocketTransport(JObject issued, out JObject websocketTransport)
        {
            websocketTransport = issued?["websocket_transport"] as JObject
                ?? issued?["degraded_transport"] as JObject;
            var transportEpoch = websocketTransport?.Value<long?>("transport_epoch");
            if (websocketTransport == null
                || (websocketTransport.Value<string>("transport") != "websocket"
                    && websocketTransport.Value<string>("transport") != "websocket_degraded")
                || string.IsNullOrWhiteSpace(websocketTransport.Value<string>("room_id"))
                || string.IsNullOrWhiteSpace(websocketTransport.Value<string>("token"))
                || !transportEpoch.HasValue
                || transportEpoch.Value < 0)
            {
                websocketTransport = null;
                return false;
            }
            var endpoint = websocketTransport.Value<string>("endpoint") ?? string.Empty;
            if (!Uri.TryCreate(endpoint, UriKind.Absolute, out var uri)
                || (uri.Scheme != "wss" && uri.Scheme != "ws"))
            {
                websocketTransport = null;
                return false;
            }
            return true;
        }

        /// <summary>Dispatches Room lifecycle, Presence, and user messages.</summary>
        internal void HandleRoomEnvelope(string roomId, IRoomTransport sourceTransport, string channel, RoomFrame frame, TaskCompletionSource<OnlineRoom> joined)
        {
            if (!rooms.TryGetValue(roomId, out var currentEntry) || currentEntry.Transport != sourceTransport) return;
            var type = frame.Type;
            // Pool/RankPool activation is still part of the initial Room-entry wait and must not be surfaced as a gameplay opCode.
            if (type == OnlineProtocol.MatchConnectionPending)
            {
                if (channel == OnlineProtocol.ControlReliable && currentEntry.Room == null)
                    currentEntry.ActivationPending.TrySetResult(true);
                return;
            }
            JObject payload = null;
            if (type.StartsWith("__cysj_", StringComparison.Ordinal) || type == "room_joined" || type == "room_closed" || type == "room_presence" || type == "match_presence" || type == "room_migrate" || type == "room_traffic_limited")
                payload = RoomFrameCodec.DecodeJson(frame.Payload);
            if (type == "__cysj_room_switch" && channel == OnlineProtocol.ControlReliable)
            {
                OfferRoomSwitch(payload, roomId);
                return;
            }
            if (type == "room_traffic_limited")
            {
                var errorCode = payload?.Value<string>("error_code") ?? OnlineProtocol.RoomBandwidthLimitExceededErrorCode;
                var scope = payload?.Value<string>("scope") ?? "room";
                var direction = payload?.Value<string>("direction") ?? "unknown";
                var limit = payload?.Value<long?>("limit_bytes_per_second") ?? 0;
                var baseMessage = payload?.Value<string>("message") ?? "Room bandwidth limit exceeded";
                var limitMessage = $"{baseMessage} ({scope}/{direction}, limit={limit} B/s)";
                Dispatch(() => ErrorReceived?.Invoke(new OnlineException(errorCode, limitMessage)));
                return;
            }
            if (type == "room_joined")
            {
                // Notify the host only on first entry; reconnect and migration keep the same Room and do not repeat enterRoom.
                var resumeToken = payload.Value<string>("resume_token");
                currentEntry.Region = payload["region"]?.Type == JTokenType.String ? payload.Value<string>("region") : null;
                currentEntry.ClusterId = payload["cluster_id"]?.Type == JTokenType.String ? payload.Value<string>("cluster_id") : null;
                if (!string.IsNullOrEmpty(resumeToken) && resumeToken.Length <= 256) currentEntry.ResumeToken = resumeToken;
                if (payload["presence_epoch"] != null && currentEntry.Issued["credential"] is JObject currentCredential)
                    currentCredential["presence_epoch"] = payload["presence_epoch"].DeepClone();
                var firstJoin = currentEntry.Room == null;
                var room = currentEntry.Room ?? new OnlineRoom(roomId, this);
                room.Generation = payload.Value<int?>("generation") ?? currentEntry.Issued["credential"]?.Value<int>("room_generation") ?? 0;
                room.SessionId = payload.Value<string>("session_id") ?? string.Empty;
                room.Presences = (payload["presences"] as JArray)?.OfType<JObject>().ToArray() ?? Array.Empty<JObject>();
                currentEntry.Room = room;
                if (firstJoin) NotifyHostRoomEnter(roomId);
                currentEntry.Transport.Send(OnlineProtocol.ControlReliable, "__cysj_room_switch_capability", Array.Empty<byte>(), Interlocked.Increment(ref sequence));
                joined.TrySetResult(room);
                return;
            }
            if (type == "room_closed")
            {
                if (currentEntry.LeaveOperation != null) return;
                currentEntry.Terminal = true;
                rooms.TryRemove(roomId, out _);
                credentials.Remove(roomId);
                roomRttMillis.Remove(roomId);
                DropRoomNetwork(roomId);
                ReleaseChatGroup(roomId);
                ReleaseHostRoom(roomId);
                var reason = payload.Value<string>("reason") ?? "room_closed";
                var errorCode = payload.Value<string>("error_code") ?? "ROOM_TERMINATED";
                var closeMessage = payload.Value<string>("message") ?? "Room is closed";
                var closeEvent = new OnlineRoomClosedEvent
                {
                    RoomId = roomId,
                    Reason = reason,
                    ErrorCode = errorCode,
                    Message = OnlineProtocol.SanitizeDiagnosticText(closeMessage),
                    OccurredAtMs = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds(),
                };
                if (errorCode != "ROOM_CLOSED")
                {
                    RecordRoomFailure(closeEvent);
                    RecordDiagnostic("room_closed", roomId: roomId, errorCode: errorCode, message: closeMessage);
                }
                Dispatch(() =>
                {
                    RoomClosed?.Invoke(roomId, reason);
                    RoomClosedDetail?.Invoke(closeEvent);
                    if (errorCode != "ROOM_CLOSED") ErrorReceived?.Invoke(new OnlineException(errorCode, closeMessage));
                });
                return;
            }
            if (type == "room_presence")
            {
                Dispatch(() => RoomPresenceChanged?.Invoke(roomId, payload));
                return;
            }
            if (type == OnlineProtocol.TransportPong && channel == OnlineProtocol.ControlReliable)
            {
                var nonce = payload.Value<string>("nonce") ?? string.Empty;
                roomNetwork.Pong(roomId, sourceTransport, nonce);
                PublishRoomNetwork(roomId);
                if (pendingRoomPongs.TryGetValue(roomId, out var pending) && pending.Nonce == nonce && pending.Transport == sourceTransport)
                {
                    pending.Watch.Stop();
                    pending.Completion.TrySetResult(pending.Watch.ElapsedMilliseconds);
                }
                return;
            }
            if (type == OnlineProtocol.TransportLeft && channel == OnlineProtocol.ControlReliable)
            {
                if (pendingRoomLeaves.TryGetValue(roomId, out var pending))
                {
                    pendingRoomLeaves.Remove(roomId);
                    pending.TrySetResult(true);
                }
                return;
            }
            if (type == "match_presence")
            {
                Dispatch(() => MatchPresenceChanged?.Invoke(roomId, payload));
                return;
            }
            if (type == "room_migrate")
            {
                BeginRoomMigration(roomId, payload);
                return;
            }
            if (type == "__cysj_invalid_envelope")
            {
                Dispatch(() => ErrorReceived?.Invoke(new OnlineException("INVALID_ROOM_ENVELOPE", "Failed to parse Room message")));
                return;
            }
            if (type == "state" && channel == OnlineProtocol.ControlReliable) currentEntry.InitialStateReceived = true;
            var isState = type == "state" || type == "state_patch";
            if (!isState && !int.TryParse(type, out _)) return;
            var opCode = type == "state" ? -1 : type == "state_patch" ? -2 : int.Parse(type);
            var message = new RoomMessage { RoomId = roomId, Channel = channel, OpCode = opCode, Data = frame.Payload, Reliable = channel != OnlineProtocol.StateUnreliable };
            Dispatch(() => RoomMessageReceived?.Invoke(message));
        }

        /// <summary>Applies the migration generation fence and immediately reuses the automatic reconnect path to establish the target Peer.</summary>
        private void BeginRoomMigration(string roomId, JObject payload)
        {
            if (!TryApplyRoomMigrationFence(roomId, payload, out var sourceTransport)) return;
            HandleRoomDisconnected(roomId, sourceTransport, "room_migrate");
            sourceTransport.Close("room_migrate");
        }

        /// <summary>Atomically advances the migration fence and records the pause start, shared by the runtime and behavior tests.</summary>
        internal bool TryApplyRoomMigrationFence(string roomId, JObject payload, out IRoomTransport sourceTransport)
        {
            sourceTransport = null;
            if (!rooms.TryGetValue(roomId, out var entry) || entry.Terminal) return false;
            var credential = entry.Issued["credential"] as JObject ?? new JObject();
            var targetGeneration = payload.Value<long>("generation");
            var targetPresenceEpoch = payload.Value<long>("presence_epoch");
            var currentGeneration = credential.Value<long>("room_generation");
            if (targetGeneration <= currentGeneration || targetPresenceEpoch < 0) return false;
            credential["room_generation"] = targetGeneration;
            credential["presence_epoch"] = targetPresenceEpoch;
            entry.TransferTargetGeneration = targetGeneration;
            entry.TransferStartedAtMilliseconds = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds();
            Dispatch(() => RoomTransferStarted?.Invoke(new RoomTransferStartedEvent
            {
                RoomId = roomId,
                TargetGeneration = targetGeneration,
            }));
            sourceTransport = entry.Transport;
            entry.Reconnecting = false;
            return true;
        }

        /// <summary>When a migration notice is lost, restores the latest generation and Seat epoch from RoomDirectory.</summary>
        private async Task RefreshRoomReconnectCursorAsync(string roomId, RoomEntry entry)
        {
            var snapshot = await GetRoomAsync(roomId, CancellationToken.None);
            var directory = snapshot["room"] as JObject ?? snapshot;
            var credential = entry.Issued["credential"] as JObject ?? new JObject();
            var seatId = credential.Value<string>("seat_id") ?? string.Empty;
            var seats = directory["seats"] as JObject ?? new JObject();
            var seat = seats[seatId] as JObject ?? new JObject();
            var generation = directory.Value<long>("room_generation");
            var presenceEpoch = seat.Value<long?>("presence_epoch");
            if (generation > 0) credential["room_generation"] = generation;
            if (presenceEpoch.HasValue && presenceEpoch.Value >= 0) credential["presence_epoch"] = presenceEpoch.Value;
        }

        /// <summary>Starts the single automatic reconnect task within offline_grace.</summary>
        private void HandleRoomDisconnected(string roomId, IRoomTransport transport, string reason)
        {
            if (!rooms.TryGetValue(roomId, out var entry) || entry.Transport != transport || entry.Terminal || entry.Reconnecting) return;
            if (switchTargets.ContainsKey(roomId) || switchSources.ContainsKey(roomId)) { entry.SwitchDisconnected = true; return; }
            if (entry.Room == null) return;
            entry.Reconnecting = true;
            CancelRoomPongs(roomId);
            roomRttMillis.Remove(roomId);
            roomNetwork.Suspend(roomId);
            PublishRoomNetwork(roomId);
            _ = ReconnectRoomAsync(roomId, entry, reason);
        }

        /// <summary>Retries issuing credentials with a higher Presence epoch and rebuilds the Peer.</summary>
        private async Task ReconnectRoomAsync(string roomId, RoomEntry previous, string reason)
        {
            // The Room WebSocket open overlaps the switch check and the first credential request; it is released on every other path.
            var preconnect = StartRoomWebSocketPreconnect(roomId, previous, false);
            try
            {
                await ReconnectRoomAttemptsAsync(roomId, previous, reason, preconnect);
            }
            finally
            {
                preconnect?.Dispose();
            }
        }

        /// <summary>
        /// Overlaps the Room WebSocket TCP/TLS/upgrade with the reconnect credential request. Only used when the next attempt uses
        /// the Room WebSocket, the Room is not migrating and the endpoint issued last time is known; the socket is adopted only if
        /// the new credential names the same endpoint.
        /// </summary>
        private IRoomWebSocketPreconnect StartRoomWebSocketPreconnect(string roomId, RoomEntry previous, bool useWebSocketFallback)
        {
            var factory = RoomTransportFactory.CreateWebSocketPreconnect;
            if (factory == null || previous.TransferTargetGeneration > 0 || !control.IsOpen) return null;
            // The server closes a socket that has not authenticated within its window, measured from the upgrade; the first frame
            // lands about one RTT after local idle ends, so the idle budget shrinks with RTT and pre-open is skipped on slow links.
            var measuredRtt = gatewayRttMillis ?? Interlocked.Read(ref authRttMillis);
            var maxIdle = RoomWebSocketPreopenMaxIdleMilliseconds;
            if (measuredRtt >= 0)
            {
                if (measuredRtt > RoomWebSocketPreopenMaxRttMilliseconds) return null;
                maxIdle = Math.Min(maxIdle, RoomWebSocketServerAuthWindowMilliseconds - 2 * measuredRtt - 500);
                if (maxIdle <= 0) return null;
            }
            var issued = credentials.TryGetValue(roomId, out var latest) ? latest : previous.Issued;
            if (issued == null) return null;
            var credential = issued["credential"] as JObject;
            if ((issued.Value<string>("transport") ?? credential?.Value<string>("transport")) == "local") return null;
            var configured = issued.Value<string>("room_transport") ?? "webrtc";
            if (configured != "websocket" && !useWebSocketFallback) return null;
            if (!TryGetWebSocketTransport(issued, out var material)) return null;
            try { return factory(material.Value<string>("endpoint") ?? string.Empty, (int)maxIdle); }
            catch { return null; }
        }

        /// <summary>Bounded reconnect attempts; only the first attempt may adopt the socket opened before the switch check.</summary>
        private async Task ReconnectRoomAttemptsAsync(string roomId, RoomEntry previous, string _reason, IRoomWebSocketPreconnect earlyPreconnect)
        {
            previous.SwitchDisconnected = true;
            var canResumeLocally = !string.IsNullOrEmpty(previous.ResumeToken) && previous.TransferTargetGeneration == 0
                && previous.Issued.Value<string>("room_transport") == "websocket";
            if (!canResumeLocally) await RestoreRoomSwitchAsync();
            if (previous.Terminal || closing) return;
            if (switchSources.ContainsKey(roomId)) { previous.Reconnecting = false; return; }
            var credential = previous.Issued["credential"] as JObject ?? new JObject();
            var generation = credential.Value<long>("room_generation");
            var expectedEpoch = credential.Value<long>("presence_epoch");
            var credentialSequence = 1;
            var reconnectKeyPrefix = $"reconnect-{roomId}-{DateTimeOffset.UtcNow.ToUnixTimeMilliseconds()}";
            var deadline = DateTime.UtcNow + TimeSpan.FromSeconds(60);
            var attempt = 0;
            var eligibleWebRtcFailures = 0;
            var lastErrorCode = string.Empty;
            var lastErrorMessage = string.Empty;
            var lastErrorStage = string.Empty;
            var lastErrorTraceId = string.Empty;
            while (DateTime.UtcNow < deadline)
            {
                if (switchSources.ContainsKey(roomId)) { previous.Reconnecting = false; return; }
                if (rooms.TryGetValue(roomId, out var ownerBeforeIssue) && ownerBeforeIssue != previous) return;
                attempt++;
                var currentAttempt = attempt;
                Dispatch(() => RoomReconnecting?.Invoke(new RoomReconnectEvent { RoomId = roomId, Attempt = currentAttempt }));
                IRoomWebSocketPreconnect preconnect = null;
                var stepStage = "room_reconnect";
                try
                {
                    if (!string.IsNullOrEmpty(previous.ResumeToken) && previous.TransferTargetGeneration == 0
                        && previous.Issued.Value<string>("room_transport") == "websocket") {
                        try {
                            stepStage = "room_reconnect_resume";
                            await ConnectRoomInternalAsync(roomId, previous.Issued, true, CancellationToken.None, true, null, previous.ResumeToken);
                            Dispatch(() => RoomReconnected?.Invoke(roomId));
                            return;
                        } catch (Exception localError) {
                            if (closing || previous.Terminal) return;
                            var localOnline = localError as OnlineException;
                            var code = localOnline?.Code;
                            lastErrorCode = !string.IsNullOrEmpty(code) ? code : "ROOM_RESUME_FAILED";
                            lastErrorMessage = OnlineProtocol.SanitizeDiagnosticText(localError.Message);
                            lastErrorStage = "room_reconnect_resume";
                            lastErrorTraceId = localOnline?.TraceId ?? string.Empty;
                            RecordDiagnosticError("room_reconnect_attempt_failed", localError, roomId: roomId);
                            if (code == "ROOM_WEBSOCKET_AUTH_REJECTED" || code == "ROOM_WEBSOCKET_AUTH_INVALID" || code == "ROOM_WEBSOCKET_ROOM_NOT_JOINABLE")
                            {
                                previous.ResumeToken = null;
                                await RestoreRoomSwitchAsync();
                                if (switchSources.ContainsKey(roomId)) { previous.Reconnecting = false; return; }
                            }
                            else { await UnityAsync.Delay(Math.Min(1000, 200 * attempt)); continue; }
                        }
                    }
                    if (!control.IsOpen)
                    {
                        stepStage = "control_recovery";
                        await RecoverGatewayAsync(CancellationToken.None);
                    }
                    if (switchSources.ContainsKey(roomId)) { previous.Reconnecting = false; return; }
                    preconnect = earlyPreconnect ?? StartRoomWebSocketPreconnect(roomId, previous, eligibleWebRtcFailures >= config.GatewayRecoveryAttempts);
                    earlyPreconnect = null;
                    stepStage = "room_credential";
                    await IssueRoomCredentialAsync(
                        roomId,
                        generation,
                        expectedEpoch,
                        $"{reconnectKeyPrefix}-{credentialSequence}");
                    if (rooms.TryGetValue(roomId, out var ownerAfterIssue) && ownerAfterIssue != previous)
                    {
                        credentials[roomId] = ownerAfterIssue.Issued;
                        return;
                    }
                    var nextCredential = credentials[roomId]["credential"] as JObject ?? new JObject();
                    expectedEpoch = nextCredential.Value<long?>("presence_epoch") ?? expectedEpoch;
                    credentialSequence++;
                    var configuredTransport = credentials[roomId].Value<string>("room_transport") ?? "webrtc";
                    var useWebSocketFallback = configuredTransport == "websocket"
                        || (eligibleWebRtcFailures >= config.GatewayRecoveryAttempts
                            && TryGetWebSocketTransport(credentials[roomId], out _));
                    stepStage = "room_connect";
                    await ConnectRoomInternalAsync(
                        roomId,
                        credentials[roomId],
                        true,
                        CancellationToken.None,
                        useWebSocketFallback,
                        preconnect);
                    Dispatch(() => RoomReconnected?.Invoke(roomId));
                    if (rooms.TryGetValue(roomId, out var current) && current.TransferTargetGeneration > 0)
                    {
                        var completedGeneration = current.Issued["credential"]?["room_generation"]?.Value<long>()
                            ?? current.TransferTargetGeneration;
                        var pauseMilliseconds = Math.Max(
                            0,
                            DateTimeOffset.UtcNow.ToUnixTimeMilliseconds() - current.TransferStartedAtMilliseconds);
                        current.TransferTargetGeneration = 0;
                        current.TransferStartedAtMilliseconds = 0;
                        Dispatch(() => RoomTransferCompleted?.Invoke(new RoomTransferCompletedEvent
                        {
                            RoomId = roomId,
                            Generation = completedGeneration,
                            PauseMilliseconds = pauseMilliseconds,
                        }));
                    }
                    return;
                }
                catch (Exception error)
                {
                    var onlineError = error as OnlineException;
                    lastErrorCode = !string.IsNullOrEmpty(onlineError?.Code) ? onlineError.Code : "ROOM_RECONNECT_FAILED";
                    lastErrorMessage = OnlineProtocol.SanitizeDiagnosticText(error.Message);
                    lastErrorStage = stepStage;
                    lastErrorTraceId = onlineError?.TraceId ?? string.Empty;
                    RecordDiagnosticError("room_reconnect_attempt_failed", error, roomId: roomId);
                    if (IsWebRtcFallbackEligible(error)) eligibleWebRtcFailures++;
                    else if (eligibleWebRtcFailures < config.GatewayRecoveryAttempts) eligibleWebRtcFailures = 0;
                    try
                    {
                        await RefreshRoomReconnectCursorAsync(roomId, previous);
                        var refreshed = previous.Issued["credential"] as JObject ?? new JObject();
                        generation = refreshed.Value<long?>("room_generation") ?? generation;
                        expectedEpoch = refreshed.Value<long?>("presence_epoch") ?? expectedEpoch;
                    }
                    catch
                    {
                        // When Directory is briefly unavailable, keep the current fence and continue the bounded recovery in the next round.
                    }
                    preconnect?.Dispose();
                    preconnect = null;
                    await UnityAsync.Delay(WithRetryJitter(Math.Min(500 * attempt, 2000), 200));
                }
                finally
                {
                    // An unused pre-opened socket never outlives its attempt.
                    preconnect?.Dispose();
                }
            }
            FinishRoomReconnectTimeout(roomId, previous, lastErrorCode, lastErrorMessage, lastErrorStage, attempt, lastErrorTraceId);
        }

        /// <summary>Reconnect grace exhaustion means the old Room is terminal; dispatch only the Room close so that a global error does not override business recovery state.</summary>
        internal void FinishRoomReconnectTimeout(string roomId, RoomEntry previous)
            => FinishRoomReconnectTimeout(roomId, previous, string.Empty, string.Empty, string.Empty, 0, string.Empty);

        /// <summary>Reconnect grace exhaustion with the last reconnect failure summary preserved for diagnostics.</summary>
        internal void FinishRoomReconnectTimeout(
            string roomId,
            RoomEntry previous,
            string lastErrorCode,
            string lastErrorMessage,
            string lastStage,
            int attempts,
            string traceId)
        {
            if (rooms.TryGetValue(roomId, out var current) && current != previous) return;
            var hadRoomState = rooms.ContainsKey(roomId)
                || credentials.ContainsKey(roomId)
                || roomRttMillis.ContainsKey(roomId);
            rooms.TryRemove(roomId, out _);
            credentials.Remove(roomId);
            roomRttMillis.Remove(roomId);
            DropRoomNetwork(roomId);
            ReleaseChatGroup(roomId);
            ReleaseHostRoom(roomId);
            if (hadRoomState)
            {
                var safeLastMessage = OnlineProtocol.SanitizeDiagnosticText(lastErrorMessage);
                var summaryMessage = !string.IsNullOrEmpty(lastErrorCode) && !string.IsNullOrEmpty(safeLastMessage)
                    ? $"Room reconnect timed out ({lastErrorCode}): {safeLastMessage}"
                    : "Room reconnect timed out";
                var closedEvent = new OnlineRoomClosedEvent
                {
                    RoomId = roomId,
                    Reason = "reconnect_timeout",
                    ErrorCode = OnlineProtocol.RoomReconnectTimeoutCode,
                    LastErrorCode = lastErrorCode ?? string.Empty,
                    LastStage = lastStage ?? string.Empty,
                    Attempts = attempts,
                    TraceId = traceId ?? string.Empty,
                    Message = summaryMessage,
                    OccurredAtMs = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds(),
                };
                RecordRoomFailure(closedEvent);
                RecordDiagnostic(
                    "room_reconnect_timeout",
                    roomId: roomId,
                    errorCode: OnlineProtocol.RoomReconnectTimeoutCode,
                    lastErrorCode: lastErrorCode ?? string.Empty,
                    traceId: traceId ?? string.Empty,
                    message: summaryMessage);
                Dispatch(() =>
                {
                    RoomClosed?.Invoke(roomId, "reconnect_timeout");
                    RoomClosedDetail?.Invoke(closedEvent);
                });
            }
        }

        /// <summary>Dispatches Gateway pushes and local gameplay messages.</summary>
        private void HandleControlPush(string type, JToken value)
        {
            var payload = value as JObject ?? new JObject();
            if (type == ControlMessages.MatchTicketUpdated)
            {
                if (RememberMatchTicket(payload)) Dispatch(() => MatchTicketUpdated?.Invoke(payload));
            }
            else if (type == ControlMessages.PartyUpdated) Dispatch(() => PartyUpdated?.Invoke(payload));
            else if (type == ControlMessages.PartyInvitesUpdated) ApplyPartyInvites(payload);
            else if (type == ControlMessages.Error)
            {
                var error = OnlineException.FromPayload(payload, string.Empty, "Control plane error");
                RecordDiagnosticError("control_push_error", error);
                Dispatch(() => ErrorReceived?.Invoke(error));
            }
            else if (type == ControlMessages.LocalRoomMessage)
            {
                var roomId = payload.Value<string>("match_id") ?? string.Empty;
                if (rooms.TryGetValue(roomId, out var entry) && entry.Transport is LocalRoomTransport local)
                    local.Receive(payload.Value<string>("channel") ?? string.Empty, payload.Value<string>("frame_base64") ?? string.Empty);
            }
        }

        /// <summary>Applies a full invitation snapshot and dispatches a single notification only for invitations seen for the first time.</summary>
        private IReadOnlyList<JObject> ApplyPartyInvites(JObject payload)
        {
            var invites = (payload["invites"] as JArray ?? new JArray()).OfType<JObject>().ToList();
            var firstSeen = new List<JObject>();
            lock (inviteSync)
            {
                var previousIds = new HashSet<string>(partyInvites.Keys);
                partyInvites.Clear();
                foreach (var invite in invites)
                {
                    var inviteId = invite.Value<string>("invite_id") ?? string.Empty;
                    if (string.IsNullOrEmpty(inviteId)) continue;
                    partyInvites[inviteId] = invite;
                    if (!previousIds.Contains(inviteId)) firstSeen.Add(invite);
                }
            }
            foreach (var invite in firstSeen) Dispatch(() => PartyInviteReceived?.Invoke(invite));
            Dispatch(() => PartyInvitesUpdated?.Invoke(invites));
            return invites;
        }

        /// <summary>Removes local Party invitation projections that have reached a terminal state.</summary>
        private void RemovePartyInvite(string inviteId)
        {
            JObject[] snapshot;
            lock (inviteSync)
            {
                if (!partyInvites.Remove(inviteId)) return;
                snapshot = partyInvites.Values.ToArray();
            }
            Dispatch(() => PartyInvitesUpdated?.Invoke(snapshot));
        }

        /// <summary>Caches the latest Ticket push so that interleaved Confirm Commit and active queries do not read a stale snapshot.</summary>
        private bool RememberMatchTicket(JObject ticket)
        {
            var ticketId = ticket.Value<string>("ticket_id") ?? string.Empty;
            if (string.IsNullOrEmpty(ticketId)) return false;
            if (latestMatchTickets.TryGetValue(ticketId, out var current))
            {
                if (current.Value<string>("status") == "confirmed" && ticket.Value<string>("status") != "confirmed") return false;
                var currentTicketVersion = current.Value<long?>("ticket_version") ?? -1;
                var incomingTicketVersion = ticket.Value<long?>("ticket_version") ?? -1;
                if (currentTicketVersion > incomingTicketVersion) return false;
                if (currentTicketVersion == incomingTicketVersion
                    && (current.Value<long?>("revision") ?? 0) > (ticket.Value<long?>("revision") ?? 0)) return false;
            }
            latestMatchTickets[ticketId] = ticket;
            var replacement = NewMatchTicketSignal();
            if (matchTicketSignals.TryGetValue(ticketId, out var signal))
            {
                if (matchTicketSignals.TryUpdate(ticketId, replacement, signal)) signal.TrySetResult(true);
                else signal.TrySetResult(true);
            }
            return true;
        }

        /// <summary>Waits for a Ticket push to wake up immediately; the timeout only drives the next keep-alive query.</summary>
        private async Task WaitForMatchTicketUpdateAsync(string ticketId, JObject observed, TimeSpan timeout, CancellationToken cancellationToken)
        {
            var signal = matchTicketSignals.GetOrAdd(ticketId, _ => NewMatchTicketSignal());
            if (latestMatchTickets.TryGetValue(ticketId, out var latest) && !ReferenceEquals(latest, observed)) return;
            await UnityAsync.TryWaitAsync(signal.Task, timeout, cancellationToken);
        }

        /// <summary>Creates a Ticket signal that lets network threads asynchronously wake the game's wait flow.</summary>
        private static TaskCompletionSource<bool> NewMatchTicketSignal()
            => UnityAsync.NewCompletionSource<bool>();

        /// <summary>RoomReady, Confirmed and terminal snapshots end waiting; a renewal reply cannot change that decision.</summary>
        private static bool EndsMatchWait(string status)
            => status == "room_ready" || status == "confirmed" || IsTerminalMatchTicket(status);

        /// <summary>
        /// Awaits a Ticket renewal but stops as soon as a pushed snapshot ends the wait. Returns null when the push won; the
        /// renewal then finishes in the background and its late reply is ordered by ticket_version/revision like any snapshot.
        /// </summary>
        private async Task<JObject> RaceMatchTicketWaitEndAsync(string ticketId, Task<JObject> renewal, CancellationToken cancellationToken)
        {
            _ = renewal.ContinueWith(task => { _ = task.Exception; },
                CancellationToken.None, TaskContinuationOptions.OnlyOnFaulted | TaskContinuationOptions.ExecuteSynchronously, TaskScheduler.Default);
            while (true)
            {
                cancellationToken.ThrowIfCancellationRequested();
                if (!latestMatchTickets.TryGetValue(ticketId, out var observed)) return await renewal;
                if (EndsMatchWait(observed.Value<string>("status") ?? string.Empty)) return null;
                if (renewal.IsCompleted) return await renewal;
                var signal = matchTicketSignals.GetOrAdd(ticketId, _ => NewMatchTicketSignal());
                if (latestMatchTickets.TryGetValue(ticketId, out var latest) && !ReferenceEquals(latest, observed)) continue;
                await UnityAsync.TryWaitAsync(renewal, config.RequestTimeout, cancellationToken, signal.Task);
            }
        }

        /// <summary>Ensures the per-call idempotency key is non-empty.</summary>
        private static string EnsureKey(string value) => string.IsNullOrEmpty(value) ? Guid.NewGuid().ToString("N") : value;

        /// <summary>Adds small random jitter to client recovery backoff so that players in the same match do not hit the Gateway or Room at the same time.</summary>
        private static int WithRetryJitter(int baseMillis, int maxJitterMillis)
            => baseMillis + Math.Abs(Guid.NewGuid().GetHashCode() % Math.Max(1, maxJitterMillis));

        /// <summary>Determines whether a Match Ticket has reached an authoritative terminal state that needs no further heartbeat.</summary>
        private static bool IsTerminalMatchTicket(string status)
            => status == "cancelled" || status == "timeout" || status == "party_timeout" ||
               status == "confirm_timeout" || status == "failed";

        /// <summary>Determines whether a control read can continue after the same Gateway session is recovered.</summary>
        private static bool IsRecoverableControlException(OnlineException error)
            => error.Code == "GATEWAY_CLOSED" || error.Code == "GATEWAY_TIMEOUT" ||
               error.Code == "GATEWAY_CONNECT_FAILED" || error.Code == "REQUEST_TIMEOUT" ||
               error.Code == OnlineProtocol.UpstreamUnavailableCode ||
               error.Code == OnlineProtocol.ControlUpstreamErrorCode ||
               error.Code.EndsWith("_UPSTREAM_ERROR", StringComparison.Ordinal);

        /// <summary>Determines whether an error proves that the current Gateway transport is disconnected or can no longer confirm the request outcome.</summary>
        private static bool IsGatewayTransportException(OnlineException error)
            => error.Code == "GATEWAY_CLOSED" || error.Code == "REQUEST_TIMEOUT";

        /// <summary>Determines whether an error is a temporary invalidation caused by a server requeue raising ticket_version; waiting for the newly pushed snapshot recovers it.</summary>
        private static bool IsStaleMatchTicketException(OnlineException error)
            => error.Code == "MATCH_TICKET_STALE";

        /// <summary>Determines whether a connection failure is because the same Ticket was requeued back to a non-RoomReady state; in that case return to waiting instead of abandoning the Ticket.</summary>
        internal static bool IsRequeuedMatchTicketException(OnlineException error)
            => error.Code == "MATCH_ROOM_NOT_READY";

        /// <summary>Determines whether a cancel failure is only a version, formation, or migration race; settling can continue after re-reading the latest snapshot.</summary>
        internal static bool IsMatchTicketCancelRaceException(OnlineException error)
            => error.Code == "MATCH_TICKET_STALE" || error.Code == "MATCH_ASSIGNMENT_STALE" || error.Code == "MATCH_TICKET_MOVING";

        /// <summary>Settle deadline: the authoritative Match/Confirm deadline plus grace, never below a fixed minimum budget, so that a Ticket in formation is not timed out too early.</summary>
        internal static DateTimeOffset MatchSettleDeadline(JObject ticket, DateTimeOffset startedAt)
        {
            var authoritativeMillis = Math.Max(
                ticket.Value<long?>("match_deadline_at_millis") ?? 0,
                ticket.Value<long?>("confirm_deadline_at_millis") ?? 0);
            var minimum = startedAt + MatchSettleMinTimeout;
            if (authoritativeMillis <= 0) return minimum;
            var authoritative = DateTimeOffset.FromUnixTimeMilliseconds(authoritativeMillis) + MatchRecoveryGrace;
            return authoritative > minimum ? authoritative : minimum;
        }

        /// <summary>After a heartbeat or recovery read reports STALE, resyncs the latest snapshot with an unversioned get and renews.</summary>
        private async Task<JObject> ResyncStaleMatchTicketAsync(string ticketId, CancellationToken cancellationToken)
        {
            try
            {
                return await GetMatchTicketAsync(ticketId, null, cancellationToken);
            }
            catch (OperationCanceledException) { throw; }
            catch { return null; }
        }

        /// <summary>Returns only the stable issuance result; full credentials and ICE configuration stay only in Socket memory.</summary>
        private static RoomCredentialReceipt PublicCredentialReceipt(JObject source)
        {
            var credential = source["credential"] as JObject ?? new JObject();
            return new RoomCredentialReceipt
            {
                RoomId = credential.Value<string>("room_id") ?? string.Empty,
                RoomGeneration = credential.Value<long?>("room_generation") ?? 0,
                PresenceEpoch = credential.Value<long?>("presence_epoch") ?? 0,
                ExpiresAtMillis = credential.Value<long?>("expires_at_millis") ?? 0,
            };
        }

        /// <summary>Switches SDK events back to the Unity main thread that created the Socket.</summary>
        private void Dispatch(Action action)
        {
            if (mainContext == null || SynchronizationContext.Current == mainContext) action();
            else mainContext.Post(_ => action(), null);
        }

        /// <summary>The public closed event only means the caller actively ended the Socket, and it is dispatched at most once per lifecycle.</summary>
        private void RaiseClosed(int code, string reason)
        {
            if (closedRaised) return;
            closedRaised = true;
            Dispatch(() => Closed?.Invoke(code, reason));
        }

        /// <summary>Releases the control plane and Room transports.</summary>
        public void Dispose()
        {
            switchLifetime.Cancel();
            ClearFinishedRoomSwitches();
            closing = true;
            networkProbeLifetime?.Cancel();
            networkProbeLifetime?.Dispose();
#if UNITY_5_3_OR_NEWER
            Application.focusChanged -= NetworkFocusChanged;
#endif
            leaseLifetime?.Cancel();
            leaseLifetime?.Dispose();
            foreach (var pair in rooms.ToArray())
            {
                DropRoomNetwork(pair.Key);
                pair.Value.Transport.Dispose();
            }
            rooms.Clear();
            foreach (var roomId in roomNetwork.RoomIds()) DropRoomNetwork(roomId);
            foreach (var pending in pendingRoomPongs.Values) pending.Completion.TrySetException(new OnlineException("ROOM_NOT_CONNECTED", "Socket disposed"));
            pendingRoomPongs.Clear();
            roomNetwork.Clear();
            roomRttMillis.Clear();
            currentParty = null;
            credentials.Clear();
            latestMatchTickets.Clear();
            foreach (var signal in matchTicketSignals.Values) signal.TrySetResult(true);
            matchTicketSignals.Clear();
            foreach (var pending in pendingRoomLeaves.Values) pending.TrySetResult(false);
            pendingRoomLeaves.Clear();
            control.Dispose();
        }
    }
}
