# Builda Online Unity SDK

After connecting, the SDK collects background network samples for matchmaking and caches them for up to 30 minutes.
Match Admission and Room ID joins never wait for probes. Observable network changes and probe directory revisions
invalidate old samples and schedule a background refresh. Missing samples use the service default.
This client requires services supporting Match v2; game code does not choose regions or transports.


`com.cysj.online` is the C# UPM package for Unity clients. It covers the three Match Admissions, Tickets, Party,
public/private Rooms, invitations, offline grace, and automatic reconnect. Events are switched back to the Unity main thread that created the `OnlineSocket`.

## Supported Scope

- Unity 2021.3 or later.
- Windows x64, macOS, Linux, Android ARM64, iOS devices, and Unity WebGL.
- Native platforms use `ClientWebSocket` for control and standalone Room WebSocket connections.
- Unity WebGL uses the SDK's built-in browser bridge. Install `com.cysj.online`; do not install the H5 SDK or call `@cysj/online-h5`.
- Native and WebGL use a separate Room WSS with service-issued connection material, including for games previously configured for WebRTC.
- Legacy WebRTC adapters and the pinned `com.unity.webrtc@3.0.0-pre.6` dependency remain for older compatible services. They are not used for a Room assigned WebSocket transport.
- Temporary Room resume retries use the Unity frame clock on WebGL. A service-selected WS connection needs no WebRTC setup or TURN configuration in game code.

Before changing dependencies or the browser bridge, verify Native, IL2CPP and WebGL Room messaging and reconnect on the target engines.

## Minimal Flow

```csharp
using System;
using Cysj.Online;
using Newtonsoft.Json.Linq;

var client = new OnlineClient(new OnlineClientConfig {
    GatewayUrl = gatewayUrl,
    GameId = gameId,
    DefaultQueueName = "default",
    GatewayConnectTimeout = TimeSpan.FromSeconds(30),
});
var socket = client.CreateSocket();
var session = client.RestoreSession(runtimeToken);
await socket.ConnectAsync(session, cancellationToken);
var ticket = await socket.JoinPoolAsync("casual", new MatchJoinOptions {
    IdempotencyKey = "search-click-1",
}, cancellationToken);
var room = await socket.WaitAndConnectMatchedRoomAsync(ticket, idempotencyKey: "connect-click-1", cancellationToken: cancellationToken);
room.SendReliable(1, RoomJson.Encode(new { ready = true }));
socket.RoomMessageReceived += message => {
    var payload = message.Json<JObject>();
    UnityEngine.Debug.Log(payload.Value<int>("score"));
};
```

`RoomJson.Encode(value)` and `RoomJson.Decode<T>(payload)` provide UTF-8 JSON encoding and decoding; a received
`RoomMessage` can also call `message.Json<T>()` directly. Generic types do not replace business field validation; raw binary messages still use
`byte[]`.

`GatewayConnectTimeout` defaults to 30 seconds, covering DNS, TCP, TLS, and WebSocket handshakes during mobile-network cold start; a timeout throws an `OnlineException`
with error code `GATEWAY_TIMEOUT`. The `CancellationToken` passed by the caller can still cancel the connection earlier.

Requests started while `ConnectAsync` is still pending are sent right after authentication on the same connection, so a "play now" flow can
save one network round trip with `await Task.WhenAll(connectTask, joinTask)`. If the Gateway rejects authentication, both tasks fail with that
authentication error and the join had no effect. If the authentication outcome is unknown (timeout or connection loss after it was sent), the
join fails with `CONTROL_OUTCOME_UNKNOWN` because it may already have run: after reconnecting, retry the same call with the same arguments (the SDK
reuses its idempotency key for about five minutes) or pass your own `IdempotencyKey` and reuse it, and no second Ticket is created. Requests started
before `ConnectAsync` still fail with `GATEWAY_CLOSED`.
In `NetworkSnapshot`, every Room WebSocket keeps `transport = "websocket_degraded"` for compatibility; read `degraded`, which is `false` for a
direct Room WSS connection and `true` only for the fallback path of an older service.

If the Gateway briefly disconnects during matchmaking waits or Room automatic reconnect because of a Wi-Fi/cellular switch, the SDK by default shares one recovery task of at most 3 attempts,
5 seconds each (adjustable via `GatewayRecoveryAttempts/GatewayRecoveryConnectTimeout`): it re-authenticates with the in-memory-only
Session, then queries the original `ticket_id/ticket_version`. A control request timeout first discards the old Gateway that still looks OPEN;
read-only or idempotent requests are replayed at most once with the same frozen payload, and an Admission reuses the idempotency key generated the first time, so no second logical
Admission is created. The UI can listen to `GatewayReconnecting/GatewayReconnected`; once attempts are exhausted, the waiting task throws the last stable error.
Write operations that cannot be safely replayed return `CONTROL_OUTCOME_UNKNOWN`; the game should query the authoritative state before deciding the next step.
After the Room reconnect grace is exhausted, only one `RoomClosed(roomId, "reconnect_timeout")` is dispatched; the old Room is terminal, so the game should clear
the match state and reopen Admission, and it will not receive a global `ErrorReceived` for the same terminal state.
App pause and network switches do not mean an active exit. In the Ticket phase, keep the original Ticket; once an Assignment is obtained but the first
`room_joined` has not completed, keep the original Ticket and continue `ConnectMatchedRoomAsync`; `RoomReconnecting` is not dispatched in this case.
Only Rooms that were entered successfully use `RoomReconnecting/RoomReconnected` for automatic reconnect; do not call
`Join*Async` again during recovery. After the process is killed by the system, the current SDK cannot recover an unknown pending Ticket/Room by role; when a cold start hits
`MATCH_ROLE_BUSY`, enter a controlled wait and only let the player retry manually after backoff. Never automatically retry Admission, persist tokens or
Room credentials, or create Tickets in a loop.
A physical Gateway close does not dispatch the Socket `Closed` event; that event is dispatched once, only when the game actively calls `CloseAsync()`.
When the platform transfers the Room generation, the SDK dispatches `RoomTransferStarted` and then `RoomTransferCompleted`; the completed event includes
the new generation and `PauseMilliseconds`. The game should pause input on the started event and refresh the view with the latest authoritative state on the completed event.
Ordinary network jitter still dispatches only `RoomReconnecting/RoomReconnected`.
When the Gateway connection is still online but online services are briefly unavailable, no new Ticket is created and the wait does not end early; the SDK keeps
recovering the same `ticket_id/ticket_version` until it receives an authoritative RoomReady or a terminal state.
If unavailability persists, the wait lasts at most 30 seconds past the server-side Match deadline and never gets stuck on the search screen forever.
After obtaining an `OnlineRoom`, call `room.JoinChatGroupAsync(teamId)` to have the Builda App join the host chat group using the Room ID;
`teamId` is decided by the game. Only the WebGL host inside the real app supports this; the editor, Native, and the local Mock return `Available=false`, and the chat entry point should be hidden.
`room.QuitChatGroupAsync()` is for switching teams or quitting the group early; `LeaveAsync`, `RoomClosed`, and `CloseAsync` quit the group automatically. After joining, group messages pushed
by the host are dispatched as `ChatMessage` through `socket.ChatMessageReceived`, including `RoomId`, `TeamId`, `SenderId` (the sender's roleId), and `Text`.
In WebGL inside the real app, the SDK also automatically tells the Builda App which Room was entered on first entry, and notifies it of leaving on `LeaveAsync`, `RoomClosed`, reconnect grace
exhaustion, and `CloseAsync`; this is host-side Room presence state that the game neither needs to nor can call manually, and the editor, Native, and older hosts skip it silently.
`socket.CreateAndConnectPrivateRoomAsync(matchKey, key)` creates a private Room joinable only by Room ID and returns the `OnlineRoom` directly;
the creator and later members are equals, with no host; other players join with `JoinRoomByIdAsync(roomId)`.
When a player launches the game from a Builda App Room invitation, call `socket.TakeRoomInviteAsync()` once during startup: `RoomInviteResult.Invite`
contains the `RoomId` and the inviter's `Id/Name/Avatar`; call `JoinRoomByIdAsync` with the `RoomId` to request a Seat. The host returns it only once, and from then on always
`Invite=null`; `Available=false` means the host has no invitation capability (editor, Native, and older hosts).
Always use `ConnectMatchedRoomAsync` to request credentials and enter the Room; Pool/RankPool report confirmation automatically once the Room WebSocket
passes admission. Room mode has no confirmation phase. For interrupted setup, the SDK keeps the same Ticket and uses fresh credentials
when needed. A higher Presence epoch supersedes an old connection.

`WaitForMatchTicketReadyAsync` automatically renews and merges pushes while waiting for opponents, Formation, and Room cold start; a RoomReady
push wakes the waiter immediately, and the 5-second heartbeat only handles lease renewal and a fallback for lost pushes;
`ConnectMatchedRoomAsync` first connects to the assigned Room; for Pool/RankPool the platform confirms the real arrival, and only after the whole group of Tickets is collected
does it run the user Room `on_join`.
`WaitAndConnectMatchedRoomAsync(ticket, heartbeatInterval, idempotencyKey, cancellationToken)` combines the two into
one call: when a Pool peer's Confirm failure causes a server requeue, the SDK automatically returns to waiting on the same Ticket and derives an idempotency
sub-key per round, until a Room handle is obtained or the Ticket reaches an authoritative terminal state (throws `MATCH_TICKET_TERMINAL`). It does not extend the original Ticket's
Match deadline; other connection failures are rethrown as is, and the Ticket may then still be alive.
`SettleMatchTicketAsync(ticket, idempotencyKey, cancellationToken)` settles the Ticket after a connection failure or a canceled wait: a waiting Ticket
is canceled directly with version races handled, and non-cancelable states such as `matched/room_ready` wait, bounded, for an authoritative terminal state or a requeue back to waiting; a returned
`confirmed` means the Room was already entered and should be left actively through the Room handle. Do not open the next matchmaking attempt before settling completes, otherwise you will hit
`MATCH_ROLE_BUSY`.
The `MatchTicketUpdated` event is only for updating the UI and saving the latest version; do not call `Join*Async` or
`ConnectMatchedRoomAsync` again in the event callback, and do not open the next matchmaking attempt before recovery or settling completes.

A Party invitation UI should register `PartyInviteReceived/PartyInvitesUpdated` first, then call `SubscribePartyInvitesAsync()`; both the first call
and Gateway reconnects restore pending invitations. The party leader and the target player must each use their own authenticated Socket; to accept, call
`AcceptPartyInviteAsync(invitation)`, to reject, call `RejectPartyInviteAsync(...)`, and after a restart call
`GetCurrentPartyAsync()`. A Room invitation only carries the Room ID; friend selection, delivery, and rejection prompts are handled by the game's own social system;
after receiving the ID, call `JoinRoomByIdAsync(roomId)`. Online does not maintain a Room invitation inbox or accept/reject/revoke state.
The player who creates the private Room calls `IssueRoomCredentialAsync(...)` as the Skill describes, then calls `ConnectRoomAsync(roomId)`; the issuance method returns only
`RoomCredentialReceipt`, and the full connection material and ICE configuration are kept only in Socket memory.

Player count, team structure, window expansion, and bot policy always come from the server-side Activity; the Unity client cannot upload them. When exiting gameplay, call
`await OnlineRoom.LeaveAsync()`; it returns after the platform confirms the Seat has been finally released, a commit timeout throws
`TimeoutException`, and the caller must not rematch immediately; it does not enter the disconnect-reconnect grace. When exiting the app, call
`OnlineSocket.CloseAsync()` and `Dispose()`.

`matchKey` maps to a game mode; public matchmaking modes and private Room creation are independent. Room, Pool, and RankPool modes with private Rooms enabled can all create a Room directly and be joined by Room ID. Private Rooms do not take part in matchmaking or Confirm, and public Pool/RankPool matches still lock the roster.

## Retrying an unconfirmed leave

Keep the Room handle when leave fails or returns `ROOM_LEAVE_PENDING`, and repeat the same leave call. Do not dispose the
Socket, send gameplay messages or start another admission while leave is pending. The SDK reuses the operation, shares
concurrent calls and emits `client_leave` only after confirmed release. With retryable-leave capability, confirmation can continue
through the control connection after the Room data connection is lost. Older services require their live-data-channel fallback.
See the installed `references/client-lifecycle.md` for the complete error and recovery contract.


### Overseas Room continuity

Compatible Workers may issue an opaque resume credential after a player has activated in an overseas WebSocket Room.
The SDK keeps it only in memory and tries that same Room endpoint before recovering the central Gateway. It does not
create a new admission, change Room generation, or extend the existing 30-second player disconnect grace. Continued
Room execution is bounded by the Worker's last central authorization (at most 600 seconds); local reconnects do not renew it.
Servers that omit the credential retain the existing central reconnect flow. Existing game packages are not upgraded automatically.

## Room network status

After an authenticated Room join, the SDK immediately measures the actual Room connection and reuses its approximately three-second reliable control heartbeat. These measurements are separate from matchmaking network samples and from the control connection RTT. No game-server handler is needed.

The getter reads a cached snapshot and sends no request. The update event reports the first status and state changes immediately, then refreshes the same status at most once every five seconds while active. The snapshot contains `roomId`, `status`, `rttMs`, `lastRttMs`, `jitterMs`, `probeTimeoutRate` and `sampleAgeMs` (Unity uses PascalCase properties). Missing measurements are `null`.

`rttMs` is a smoothed round trip, including transport and scheduling time, not one-way latency or complete gameplay latency. `lastRttMs` is the last valid raw sample. RTT uses an EWMA with alpha 0.2; jitter uses the same smoothing over absolute successive RTT differences. Statistics use a rolling 60-second window. A probe expires after 2.5 seconds. `probeTimeoutRate` is the fraction of completed probes that failed or expired, not packet loss. Inactive or background runtimes may delay probes and events; resuming sends one probe without a catch-up burst.

The statuses are `measuring` before a result, `ready` with a sample younger than 15 seconds, `stale` after that sample ages, `reconnecting` during connection recovery, `unavailable` when there is no usable sample after a failed probe (also used by the local source Mock), and `closed` after leaving or closing. `rttMs` is only present for `ready`; a stale raw sample and its age remain available for up to 60 seconds. Reconnect or connection replacement resets the window and smoothing. Leaving or closing releases measurements and pending probes.

Older compatible services that do not reply to probes produce `unavailable`. Missing replies never cause the SDK to kick a player or reconnect an otherwise healthy Room. Room sampling continues independently when a control request is slow or disconnected. Existing manual RTT methods remain available; only one manual probe per Room can be pending (`ROOM_PING_PENDING`, or `-1` in Godot).

```csharp
socket.RoomNetworkUpdated += status => {
    if (status.Status == "ready") UnityEngine.Debug.Log(status.RttMs);
};
RoomNetworkStatus status = socket.GetRoomNetworkStatus(room.RoomId);
```
## Automatic room switching

The server can create a new room and transfer selected current members. Client SDKs automate connection and cleanup; game callbacks observe progress. See the [standard lobby/portal/match flow](ROOM_SWITCHING.md).

### Connected Room location

The Room network status snapshot and update event include `Region` and `ClusterId`. Region identifies the deployment area (for example, `ap-singapore`); cluster ID identifies the connected cluster (for example, `sg1`). Multiple clusters can share a region. Both values are read-only, available after successful entry independently of RTT readiness, and updated on each new connection. Missing or invalid fields are `null`; both are `null` while reconnecting or closed and in the local Mock.

### Optional latency display

As an optional usability suggestion, a game can show latency such as `86 ms` in the bottom-right corner so players can check their network condition. This is not an integration requirement. If added, keep the display inside the screen safe area and away from touch controls. Use `GetRoomNetworkStatus(roomId)` and `RoomNetworkUpdated`, reading `Status` and `RttMs`. Show an RTT such as `86 ms` only when the status is `ready`; show "Measuring..." for `measuring`, "Reconnecting..." for `reconnecting`, and "-- ms" for `stale` or `unavailable`. Hide it or show "Disconnected" when `closed`. Region and cluster ID are optional API data and do not need to appear in the UI; only show them when the game has a specific need. Read the cached snapshot when opening the UI or switching Rooms, then refresh from SDK events; no additional game-level ping loop is needed. Never render missing or stale data as `0 ms`.


## Named factions

For a `matchKey` configured with `factions` (`schemaVersion: 4`), each player joins individually and chooses one
declared faction on every Pool/RankPool admission: `JoinPoolAsync` / `JoinRankPoolAsync` with `MatchJoinOptions.FactionId`.
The SDK then uses the versioned faction admission request and fails on a service that does not support it; it never
retries without the faction. Leave the faction `null` for equal-team matchKeys.
Keep the faction and the idempotency key unchanged during retries; cancel the current Ticket before choosing another
faction. Reusing the same idempotency key with a different faction fails with `MATCH_IDEMPOTENCY_CONFLICT`; a new key
while a Ticket is active fails with `MATCH_ROLE_BUSY`. The platform never assigns or switches a faction automatically.
The authoritative Room roster uses the faction ID as the player's `teamId` (`team_id` in Rust). Gameplay determines
alliances and victory. A faction `matchKey` that allows Parties must declare `partyFactionPolicy` as `same_faction`
or `mixed`. The Party leader joins the whole Party as one Ticket using `PartyId`, the current `PartyRevision`, and
`MemberFactions` with exactly one entry for every current member role ID; omit solo `FactionId`. RankPool also requires
`MemberRankScores` for every member and omits solo `RankScore`. Membership and the complete maps must remain unchanged
on idempotent retries. The local Room Mocks do not simulate Party and return `LOCAL_PLATFORM_API_NOT_SIMULATED`;
validate Party admission online. Existing equal-team games continue using their current admission calls without a faction.
