# Changelog

## 0.27.2 - 2026-12-03

- Add Party faction Admission options and member faction maps for Pool and RankPool.
- Retry the original match after an initial connection failure using its latest connection epoch; never reuse another Ticket or Room generation.
- Preserve the original Room handle across failed automatic reconnect attempts and retain an in-flight leave request until confirmation.

## 0.26.2 - 2026-12-01

- Recognize additional test environment Gateway endpoints in WebGL builds when applying host-provided overrides; production endpoints are never overridden.

## 0.26.1 - 2026-11-30

- Added `OnlineProtocol.ClientServerVersionUnsupportedCode`, `UpstreamUnavailableCode`, and `RoomReconnectTimeoutCode` with numeric `2002`/`2003` normalization across both Native and WebGL transports.
- Extended `OnlineException` and `OnlineSession` with optional allowlisted diagnostic fields (`WireCode`, `ErrorKind`, `UpstreamStatusCode`, `RetryAfterMs`, `TraceId`, `AuthReason`, `BusyKind`, `ConflictReason`, `ConnectionId`, `AuthTraceId`).
- Added `RoomClosedDetail`, `LastRoomFailure()`, `ExportDiagnostics()`, and `ExportDiagnosticsJson()` with a 64-entry redacted diagnostic ring buffer while preserving the 2-argument `RoomClosed` event signature.
- Fixed recoverable control error classification for `UPSTREAM_UNAVAILABLE` and fast-fail handling on `AUTH_REQUIRED` / `CLIENT_SERVER_VERSION_UNSUPPORTED`.

## 0.25.7 - 2026-11-26

- Describe Room WSS admission on both Native and WebGL.

## 0.25.6 - 2026-11-24

- Honor host-provided test Gateway URL overrides in WebGL builds when running against the test environment; production endpoints are never overridden.

## 0.25.5 - 2026-11-17

- Declare the UnityWebRequest module so automatic cluster latency probes compile in minimal player projects.

## 0.25.4 - 2026-11-17

- Fix WebGL authentication completion signals to use the platform-safe scheduler. Waiting for authentication remains cancellable and does not consume the subsequent request timeout; native platforms keep asynchronous continuations.

## 0.25.3 - 2026-11-16

- Preserve multi-cluster discovery, automatic Room network status and bounded direct reconnect while integrating the latest connection and authentication fixes.

## 0.21.0 - 2026-11-11

- `ConnectAsync` returns right after authentication; restoring an interrupted room switch continues in the background. Gateway recovery still waits for it.
- Requests started while `ConnectAsync` is pending are sent right after authentication on the same connection, saving one round trip for "play now" flows. If the Gateway rejects authentication they fail with that error and had no effect. If the authentication outcome is unknown (timeout or connection loss after it was sent), they fail with `CONTROL_OUTCOME_UNKNOWN`; retry the same call with the same arguments and the SDK reuses its idempotency key, so no second Ticket or private Room is created. Their response timeout starts after authentication completes.
- A RoomReady push that arrives while a Ticket heartbeat is in flight ends `WaitForMatchTicketReadyAsync` immediately.
- On native platforms, Room WebSocket reconnect opens the socket while the new credential is requested; it is skipped on links slower than one second per round trip and unused sockets are closed normally.
- `NetworkSnapshot` adds `degraded`: `false` for a Game configured with the Room WebSocket as its primary transport, `true` only for the WebRTC fallback. `transport` keeps its previous value.

## 0.20.2 - 2026-11-10

- Ignore delayed notices for finished room switches so source reconnection after cancellation proceeds normally without duplicate observer notifications.

## 0.20.1

- Recover a disconnected transfer target before the completion notification without repeating Room entry.

## 0.20.0

- Automatically follow server-created room switches, report observer events after the initial target state, and recover authoritative decisions after disconnect.

## 0.19.1

- Clear the completed Room leave attempt before notifying callers, so an immediate retry after failure starts a new attempt with the same operation.

## 0.19.0

- Failed or timed-out Room leave keeps its handle and reuses the same operation on retry. Concurrent calls share one attempt; gameplay, reconnect and new admissions pause until release is confirmed.
- On services supporting retryable leave, Room data connection loss does not prevent confirmation. Older services keep the live-data-channel fallback and cannot confirm after that channel is lost.
- A pending leave reports `ROOM_LEAVE_PENDING`; success closes the Room once. Keep the handle and retry leave; an unknown or expired receipt is not a successful leave.


## 0.18.3

- Allow up to 60 seconds for private room creation while preserving other request deadlines.


## 0.18.2

- Code comments, the README and this changelog are now in English; no API or behavior changes.

## 0.18.1

- Fixed the cancel-wait runtime test failing to compile with the NUnit bundled in Unity 2021.3; client runtime behavior is unchanged.

## 0.18.0

- `MatchJoinOptions` for `JoinRankPoolAsync` adds the single-player `RankScore` and the Party `MemberRankScores`; the platform only validates score shape and range, not authenticity.
- When a matched Room is connected but waiting for every member to activate, the Room-entry wait is extended once, boundedly, and the Ticket is renewed, so long waits are not misreported as connection timeouts.

## 0.17.1

- Fixed joining a private Room by Room ID being blocked by public Pool/RankPool modes; closed public matches still reject joining by Room ID.

## 0.17.0

- In WebGL inside the real app, the host is automatically notified of `enterRoom` through the Builda SDK on the first `room_joined`, and of `leaveRoom` on `LeaveAsync`, `RoomClosed`, reconnect
  grace exhaustion, and `CloseAsync`; once per Room, not repeated on reconnect or migration. The editor, Native, and older hosts
  skip it silently, and the game needs no integration. `IHostChatGroupBridge` adds `IsRoomNotificationAvailable` and `NotifyRoomAsync`.
- Added `TakeRoomInviteAsync` and the `RoomInviteResult/RoomInvite/RoomInviter` models: in WebGL inside the real app, reads the Builda App
  Room invitation launch once, and the plugin side makes a best effort to fill in a missing inviter profile; `IHostChatGroupBridge` adds `IsRoomInviteAvailable` and
  `TakeRoomInviteAsync`; `Samples~/CommonRecipes` adds `TakeRoomInviteAndEnterAsync`.
- Private Rooms no longer have a host: added `CreateAndConnectPrivateRoomAsync`, which creates, issues credentials, and enters in one call; removed
  `TransferPrivateRoomOwnerAsync` and `RoomPrivateTransferOwner`, and the server response field `owner_seat` is renamed to `creator_seat`
  (the SDK still reads the old field). `CreateAndEnterPrivateRoomAsync` in `Samples~/CommonRecipes` now delegates to the SDK, and
  `TransferPrivateOwnerAsync` is removed.

## 0.16.1

- Synced the Ticket snapshot dedup fix: compare `ticket_version` first and compare `revision` only within the same `ticket_version`, so a new snapshot after requeue is not blocked by an old one.

## 0.16.0

- Added `WaitAndConnectMatchedRoomAsync`: waits, connects, and after a server requeue automatically returns to waiting on the same Ticket, deriving an idempotency
  sub-key per round, until a Room handle is obtained or `MATCH_TICKET_TERMINAL` is thrown.
- Added `SettleMatchTicketAsync`: settles a possibly still-alive Ticket into an authoritative terminal state; a waiting Ticket is canceled with version races handled, and non-cancelable
  states wait, bounded, for a terminal state; `confirmed` is returned as is.
- `WaitAndConnectAsync` in `Samples~/CommonRecipes` now delegates to the SDK, and `SettleAbandonedTicketAsync` is added.

## 0.15.0

- Added the `ChatMessageReceived` event and the `ChatMessage` model: in WebGL inside the real app, after joining a group, host chat group messages are received through the Builda SDK;
  `SenderId` is the sender's roleId. The subscription exists only while a Room is in a group, and only messages for Rooms in a group are dispatched.

## 0.14.1

- Fixed the CS0136 compile error, present since 0.13.0, caused by the rate-limit branch and the gameplay message branch in `HandleRoomEnvelope` both declaring `message`.

## 0.14.0

- Added `OnlineRoom.JoinChatGroupAsync(teamId)` and `QuitChatGroupAsync()`: in WebGL inside the real app, the host joins/quits the chat group using the
  Room ID through the Builda SDK, and `teamId` is provided by the game; the editor, Native, and the local Mock return `Available=false`.
- `LeaveAsync`, `RoomClosed`, reconnect grace exhaustion, and `CloseAsync` automatically quit the group in the background.

## 0.13.0

- Room network rate-limit control frames now surface `ROOM_BANDWIDTH_LIMIT_EXCEEDED` through `ErrorReceived`, keeping scope, direction, and limit information.

## 0.12.1

- A WSS first-frame auth close on Native and WebGL now returns a refined error code based on the close code, instead of being classified late as `ROOM_JOIN_TIMEOUT`.

## 0.12.0

- The Room transport policy is now the Game-level `room_transport`; new Games default to the Worker Gateway Room WebSocket.
- `webrtc` Games keep the WSS takeover after WebRTC explicitly fails; an older credential without the field continues with WebRTC.

## 0.11.0

- After all bounded WebRTC connection-setup attempts explicitly fail, Native and WebGL automatically switch to a standalone Room WSS with new credentials at a higher
  Presence epoch; control-plane, auth, and business errors never trigger the fallback.
- WSS reuses `CYR1` and the three channel IDs, and sets separate backlog limits for reliable and latest-wins state frames; diagnostics do not expose connection material.

## 0.10.0

- Added the public `RoomJson.Encode` / `RoomJson.Decode<T>` and `RoomMessage.Json<T>()`, unifying Room JSON
  encoding and decoding while keeping raw `byte[]` message support.

## 0.9.4

- Fixed Gateway, Ticket, Room connect and leave, RTT, heartbeat, and reconnect flows hanging forever on Unity WebGL without thread-pool timers because of
  `Task.Delay`, `Task.WhenAny`, or `CancellationTokenSource.CancelAfter`; WebGL now drives waits, cancellation, and stable timeout errors with a real-time wall clock and
  the Unity frame loop.

## 0.9.3

- The mobile ICE cold-start gathering budget on Native and WebGL is raised to 10 seconds; when no usable candidate exists, a Room offer that would certainly fail
  is no longer sent.

## 0.9.2

- Fixed the WebGL bridge implementation not being packaged by Emscripten: `CysjOnlineBridge` is now a `$` library object inside `mergeInto`,
  and the 8 exported functions depend on it explicitly via `__deps`. Previously the WebGL build contained only the exported shells without any WebSocket/WebRTC implementation,
  constructing a Socket threw `CysjOnlineBridge is not defined`, and WebGL multiplayer was completely unusable.
- Fixed WebGL Gateway reconnect always failing: the `onclose` of an old WebSocket no longer reports `gateway_closed` for a connection that has been replaced,
  so the new connection is not judged `GATEWAY_CONNECT_FAILED` before it is established.
- WebGL no longer treats the self-healing WebRTC `disconnected` state as a Room terminal state, consistent with Godot, H5, and Unity native.
- Fixed the test assembly failing to compile: `Cysj.Online.Tests` now uses the TestRunner reference and `precompiledReferences`,
  the native transport assembly adds `InternalsVisibleTo`, and the SDK root is now located from the installed package.

## 0.9.1

- Fixed CS0136 in `OnlineSocket.HandleRoomEnvelope`, where a local variable in the `room_closed` branch shadowed the method-level `message`; 0.9.0 failed to compile in any Unity project.

## 0.9.0

- The Session uses the numeric `OnlineCompatibilityRevision` to express client and Room protocol compatibility, instead of treating the Bundle version as the multiplayer version.

## 0.8.2

- After a control request timeout, a Gateway that still looks OPEN is aborted immediately; read-only and idempotent requests are replayed once, boundedly, with the same payload after re-authentication.
- Admission replays reuse the idempotency key generated the first time, and uncertain write operations return `CONTROL_OUTCOME_UNKNOWN`, avoiding duplicate business changes.

## 0.8.1

- Extended Common Recipes to cover Session, Gateway, Ticket/Party recovery, all public events, long-lived Room switching, and the full exit flow.

## 0.8.0

- Added the Common Recipes Sample covered by a compilable contract, including the three Admissions, public/private Rooms, Party, cancel races, the three channels, network diagnostics, and exit.
- The README adds the unified resource-limit entry for the installed Skill and removes internal platform terms.

## 0.7.0

- `IssueRoomCredentialAsync` now returns a `RoomCredentialReceipt` without connection material or ICE configuration.
- Removed the old Lobby methods, events, and control constants; the public surface now matches the Match/Party/Room product capabilities.

## 0.6.5

- Pool/RankPool activation-wait frames are consumed inside the SDK and no longer leak to the gameplay layer as `opCode=0`.
- DataChannel open timeouts uniformly use `WEBRTC_CHANNEL_TIMEOUT`, clearly distinguished from `ROOM_JOIN_TIMEOUT`.

## 0.6.4

- Room frames, connection failures, and reconnect exhaustion are isolated by the current transport/lineage; old connections and old reconnect tasks no longer clean up or pollute later connections.

## 0.6.3

- Fixed wait methods wrongly returning a waiting-state Ticket after a server requeue raised `ticket_version`; they now keep renewing the same Ticket until RoomReady or an authoritative terminal state.
- Room invitations now carry only the Room ID; added `JoinRoomByIdAsync`, removed the stateful Room Invite API and events, and private Room creation no longer accepts invitation permissions.
- Private Lobby adds invitee rejection `RejectLobbyInviteAsync` and host revocation `RevokeLobbyInviteAsync`, both protected by Lobby version CAS.
- Documented the recovery boundaries for app pause, process termination, and cold-start `MATCH_ROLE_BUSY`; the runtime API is unchanged.

## 0.6.2

- The ICE gathering tolerance limit on Native and WebGL is shortened to 5 seconds, so Room signaling does not start only after the short-lived connection credential expires.

## 0.6.1

- After automatic reconnect grace is exhausted, only `RoomClosed(reason=reconnect_timeout)` is dispatched, the old Room's local state is cleaned up, and the global error is no longer dispatched as well.

## 0.6.0

- Room DataChannels now use the `CYR1` binary frame, and `RoomMessage.Data` uniformly returns `byte[]`.

## 0.5.0

- Room generation switches add `RoomTransferStarted/RoomTransferCompleted`, letting the game pause input while the runtime location switches and get the actual pause in milliseconds.
- The main Unity SDK assembly no longer excludes WebGL; the native WebRTC adapter moves into a separate assembly, and WebGL reuses the same C# API through the built-in `.jslib` bridge.

## 0.4.1

- Matchmaking waits treat `MATCH_TICKET_STALE` caused by a server requeue as recoverable, and immediately resync the latest snapshot with an unversioned get and renew.
- The heartbeat now renews unconditionally by wall clock; Ticket pushes only wake it early and no longer postpone the next heartbeat.
- A failed invitation snapshot restore during Gateway recovery no longer breaks the authenticated session; later pushes realign it.
- Late request-level errors no longer masquerade as global `ErrorReceived` events.
- The local invitation projection is now locked, removing the race between the WebSocket receive thread and the main thread reading and writing concurrently.

## 0.4.0

- Added APIs for listing public Rooms, creating private Rooms, and transferring the private Room owner.
- Pool/RankPool now complete confirmation automatically once the three DataChannels are actually connected; game code no longer needs to Confirm manually.

## 0.3.6

- Added current Party recovery, Party invitation revocation, and `AcceptPartyInviteAsync`; Room invitations add a recoverable subscription and single/full-snapshot events.
- Control requests throw the stable `error_code` first, and accepting or rejecting an invitation immediately updates the full local snapshot.

## 0.3.5

- Added a recoverable Party invitation subscription, the `PartyInviteReceived/PartyInvitesUpdated` events, and a reject API; Gateway reconnect restores
  pending invitations, and accepting an invitation is no longer wrongly rejected because of a Party revision advanced by member heartbeats.

## 0.3.4

- The default Gateway cold-connect budget is raised to 30 seconds, covering the long tail of cold DNS, TLS, and WebSocket handshakes on phones.
- Added `WaitForMatchTicketReadyAsync`, which automatically renews and merges server pushes while waiting for opponents, Formation, and Room cold start.
- `ConnectMatchedRoomAsync` can safely recover from a `room_ready` Ticket or an already authoritatively committed `confirmed` Ticket.
- Late old Ticket snapshots no longer slip past the internal version gate and get dispatched to the game layer.
- When the Gateway briefly disconnects during matchmaking waits or Room reconnect, the SDK by default runs a shared recovery of at most 3 attempts, 5 seconds each; after re-authentication it recovers by the original
  `ticket_id/ticket_version`, never creates a second Ticket, and dispatches `GatewayReconnecting/GatewayReconnected`.
- `ConnectMatchedRoomAsync` recovers from uncertain credential/signaling outcomes; after a lost answer it issues a higher Presence epoch
  instead of reusing old Peer credentials that may already be registered on the platform; a failed first Room connection fully cleans up the local transport before retrying.
- A physical Gateway close no longer wrongly dispatches the Socket `Closed` event; during continuous jitter, Ticket/Confirm queries keep recovering the original authoritative object.
- While the Gateway is online but the platform's internal Match/Room is in a rolling release, error code `2002` no longer ends the original Ticket; the waiter keeps renewing and converging by the authoritative
  `ticket_id/ticket_version`.
- `room_ready` pushes wake the wait flow immediately, so the heartbeat interval no longer adds extra matchmaking completion latency.

## 0.3.3

- Added `GatewayConnectTimeout` with a default of 10 seconds; a Gateway connection timeout throws the stable error code `GATEWAY_TIMEOUT` instead of waiting forever.

## 0.3.2

- `LeaveRoomAsync` waits for the platform to commit the final leave and release the Seat before closing the Peer; a commit timeout throws `TimeoutException`, and an active leave no longer wrongly enters the 60-second disconnect-reconnect grace.

## 0.3.1

- After `ConnectMatchedRoomAsync` establishes the real data connection, the platform confirms automatically, and the user Room `on_join` runs only after the whole group of Tickets is collected.

## 0.3.0

- The local path now uses the open-source Room Mock in the same language, and diagnostics explicitly mark `local_mock_websocket` and `language_mock`.

## 0.2.0

- The local control protocol is unified as `local_room_*`, connecting to the open-source Mock for the current Room language.

## 0.1.0

- First delivery of the Unity UPM client SDK.
- Supports Match, Party, Lobby, Room v5, full Room invitations, and offline-grace reconnect.
- The native Room data plane uses only three Unity WebRTC DataChannels.
- Provides an explicitly isolated local Room transport, and events are uniformly dispatched to the Unity main thread.
