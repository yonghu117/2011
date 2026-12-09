# Changelog

## 0.20.0

- Add faction matchmaking with solo players, preserving bounded indexes, online-aligned tick timing, and `run_from_env_blocking` from staging.
- Reuse idempotency receipts across faction admission and reject Party Admission with `LOCAL_PLATFORM_API_NOT_SIMULATED`.
- Track `cysj-room-sdk` 0.27.0.

## 0.19.0

- Track cysj-room-sdk 0.27.0.
- Add `run_from_env_blocking`, so a Room project runs the local Mock from a plain `fn main` without an async runtime dependency.
- No compiler warnings.

## 0.18.4 - 2026-12-01

- Fix: `on_tick(delta_ms)` now matches online timing. `delta_ms` is the whole-millisecond step for `tickRate` and alternates at non-integer rates (60 Hz passes 16, 17, 17 instead of always 16, and the Mock no longer runs slightly fast), each Room's first tick is due one interval after it starts, the sum of `delta_ms` follows real time, missed ticks are made up with the normal step (at most five per Room per pass), and lag beyond about 1 second is skipped.

## 0.18.3 - 2026-12-01

- Track cysj-room-sdk 0.26.2.
- Add: bounded sorted indexes (`bounded_index`) run locally with the online rules: at most the declared number of members, the other end is trimmed, a score equal to the last kept one does not replace it, `keep` and `period` are fixed until `clear`, `maxEntries` above the limit is refused, and `day` / `week` / `month` periods reset on the fixed UTC+8 calendar using the Mock's callback clock. The declaration is saved with the local data.
- Add: `capabilities()` lists `sorted_index_bounded_v1`.
- Add: bounded write results carry `evicted` and `cutoff` as online. A write that pushes members out prints a `game_data_index_members_evicted` warning (once per index per hour of the Mock clock) mirroring the online warn-level `gamedata.index_put` event, and a legacy `set_score` on a namespace with a bounded declaration prints a one-time `game_data_index_mixed_writes` warning. Warnings never change results.
- Add: a list write (`set_score`) whose new member does not beat the last kept score prints a `game_data_index_member_not_retained` warning (once per index per hour), mirroring the online warn-level event.
- Change: the legacy `sorted_index().set_score` refuses a new member with `capacity_exceeded` / `index_members` once the index holds the platform member limit (10,000 by default; online, `bounded_index_limits` applies).
- Change: like online, index writes refuse a member id above 2,048 bytes or a namespace above 128 bytes with `capacity_exceeded` / `effective_limit_exceeded`, and refuse to grow an index above its size limit (64 MiB; each member counts its id bytes plus 8) with `index_bytes`.
- Fix: bounded writes and legacy `sorted_index()` writes of one index share their idempotency receipts, as online and in the TypeScript Mock; reusing one mutation id across them returns `idempotency_mismatch`.

## 0.17.0 - 2026-11-27

- Add: attach `busy_kind` (`ticket` / `room`) and accurate `retry_after_millis` to `MATCH_ROLE_BUSY` and `ROOM_ROLE_BINDING_BUSY`, attach `error_code: "AUTH_REQUIRED"` and `auth_reason` to auth rejections, attach `connection_id` and `trace_id` to `auth` success and error payloads, and add programmatic `MockOptions::faults` (`MockFaultRule`) for deterministic fault-injection testing.

## 0.16.7 - 2026-11-26

- Fix: Game Data calls in a second or later concurrently running Room always settle. Each Room now has its own completion queue (64 notifications, 16 per poll); a full queue now requests a rescan instead of dropping the notification. Game Data stays shared between Rooms.
- Docs: the Room cost charges 128 per JSON value and per object key. Game-minute lifecycle events are not dispatched by this Mock yet.

## 0.16.3 - 2026-11-25

- Fix: Game Data objects now follow the online limits: writes above the stored limit (`objectJsonMaxBytes`, 256 KiB) or the Room cost limit (1 MiB; serialized bytes + 2 per string byte + 128 per JSON value) fail with `capacity_exceeded` the way online does (above the Room cost limit a write is refused when it starts with no reason, an `update` whose result is above it fails as `callback_failed`, and above the stored limit the reason is `object_limit_exceeded`). Each key above half of either hard limit (128 KiB stored JSON or 524,288 Room cost) gets one `game_data_object_large` warning on stderr.

## 0.16.1 - 2026-11-16

- Integrate current local matchmaking and payment behavior with multi-cluster protocol aliases.

## 0.16.0

- An order paid on the Builda local mock payment panel (`Builda.iap.showPayPanel(saleId, ...)`, Builda SDK 0.26.5 or later) is allowed for the current player with `pay_id=saleId`, so the client payment → `do_order` → `fulfill` loop runs locally with real product IDs. Scenario `mock_economy.orders` still take precedence; other undeclared order IDs keep `pay_id=order_id`.
- Fix: completed orders are shared by every Room of the process. Before, each Room kept its own copy, so an order delivered in one Room was delivered again in another live Room, in a later Room without `--data-dir`, or after a restart once another Room had saved its own copy.
- Fix: `do_order` no longer uses the player of an earlier callback. A first-seen order belongs to the client of the running callback, and an order is delivered only while its owner is in that Room; outside client callbacks a first-seen order is attributed only in a one-player Room, otherwise it is rejected with a `room_mock_order_unattributed` warning.
- Scenario `mock_economy.orders` is now read, as documented (it was ignored before).

## 0.15.0

- Run several Rooms at once (default 64, `--max-active-rooms`); each Room runs on its own thread with its own Host, seats, tick and empty-Room reclaim.
- Every callback of a Room now runs on that Room's thread, so Game Data, async tasks, managed queues and order callbacks started in one callback are driven by later ticks even on a multi-threaded Tokio runtime.
- `--online-config builda.online.json` (or `MockOptions::online_config`) reads the project's matchKeys: Room-mode automatic placement, `lock_room`/`release_room` now stop and resume automatic matchmaking, private Rooms, waiting Tickets with heartbeat and cancel, and Pool/RankPool matchmaking: Rooms form from waiting Tickets with exact team sizes, RankPool score windows that widen with wait time and balanced teams, Bot fill after the configured delay, and allMembers Confirm with timeout requeue (local window at most 15 seconds).
- Pool/RankPool Rooms get the formation roster: team IDs are team indexes (`"0"`, `"1"`) like online; Scenario actors and bots only apply to Room-mode and private Rooms.
- Room errors use the online codes; one local identity holds one Seat at a time but may queue while still in a Room, and every Admission gets its own Ticket ID. `MockOptions` gained `online_config` and `max_active_rooms`; build it with `..MockOptions::default()`.
- Without `--online-config` existing single-Room projects keep their behavior, except that a locked Room no longer receives automatic placements.
- A Room closed by its own code, by a runtime failure or by empty-Room reclaim ends only that Room. A Pool/RankPool Room closed before every player arrived answers the waiting joins at once and ends its Tickets as `failed` / `room_lost`.
- As online, a Ticket turns `confirmed` only after the join was answered, so its `confirmed` push reaches a client that already holds the Room handle. After leaving a Room, joining it again with the old Ticket or handle fails with `ROOM_PRESENCE_STALE`; a new Admission is needed.

## 0.14.1

- Track cysj-room-sdk 0.25.1; Preserve the production config-table BTreeMap fix while integrating automatic Room switching.

## 0.14.0

- Track cysj-room-sdk 0.25.0; Add server-driven room creation and automatic member transfer with trusted origin metadata.

## 0.13.2

- Track cysj-room-sdk 0.24.2; Doc comments and README for Player Data, Game Data and Cloud State are now in English; no API change.

## 0.13.1

- Track cysj-room-sdk 0.24.1; Repeated reads of an unchanged config table cost no copy; ConfigRead::Ready now holds a shared Rc<str>.

## 0.13.0

- Track cysj-room-sdk 0.24.0; Add read-only dynamic config tables through the new builda:game-config@1.0.0 Host import; new Rooms need a Worker that provides it.

## 0.12.1

- Track cysj-room-sdk 0.23.4; Explain traffic allowance errors and retire the fresh read recommendation.

## 0.12.0

- Track cysj-room-sdk 0.23.3; Preserve published persistence and error guidance while integrating local resource diagnostics.

## 0.11.1

- Track cysj-room-sdk 0.23.2; Save completed local Game Data, player data, and mock orders between restarts. Failed saves roll back, and order completion and rewards are saved together.

## 0.10.1

- Track cysj-room-sdk 0.23.1; Clarify Game Data error reporting and safe recovery guidance.

## 0.10.0

- Track cysj-room-sdk 0.23.0; Explain Game Data limit errors and report persistent limits separately from timeouts.

## 0.9.5

- Track cysj-room-sdk 0.22.5; Document game-wide Game Data objects, sorted indexes, and counters.

## 0.9.4

- Track cysj-room-sdk 0.22.4; Clarify Room guidance and streamline local testing delivery.

## 0.9.3

- Track cysj-room-sdk 0.22.3; Add asynchronous target Player Data and scheduling support; refine Room guidance.

## 0.6.1

- Add nonfatal resource warnings and persistent AI-readable health diagnostics; use exact byte/count limits and 25% time-window headroom.

- Track cysj-room-sdk 0.14.11; Refresh the local Mock dependency for nonfatal resource diagnostics; Room runtime API is unchanged.

## 0.5.19

- Track cysj-room-sdk 0.14.11; Ship updated online resource limits with the Mock and keep the Rust template lockfile compatible; Room APIs and WIT are unchanged.

## 0.5.18

- Track cysj-room-sdk 0.14.10; code comments, the README and the changelog are now in English; no API or behavior changes.

## 0.5.17

- Track cysj-room-sdk 0.14.9; Room world imports the bit-pattern Cloud State write channel used by TypeScript Rooms; Rust API and behavior are unchanged

## 0.5.16

- Track cysj-room-sdk 0.14.8; docs: package README title changed to Player Data (WIT)

## 0.5.15

- Track cysj-room-sdk 0.14.7; docs: developer docs consistently say player data, keeping function names such as cloud_enqueue_state

## 0.5.14

- Track cysj-room-sdk 0.14.6; docs: enqueue means queued, flush waits until applied takes effect

## 0.5.13

- Track cysj-room-sdk 0.14.5; docs: enqueue hands data to the Host for background saving, and flush is only used to confirm APPLIED

## 0.5.12

- Track cysj-room-sdk 0.14.4; align the Room payment public surface with the local Mock fake payment/fulfill simulation

## Unreleased

- Add in-process fake order delivery and `fulfill` buffering on MockHost for local closed-loop checks.
- Drive `drive_order_callbacks` on tick and after room messages.

## 0.5.11

- Track cysj-room-sdk 0.14.3; fix jco ComponentError enum payload mapping to schema-error

## 0.5.10

- Track cysj-room-sdk 0.14.2; add CloudStateError and do_order_with_outcome; true only means items may be granted

## 0.5.9

- Track cysj-room-sdk 0.14.1; Document Cloud State WIT API in README

## 0.5.8

- Track cysj-room-sdk 0.14.0; sync the two doOrder interfaces and the minimal trusted order fields.

## 0.5.7

- Track cysj-room-sdk 0.13.0; add secure doOrder order delivery and trusted product context

## 0.5.6

- Track cysj-room-sdk 0.12.0; rebind the Fusion Cloud State v1 WIT and the synchronous APPLIED contract

## 0.5.5

- Track cysj-room-sdk 0.11.0; Cloud Data v1 switches to a contract keyed directly by the globally unique roleId, removing scope/subjectId.

## 0.5.4

- Track cysj-room-sdk 0.10.2; tidy the code formatting of the User ID targeted-send implementation and sync the delivery fingerprint

## 0.5.3

- Track cysj-room-sdk 0.10.1; complete the Host capability for targeted sends to users and the compatibility gate

## 0.5.2

- Track cysj-room-sdk 0.10.0; add an API for sending binary messages targeted by User ID.

## 0.5.1

- Track cysj-room-sdk 0.9.0; add a trusted unix_time_millis API that never goes backwards across callbacks and recovery

## 0.5.0

- Create the Room only on the first local Admission, and automatically reclaim empty Rooms after the Ticket, reconnect, and empty-Room grace periods end.
- A single process keeps at most one concurrent Room and supports up to 1000 sequential Room generations.

## 0.4.3

- Track cysj-room-sdk 0.8.2; the local Mock aligns any author-initiated close to the ROOM_CLOSED normal terminal state

## 0.4.2

- Pin `cysj-room-sdk` 0.8.1 in the package, keeping the Mock consistent with the delivered Room SDK version.

## 0.4.1

- Local `log` now matches online at 2 KiB per entry, 20 entries per Room per second, and 16 KiB of body text, avoiding passing locally but being truncated online.

## 0.4.0

- The local Room WebSocket tunnel now carries complete `CYR1` frames via `frame_base64`.
- Room handlers, broadcasts, and targeted sends keep opaque bytes end to end and no longer parse gameplay payloads.

## 0.3.0

- The user Room's `log` is only output by the local Mock, uniformly limited to 4 KiB per entry, 20 entries per Room per second, and 64 KiB.
- Local logs normalize levels and use stable `operation/error_code/room_id/room_log_message` fields.

## 0.2.0

- Complete the local authentication, Ticket Assignment, and confirmation flow shared by the three client SDKs.
- Decode the client binary JSON envelope so the public send entry points of H5, Godot, and Unity can all drive Room messages directly.

## 0.1.0

- First open-source Rust Room Mock, executing user Room source directly.
- Provides a single Room, synthetic identities, Scenario, state, messages, tick, and loopback WebSocket integration testing.
