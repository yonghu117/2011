# Builda Online Rust Room Mock

This is an MIT-licensed open-source, single-process local Mock that runs a local Room directory with several concurrent Rooms. It is a development dependency of a Rust Room project, and a thin `local` binary inside the project registers the Room type:

```rust
fn main() -> Result<(), String> {
    cysj_room_mock::run_from_env_blocking::<my_room::GameRoom>()
}
```

The Mock brings its own runtime, so the Room project adds no async runtime dependency: under the non-default
`local-mock` feature it declares only the optional `cysj-room-mock` path dependency (`local-mock = ["dep:cysj-room-mock"]`).
Programs that already run inside an async runtime may `await` `cysj_room_mock::run_from_env::<GameRoom>()` instead.

Then run:

```bash
cargo run --features local-mock --bin local -- --scenario builda.room.local.json --online-config builda.online.json
```

Arguments: `--scenario <file>`, `--online-config <builda.online.json>`, `--max-active-rooms <1..256>` (default 64), `--data-dir <directory>`, `--bind <loopback address>`.

The Mock provides synthetic players, Room lifecycle, state, messages, tick, and a loopback WebSocket. It contains no production service logic, and does not simulate the online matchmaking algorithm, Party, invites, real authentication, WebRTC/TURN, distributed recovery, capacity, or security isolation.
It executes Room source with the permissions of the current operating-system user, so only run your own or reviewed code; the local Mock is not a sandbox for untrusted code.

## Rooms, matchKeys and Admission

The Mock keeps a local Room directory. Several Rooms can run at the same time (default 64, `--max-active-rooms <n>` from 1 to 256). Each Room runs on its own thread with its own Host, state, Seats, tick and empty-Room reclaim; every callback of a Room runs on that thread, so Game Data, async tasks, managed queues and order callbacks stay per Room even on a multi-threaded Tokio runtime. One local identity holds at most one Seat at a time, but it may queue while still in a Room: Room-mode Tickets are placed only after the old Room is left, Pool/RankPool Tickets can reach RoomReady meanwhile, and entering the new Room before leaving the old one fails with `ROOM_ROLE_BINDING_BUSY`. Every Admission gets its own Ticket ID.

Game Data is shared by every Room of the Mock process, as game-level data is online: objects, counters and sorted indexes written in one Room are visible to the others. Each Room still settles only its own calls: completions are delivered to the Room that started the operation, with the 64-notification queue, 16 events per poll and rescan kept per Room, so concurrent Rooms never take each other's results. When a Room ends, its unfinished Game Data operations end with it; written data stays.

Game minute periodic events (`configure_game_lifecycle`) are not dispatched by the Rust Mock yet: handlers registered there never run locally. Keep the business logic in a function the handler calls and test that function directly; verify the scheduled dispatch online. The TypeScript Mock dispatches these events locally.

Pass the project config to get per-matchKey behavior:

```bash
cargo run --features local-mock --bin local -- --scenario builda.room.local.json --online-config builda.online.json
```

Programmatic callers set `MockOptions { online_config: Some(path), ..MockOptions::default() }`.

With `--online-config`, every request must name a declared `matchKey`, and the request type must match its `mode`:

- Room mode: automatic matchmaking fills the fullest released public Room of the same `matchKey`, then creates one when `createPublicRoom` allows it; otherwise the Ticket stays `waiting` (heartbeat and cancel work, 120-second local deadline) and is placed when a Room releases or frees a Seat. `lock_room()`/`release_room()` stop or resume automatic matchmaking into the Room.
- Private Rooms: create-and-enter works when `privateRoomsEnabled` is true; other players enter with the shared Room ID, and private Rooms never receive automatic matchmaking.
- Pool/RankPool: waiting Tickets of the same `matchKey` form a Room once `teamCount × teamSize` players are available, oldest first. RankPool takes `rank_score` (default 0), only groups scores within the current `expansionStages` window (it widens with the oldest wait) and balances team averages. With `botPolicy.enabled`, Bots fill the Room after `defaultFillAfterSeconds` within `minimumHumanPlayers` and `maximumBotRatio`. The roster comes from this formation: team IDs are team indexes (`"0"`, `"1"`, ...) like online, and Bots are roster seats without a user. Scenario actors and bots only apply to Room-mode and private Rooms.
- Confirm (allMembers): a player who enters a formed Room is `connected_pending` and receives `match_connection_pending`; the Room sees no `onJoin` and the join does not complete until every human has arrived, then all of them join at once. If the deadline passes first, absent players' Tickets end as `confirm_timeout`, arrived players go back to `waiting` with their original queue age (a new round), and the Room is discarded. The local deadline is `min(confirmTimeoutSeconds, 15 s)` because client SDKs wait at most 20 seconds for a local join.
- Waiting Tickets end as `timeout` after the matchmaking deadline (30 minutes by default). This local Mock does not simulate Party Tickets (`party_id`, `member_rank_scores`, or faction Party maps) and returns `LOCAL_PLATFORM_API_NOT_SIMULATED`; online Party admission is a separate supported capability.
- Errors use the online codes, for example `ROOM_FULL`, `ROOM_NOT_FOUND`, `ROOM_ROLE_BINDING_BUSY`, `ROOM_ADMISSION_MODE_FORBIDDEN`, `MATCH_ACTIVITY_NOT_FOUND`, `MATCH_TICKET_STALE`.

Without `--online-config`, any `matchKey` maps to one Room-mode policy built from the Scenario (`max_players`), so existing single-Room tests keep working. Room IDs are opaque: the first Room keeps the Scenario `room_id`, concurrent Rooms get a suffixed ID. Scenario Bots count toward every Room's capacity.

`GET /health` lists `rooms` with each Room's ID, matchKey, access kind, admission state and occupancy; `/config` lists the loaded `match_keys`.

## Player data and payment fulfillment

This Mock provides local fake orders and a `fulfill` item-write buffer, so `do_order` / `fulfill` can be tested locally.
This is not production storage, real ext-pay, slot reservation, or security isolation; final online verification must still be done in the official Host / App.

- `do_order` yields an `OrderDeliveryResult` on a later tick (`drive_order_callbacks`); inside the `Allowed` callback use only `fulfill`.
- Calling again with the same `order_id` yields `AlreadyDelivered` and never grants items twice.
- An order paid on the Builda local mock payment panel (`Builda.iap.showPayPanel(saleId, { grantBy: "room" })`, requires Builda SDK 0.26.5 or later) is allowed for the current player with `pay_id=saleId`, so the full loop of client payment → `do_order` → `fulfill` runs locally with your real product IDs. Keep treating `order_id` as opaque in game code. Scenario `mock_economy.orders` entries take precedence; any other undeclared `order_id` of the current player defaults to `pay_id=order_id`.
- Orders follow online ownership: a first-seen order belongs to the client whose callback calls `do_order` (message, join, reconnect, leave, disconnect), and an order is delivered only while its owner holds a Seat in that Room or is that client. Outside client callbacks (`on_tick`, async work) a first-seen order can be attributed only in a one-player Room; otherwise it is `rejected` with a `room_mock_order_unattributed` warning, so call `do_order` from the message handler that received the `orderId`. Completed orders are shared by every Room of the Mock process, so replaying an order in another Room gives `already_delivered`.
- Guests must not write keys with the `builda.` prefix.
- The TypeScript Mock remains the reference for the full flush/read path of regular cloud variables; locally, Rust mainly closes the loop through `fulfill` in the payment window.

## Tick timing

Each Room runs `on_tick(delta_ms)` on the same schedule as online: `delta_ms` is the whole-millisecond step for the configured `tickRate` and
alternates at non-integer rates (60 Hz passes 16, 17, 17, ... and adds up to exactly 1000 per second), the first tick is due one interval after the
Room starts, and the sum of `delta_ms` follows real time. When the Mock falls behind, missed ticks are made up with the normal step, at most five per
Room per pass, so `on_tick` can run up to roughly twice the nominal number of times within one second; lag beyond about 1 second is skipped. The Mock
does not simulate CPU throttling, so it never skips ticks for a slow callback; online, a Room whose own callbacks exceed their CPU budget skips ticks
instead of catching up. Online, time while a Room is paused, migrated or recovered is not made up either. Catch-up ticks count against the per-second
output limits, so keep per-tick output well under them. The builda-online Skill's Room development guide (Tick Timing) is the full reference.

## Local resource warnings

Resource observations are enabled by default in `warn` mode. Host command counts, callback output bytes, complete frame size, and serialized checkpoint bytes use the public limits. Host output per second and 1s/5s user/room traffic windows have 25% local headroom. Broadcast traffic counts actual recipients. Exceeding these thresholds records a warning; it does not close the Room, discard gameplay commands, or drop gameplay traffic.

Read `GET /health` after every test: `resource_diagnostics.has_warnings` and `warnings` contain each resource, observation count, peak, online limit, and local warning threshold. JSON warnings also appear on stderr with operation `room_mock_resource_warning`, at most once per resource/window per second. Reports persist across Room generations; after fixing an issue, restart and rerun for a fresh report. AI acceptance must inspect this report instead of waiting for a popup or crash. `/config` exposes `resource_policy: "warn"` and `timed_quota_headroom: 1.25`.

Active Rooms run a checkpoint measurement every five seconds. This does not persist or restore state; attempted gameplay Host commands from that probe are ignored and warned. CPU/fuel and WASM memory are not simulated. Existing log truncation/rate limiting, malformed-protocol rejection, and the separate 16 MiB local transport safety ceiling remain. Arbitrary user-code exceptions, infinite loops, or OS memory exhaustion are outside this warning policy. Passing locally is not proof of online capacity.

## Target Player Data

The local Mock supports the new same-game target Player Data API, typed CloudValue reads,
tombstone revisions, conditional Set/Delete/Keep and synchronous close admission.
It does not validate real accounts, permissions, production capacity, durable unknown-write
recovery or live sharing between Mock processes. Unknown writes require the online runtime for acceptance.

## Saved local data

The local binary saves completed Game Data writes, player data and completed mock orders under `.builda-online/mock-data/rust` in the current working directory. Restart from the same directory to continue. Data is tied to the Scenario game ID; use `--data-dir <directory>` to choose a separate directory for another game. Stop the Mock before deleting the directory to start over. Keep it out of version control and use one Mock process per directory.

Connections, Room state, pending writes and recovery handles are not restored. After restart, retries of old Game Data IDs may return `idempotency_expired` instead of replaying their old results. The TypeScript Mock uses a separate local data file. This convenience does not simulate production durability or prove recovery after interruption.

The programmatic `run(options)` entry stays in-memory; the local binary above uses `run_from_env`, which enables saved data.

## Sorted index limits

Sorted indexes follow the same per-index member limit as the platform default (10,000 in the Mock; online, the value reported by `bounded_index_limits` applies). The legacy `sorted_index().set_score` write refuses a new member once the index is full with `capacity_exceeded` / `index_members`; it never trims. Bounded indexes (`bounded_index`) behave as online: at most `max_entries` members, the other end is trimmed, a score equal to the last kept one does not replace it, `keep` and `period` are fixed until `clear`, and `day` / `week` / `month` periods reset on the fixed UTC+8 calendar using the Mock's callback clock. The declaration is saved with the local data. Write results carry `evicted` and `cutoff` as online. A write that pushes members out prints a `game_data_index_members_evicted` warning and a list write whose new member does not get in prints `game_data_index_member_not_retained` (each once per index per hour of the Mock clock), and a legacy `set_score` on a namespace with a bounded declaration prints a one-time `game_data_index_mixed_writes` warning; warnings never change results. Index writes also follow the platform's other index limits: a member id above 2,048 bytes or a namespace above 128 bytes is refused with `capacity_exceeded` / `effective_limit_exceeded`, and a write that would grow an index above 64 MiB (each member counts its id bytes plus 8) with `index_bytes`.

## Game Data object limits

Game Data objects follow the online limits: the stored limit `objectJsonMaxBytes` (256 KiB of serialized JSON, also returned by `capabilities()`) and the Room cost limit of 1 MiB (serialized bytes + 2 per byte inside strings + 128 per JSON value and per object key, that is for every string token, object and array, and each number, boolean or null). As online, a write above the cost limit is refused when it starts with `capacity_exceeded` and no reason, an `update` whose result is above it fails as `callback_failed`, and a write above the stored limit fails with `capacity_exceeded` / `object_limit_exceeded`. Each key above half of either hard limit (128 KiB stored JSON or 524,288 Room cost) prints one `game_data_object_large` warning; split such objects into one object per entity as described in the builda-online Skill's Game Data guide. The recommended design target stays well below that: under 32 KiB per object.

### Named faction matching

`schemaVersion: 4` configurations may declare named `factions: [{id, size}]` for public Pool/RankPool.
Each player joins individually with one `faction_id`; Tickets retain the selected faction, exact per-faction capacity
and named roster Team IDs through Confirm and requeue. Rank windows never move a player to another faction; enabled
Bots fill only the remaining faction seats. As online, the same idempotency key with a different faction returns
`MATCH_IDEMPOTENCY_CONFLICT`, and a new key while a Ticket is active returns `MATCH_ROLE_BUSY`.
This local Mock does not simulate Party admission, including Party faction maps, and returns `LOCAL_PLATFORM_API_NOT_SIMULATED`. Online Party faction admission is supported when the `matchKey` declares its Party keys and faction policy; use online validation for that behavior.
Room-mode, private-Room and Room-transfer faction targets are unsupported. See the bundled matchmaking guide for the complete configuration.
