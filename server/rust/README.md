# `cysj-room-sdk`

This is the Rust Room SDK delivered to Builda Online users. Users write server-authoritative Room logic with it, which is finally compiled into a
`wasm32-wasip2` WebAssembly Component and loaded under control of the Builda Online platform.

An online Room module is not a standalone server process: do not listen on ports in Room game code, and it cannot directly access the network, files, databases, environment variables, user
systems or payment systems. Matchmaking, authentication, connections, scheduling, resource limits and deployment are all handled by the platform.

This crate is used as a local dependency at the fixed version in the delivery manifest, keeps `publish = false`, and must not be published to a public registry.
The crate ships the WIT ABI matching the SDK version, so users do not need to read `server/`.
`RoomContext.max_players` is the Room's maximum player count frozen by the Activity; `roster` is the current startup Roster; the two
can differ with later joins in Room mode and private Room invites.

## Create a Room project

Start from the manifest below. The project must output a `cdylib`, be a `[workspace]` root with a committed `Cargo.lock`, and depend on the
SDK installed by the Online installer (`server/rust` in the game project; adjust the relative path to where your Room crate lives). The full
layout rules, including the local Mock dependency, are in the Online Skill reference `deployment.md` ("Rust Room project layout").

```toml
[package]
name = "my-game-room"
edition = "2024"
version = "0.1.0"

[lib]
crate-type = ["cdylib", "rlib"]

[workspace]

[features]
local-mock = ["dep:cysj-room-mock"]

[dependencies]
cysj-room-sdk = { path = "../../server/rust" }
cysj-room-mock = { path = "../../server/mock/rust", optional = true }
serde = { version = "1.0.228", features = ["derive"] }
serde_json = "1.0.149"
```

Once the SDK is released for production, just replace the path dependency with the fixed-version dependency provided by the platform; do not copy the SDK source into
the Room project to modify it.

## Minimal structure

The Room type implements `Room` and `Default`, and calls `export_room!` once at the crate root:

```rust
use cysj_room_sdk::{DisposeReason, Room, RoomClient, RoomContext, RoomMessage};
use serde::{Deserialize, Serialize};

#[derive(Default, Deserialize, Serialize)]
struct GameRoom {
    tick: u64,
}

impl Room for GameRoom {
    /// Initialize the full authoritative state when the Room is created.
    fn on_create(&mut self, context: &mut RoomContext) {
        context.set_state(self).expect("Room state must be serializable");
    }

    /// Update authoritative state when a player joins.
    fn on_join(&mut self, _context: &mut RoomContext, _client: RoomClient) {}

    /// Clean up authoritative state when a player finally leaves.
    fn on_leave(&mut self, _context: &mut RoomContext, _client: RoomClient, _reason: &str) {}

    /// Handle input or intents sent by the client.
    fn on_message(&mut self, _context: &mut RoomContext, _message: RoomMessage) {}

    /// Advance the simulation at the fixed rate configured by the Match Activity.
    fn on_tick(&mut self, context: &mut RoomContext, _delta_ms: u32) {
        self.tick += 1;
        context
            .patch_state(&serde_json::json!({ "tick": self.tick }))
            .expect("state patch must be serializable");
    }

    /// Release game state before the Room stops.
    fn on_dispose(&mut self, _context: &mut RoomContext, _reason: DisposeReason) {}
}

cysj_room_sdk::export_room!(GameRoom);
```

`Room` requires `Serialize + DeserializeOwned`; by default the SDK saves the full Room as a JSON checkpoint and restores it at the new run location.
All mutable state that affects gameplay continuity must live in the Room type; ordinary Rooms do not need to implement transfer callbacks. Only override
`on_checkpoint/on_restore/on_activated` when upgrading the state format or when derived objects must be rebuilt after restore. `on_checkpoint` must not send messages
or modify Host state; run location selection, route switching and client reconnect are handled by the platform.

## Local preflight and release

Run the same Room type with the MIT-licensed open-source `cysj-room-mock` from the delivery package:

```bash
cargo run --features local-mock --bin local -- --scenario builda.room.local.json
```

The Mock runs a local Room directory with several concurrent Rooms (default 64, `--max-active-rooms`), synthetic players, lifecycle, state, messages and a loopback WebSocket. It contains no production service logic,
and does not simulate the matchmaking algorithm, Party, invites, WebRTC/TURN, distributed recovery, capacity or security isolation.

Install the target and run the local preflight:

```powershell
rustup target add wasm32-wasip2
cargo build --target wasm32-wasip2 --release
```

Online release does not upload `target/wasm32-wasip2/release/<crate_name>.wasm`. Use the deploy client that the Builda Online Skill installs into
`.builda-online/bin/` to package the Workspace source with `Cargo.lock`; the platform's online build generates the Room Artifact with the
fixed SDK and an offline toolchain. After a successful build, enable it through a new Match Activity revision;
the build itself does not automatically affect active queues.

For the source package format, allowed dependencies and security limits, read the installed
`.agents/skills/builda-online/references/deployment.md` and `references/resource-limits.md`.

## Public capabilities

- `RoomContext::broadcast` / `RoomClient::send`: reliable gameplay messages.
- `broadcast_on` / `send_on`: explicitly choose a Builda Online CYSJ technical channel.
- `RoomContext::send_to_user` / `send_to_user_on`: send a message to the current active connection of a stable `user_id`; after a reconnect the platform resolves the new Session automatically.
- `send_to_user_json` / `send_to_user_json_on`: convenience JSON messages targeted by User ID.
- `set_state` / `patch_state`: full state and state patches.
- `lock_room` / `release_room`: let the public Room control whether it accepts new match and invite Seats.
- `RoomMessage::json`: parse a client JSON payload into a strong type.
- `log`: write bounded Room logs that are visible locally and briefly queryable online. Online, each Room allows at most 2048 bytes per entry, at most
  20 entries and 16 KiB of text per second, and a 256 KiB in-memory buffer; anything over the limit is dropped and counted without affecting the Room. Query them by Room ID with the separate
  Builda Online Diagnostics Skill; they are kept for at most 7 days.
- `disconnect`: request that the Room be closed.
- `random_u64`: a random sequence supplied by the trusted host that migrates with the Room snapshot.
- `unix_time_millis`: returns the UTC Unix milliseconds `i64` sampled by the trusted host; it is fixed within one lifecycle callback and, for the same Room, never goes backwards across callbacks,
  migration or failure recovery, which suits event times and absolute deadlines. Gameplay still advances with `on_tick(delta_ms)`; do not use it for physics simulation,
  unique IDs or replayable random results.
- `do_order(order_id, callback)`: verify an order the player has already paid for. The callback only receives an `OrderDeliveryResult`;
  `Allowed(order)` carries the trusted `order_id + pay_id` and only means the items may be delivered, not that the order is Complete.
  The other final states are `Rejected` / `AlreadyDelivered` / `ManualReview` / `Unavailable` / `Expired`.
  Call `fulfill(&[CloudWriteRequestV1 { ... }])` to write the items only inside `Allowed`. Do not read or write cloud variables starting with
  `builda.`, and do not call `cloud_enqueue_state` or flush inside the callback. The platform reserves the order to deduplicate across Rooms.
  `AlreadyDelivered` means the items were already delivered. The platform marks delivery idempotently only after all of these writes are `APPLIED`; without APPLIED
  the order is not Complete, and the same `order_id` can be passed to `do_order` again to redeliver. The local source Mock provides in-process fake orders and `fulfill` (see the Mock README); the online Host path may still return
  `CapabilityUnavailable`.
- **Player Data (WIT)**: call
  `cloud_enqueue_state`, `cloud_read_current`, `cloud_read_many_current`, `cloud_flush_barrier`,
  `cloud_poll_flush`, `cloud_get_snapshot` and `cloud_poll_snapshot` through `cysj_room_sdk::cloud_data_bindings::builda::cloud::cloud_state_api`. `role_id` must be the
  `client.user_id` of the player who sent the current message; do not trust the client payload. A successful `cloud_enqueue_state` means the write is queued; to confirm the batch has taken effect, call `cloud_flush_barrier` and poll in `on_tick` until `applied`. Existing snapshots are not refreshed automatically. For enqueue failure codes see `CloudStateError` (`schema-error`, `guest-abi` and so on);
  online, jco wraps WIT enum errors in a `ComponentError` with `payload.tag`, so use
  `CloudStateError::from_enqueue_error(...)` or match `EnqueueErrorV1` directly instead of
  building codes yourself with `CloudStateError::from_code(format!(...))`. The TypeScript local Mock can simulate Player Data; the Rust local Mock focuses on `fulfill`. Online may still return `CapabilityUnavailable` for capabilities that are not wired up.
- `RoomSnapshot::json` / `decode_json`: migration snapshots with a schema version.

Lifecycle functions must stay synchronous; do not perform blocking IO, unbounded loops or long computations. For full API semantics, read the public
Rust types of this crate and the installed `.agents/skills/builda-online/references/development-guide.md`.

When gameplay produces a final settlement and the Room will not be reused, broadcast the settlement and save the final state first; clients leave on their own as soon as they receive the settlement, and the Room
calls `context.disconnect("game_completed")` on a later tick after every human's final `on_leave`, keeping a tick-based
bounded timeout as a fallback. Only changing the business phase to `finished` does not close the platform Room or free capacity.

## Async Player Data for target players

Async Player Data for targets in the same Room, another Room or offline is new; the older in-Room API remains.
TypeScript: `Room.playerData.openAsync(roleId)`, then call the target's `getAsync`, `updateAsync` and `closeAsync`;
Rust: `context.player_data().open_async(role_id, options)`, then call `get_async`, `update_async` and `close_async`.
Values reuse CloudValue (Rust alias `PlayerDataValue`); a TypeScript int64 uses bigint.
An authoritative single-key read keeps the tombstone revision, Set/Delete use a CAS on the revision read, and Keep does not write. The callback must be synchronous, pure and fast.
The new entry point does not flush implicitly and is not guaranteed to see dirty values the old cache has not committed; a commit race may return `busy`.

Calling Close blocks new operations at once, and sent writes are not undone; `closed` does not mean every write succeeded, and `pending` lists the original requests and any available recovery material.
Never treat `outcome_unknown` as a failure and redo the work: attach to the original request with the Room-level `resumeAsync` / `resume_async`, which does not rerun the callback.
Recovery material is opaque, cannot be serialized and cannot cross Rooms; releasing it does not cancel the remote write. The total deadline defaults to 5 seconds and accepts 1–30000 milliseconds.
The new capability uses `PlayerDataError<T>` and separate typed recovery handles, and does not change the older CloudStateError.
For full usage in your language, see `references/room-player-data.md` installed with the Skill and the Room examples.

## Game Data

`context.game_data()` provides game-wide objects, sorted indexes and counters shared by Rooms. Use the namespace methods `objects`, `bounded_index` and `counters`; synchronous calls return an `Operation`, while `*_async` calls run in a managed task. Read the installed `.agents/skills/builda-online/references/room-game-data.md` for examples, conditional updates, bounded batch reads and recovery of unknown writes.

Open sorted indexes with `bounded_index(ns, IndexPolicy { keep, max_entries, period })`: `submit` keeps a member's best score and `set_score` always updates an existing member; once the index is full, a new member gets in only if its score beats the last kept one (otherwise `retained` is false) and the other end is trimmed instead of refusing the write. Writes return `BoundedWrite` (with `evicted`, the pushed-out members worst first and at most 100, and `cutoff`, the worst kept score) and `clear` returns `IndexCleared`. `rank` and `range` count from the kept end when the order is `None`. `sorted_index(ns)` remains for existing code only: it refuses new members once the index is full (`capacity_exceeded` / `index_members`). On a platform without bounded indexes the writes and `bounded_index_limits` fail with `unsupported_capability`. A Room links the bounded index import only when it uses these calls.

Object reads may be cached; use conditional updates rather than an unconditional read-then-write. The local Mock can save data between restarts, but cannot prove online durability. Message queues are paused: handle `unsupported_capability` / `game_data_message_queue_disabled` without retrying.

For a developer-facing error, include `code`, `reason`, and `retry_after_ms` when present, along with `message()` or `Display`; branch on `code` / `reason`, not the text. A limit that remains after retries can report `rate_limited` instead of the earlier `timeout`. When a write has `outcome_unknown`, resume using its recovery handle if present; otherwise stop automatic retries and report the unknown result. Do not repeat the business write as a new operation.

## Asynchronous scheduling

New game builds can resume ready Player Data waits between gameplay
ticks. The gameplay tick frequency and synchronous lifecycle hooks keep their
existing behavior. Await syntax does not change; rebuild and publish the game to
use the new scheduling support. Review logic that assumes an await continuation
can only execute during a tick. Closing or restoring a Room discards old local
tasks; recovery of an unknown write still uses its original recovery handle.
Legacy local hosts retain their original timing and cannot prove online scheduling.

## Automatic room switching

The server can create a new room and transfer selected current members. Client SDKs automate connection and cleanup; game callbacks observe progress. See the [standard lobby/portal/match flow](ROOM_SWITCHING.md).
