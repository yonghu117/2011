# Changelog

## 0.27.0

- Silence library warnings; export_room! emits Component exports only on wasm32, so native cargo build / cargo test of a Room crate links without a user cfg

## 0.26.2

- Add bounded sorted indexes: `game_data.bounded_index(ns, IndexPolicy { keep, max_entries, period })` with `submit`, `set_score` and `clear` keeps at most `max_entries` members and trims the other end; `bounded_index_limits` reports the platform limit. `sorted_index` is unchanged and kept for existing code. Uses the new `builda:game-data/bounded-index-api@2.0.0` Host import, linked only by Rooms that call it; such Rooms need a platform that provides it.
- `BoundedWrite` also carries `evicted: Vec<String>` (member ids this write pushed out, worst first, at most 100; `trimmed` stays the full count; period-reset drops are not listed) and `cutoff: Option<i64>` (worst score still kept; `None` when the index is empty). A malformed Host result (a rank without retention or above the count, more than 100 evicted ids) leaves the write `outcome_unknown` / `invalid_response`.
- `set_score` always updates an existing member; once the index is full a new member gets in only if it beats the last kept score (otherwise `retained` is false). The `index_members` error now says to remove stale members, and that opening the namespace with `bounded_index` permanently deletes every member beyond `max_entries` on the first write.

## 0.25.2

- Keep the delivered Rust template lock aligned with the Match v2 and Room switching Mock.

## 0.25.1

- Preserve the production config-table BTreeMap fix while integrating automatic Room switching.

## 0.25.0

- Add server-driven room creation and automatic member transfer with trusted origin metadata.

## 0.24.2

- Doc comments and README for Player Data, Game Data and Cloud State are now in English; no API change.

## 0.24.1

- Repeated reads of an unchanged config table cost no copy; ConfigRead::Ready now holds a shared Rc<str>.

## 0.24.0

- Add read-only dynamic config tables through the new builda:game-config@1.0.0 Host import; new Rooms need a Worker that provides it.
- Repeated reads of an unchanged config table cost no copy: the Room passes its known hash and the Host answers `unchanged`.

## 0.23.4

- Explain traffic allowance errors and retire the fresh read recommendation.

## 0.23.3

- Preserve published persistence and error guidance while integrating local resource diagnostics.

## 0.23.2

- Describe saved local Mock data between restarts.

## 0.23.1

- Clarify Game Data error reporting and safe recovery guidance.

## 0.23.0

- Explain Game Data limit errors and report persistent limits separately from timeouts.

## 0.22.6

- Combine public Game Data guidance with local resource diagnostics.

## 0.22.5

- Document game-wide Game Data objects, sorted indexes, and counters.

## 0.22.4

- Clarify Room guidance and streamline local testing delivery.

## 0.22.3

- Add asynchronous target Player Data and scheduling support; refine Room guidance.

## 0.14.11

- Ship updated online resource limits with the Mock and keep the Rust template lockfile compatible; Room APIs and WIT are unchanged.

## 0.14.10

- Code comments, the README and the changelog are now in English; no API or behavior changes.

## 0.14.9

- Room world imports the bit-pattern Cloud State write channel used by TypeScript Rooms; Rust API and behavior are unchanged

## 0.14.8

- docs: rename the package README heading to Player Data (WIT)

## 0.14.7

- docs: developer docs consistently say player data, keeping function names such as cloud_enqueue_state

## 0.14.6

- docs: enqueue means queued; flush waits for applied, meaning the writes have taken effect

## 0.14.5

- docs: enqueue hands writes to the Host for background saving; flush is only for confirming APPLIED

## 0.14.4

- Align the Room payment public surface with the local Mock fake payment/fulfill simulation

## Unreleased

- Add `fulfill`; `cloud_enqueue_state` / flush are forbidden inside payment callbacks; the Guest must not write the `builda.` prefix
- The `do_order` callback only receives `OrderDeliveryResult`; `Allowed` carries the order; Host `completed` maps to `AlreadyDelivered`

## 0.14.3

- Fix mapping of jco ComponentError enum payloads to schema-error

## 0.14.2

- Add CloudStateError and do_order_with_outcome; true only means the order may be fulfilled

## 0.14.1

- Document Cloud State WIT API in README

## 0.14.0

- Narrow doOrder to two interfaces: read-only Query and idempotent Complete; trusted orders only expose order_id and pay_id.
- Clarify that delivered=false is not a cross-Room exclusive claim; game logic must not rely on exactly-once.

## 0.13.0

- Add secure doOrder order fulfillment and trusted product context

## 0.12.0

- Rebind the Fusion Cloud State v1 WIT and the synchronous APPLIED contract

## 0.11.0

- Cloud Data v1 switches to a contract keyed directly by globally unique roleId, removing scope/subjectId.

## 0.10.2

- Tidy the code formatting of the User ID targeted send implementation and sync the delivery fingerprint

## 0.10.1

- Complete the Host capability and compatibility gate for user-targeted sends

## 0.10.0

- Add an API to send binary messages to a specific User ID.

## 0.9.0

- Add a trusted unix_time_millis API that never goes backwards across callbacks and recovery

## 0.8.2

- Local Mock aligns any author-initiated close to the normal ROOM_CLOSED terminal state

## 0.8.1

- README adds a single entry point for runtime, message, log, source package and configuration count limits.

## 0.8.0

- Upgrade the WIT ABI to `cysj:room@0.10.0`; online, `RoomContext::log` is now collected per Room with bounds and supports short-term author queries; exceeding limits only drops logs without affecting the Room.

## 0.7.0

- `broadcast/send` use raw `&[u8]` by default; JSON moves to the explicitly named `broadcast_json/send_json` convenience APIs.

## 0.6.0

- Upgrade the WIT ABI to `cysj:room@0.9.0`; the Room transfer lifecycle is narrowed to `on_checkpoint/on_restore/on_activated`, and `Serialize + Deserialize` Rooms get a full checkpoint by default.

## 0.5.0

- Upgrade the WIT ABI to `cysj:room@0.8.0`; `RoomEntryKind` adds `Private`.
- The Room Host uses `lock_room` and `release_room` to control admission to public Rooms; the Backfill command is no longer provided.

## 0.4.0

- `log` only prints debug output in the local source Mock; the default online Host silently drops it inside the component and no longer calls the platform's internal Host or writes platform logs.
- Upgrade the WIT ABI to `cysj:room@0.7.0`, removing the online Host `log` capability.

## 0.3.0

- Expose an injectable `RoomHost` so the source Mock and the online WIT Host share the same Room API.
- Room source runs locally directly in the Rust Mock, no longer depending on the native Local Runner.

## 0.2.0

- Upgrade the WIT ABI to `cysj:room@0.6.0`.
- `RoomContext` adds `max_players`, frozen by the server Activity.
- Roster supports platform bot seats; bots carry no user identity or client connection.

## 0.1.0

- First internal delivery release.
