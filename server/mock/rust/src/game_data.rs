//! Local Game Data store for the Rust Room Mock. Not production durability or recovery.

use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use std::path::PathBuf;
use serde::{Deserialize, Serialize};

use cysj_room_sdk::{
    HostIndexOperation, HostIndexPoll, HostIndexValue, HostIndexWriteMode, IndexKeep, IndexPeriod, IndexPolicy,
};
use cysj_room_sdk::{
    Capabilities, GameDataLimits, HostBatchItem, HostCounter, HostFailure, HostFound, HostOperation, HostPoll,
    HostProposal, HostProposeError, HostQueueMessage, HostStartError, HostValue, RemoveResult, ResultKind,
    WriteResult, HostDispatchedMessage, HostQueueDispatchHandle, HostQueueRegistration,
    HostQueueSyncError,
};

#[derive(Clone, Serialize, Deserialize)]
struct ObjectRecord {
    value_json: Vec<u8>,
    revision: String,
    state_token: String,
    removed: bool,
}

#[derive(Clone, Serialize, Deserialize)]
struct CounterRecord {
    value: i64,
    revision: String,
    state_token: String,
    removed: bool,
}

struct QueueRecord {
    message_id: String,
    payload_json: Vec<u8>,
    receipt: String,
    expires_at: u64,
    visible_until_millis: i64,
    managed_receipt: Option<u64>,
}

enum Stored {
    Terminal(HostPoll),
    Update {
        request_ns: String,
        request_key: String,
        read_generation: u64,
        attempts: u8,
        proposed: Option<u64>,
        read: HostFound,
        terminal: Option<HostPoll>,
    },
}

#[derive(Clone)]
struct Receipt {
    id: String,
    issued: u64,
    request: HostOperation,
    result: HostPoll,
}

#[derive(Default, Clone)]
struct ReplayState {
    receipts: VecDeque<Receipt>,
    watermark: Option<u64>,
}

#[derive(Clone)]
struct Recovery {
    request: HostOperation,
    kind: ResultKind,
    expires: u64,
}

/// Declaration of a bounded index. Absent for an index only written through the legacy path.
#[derive(Clone, Serialize, Deserialize)]
struct IndexMeta {
    decl: String,
    period: String,
    /// End of the stored period in Unix ms; reads see an empty index from then on.
    period_end: Option<i64>,
}

#[derive(Clone)]
struct IndexReceipt {
    id: String,
    issued: u64,
    request: HostIndexOperation,
    result: HostIndexPoll,
}

#[derive(Default, Clone)]
struct IndexReplay {
    receipts: VecDeque<IndexReceipt>,
    watermark: Option<u64>,
}

#[derive(Clone)]
struct IndexRecovery {
    request: HostIndexOperation,
    expires: u64,
}

/// Default platform limit of members in one sorted index, and of `max_entries` of a bounded index.
pub const INDEX_MEMBERS_MAX: u32 = 10_000;

/// Platform limits of one index write: bytes of a member id and of a namespace.
pub const INDEX_MEMBER_ID_MAX_BYTES: usize = 2048;
pub const INDEX_NAMESPACE_MAX_BYTES: usize = 128;

/// Default platform size limit of one index: each member counts its id bytes plus 8.
pub const INDEX_MAX_BYTES: u64 = 64 * 1024 * 1024;

/// Like online: a member id or namespace above its byte limit is refused before anything else is checked.
fn index_ids_too_long(ns: &str, member_id: &str) -> bool {
    member_id.len() > INDEX_MEMBER_ID_MAX_BYTES || ns.len() > INDEX_NAMESPACE_MAX_BYTES
}

/// Period of a bounded index on the fixed UTC+8 calendar (no daylight saving): a day starts at 00:00,
/// a week on Monday 00:00 and a month on the 1st at 00:00. Returns the period id and its end in Unix ms.
pub fn index_period(period: IndexPeriod, now_ms: i64) -> (String, Option<i64>) {
    const OFFSET_MS: i64 = 28_800_000;
    const DAY_MS: i64 = 86_400_000;
    let day = (now_ms + OFFSET_MS).div_euclid(DAY_MS);
    match period {
        IndexPeriod::Forever => ("0".into(), None),
        IndexPeriod::Day => (day.to_string(), Some((day + 1) * DAY_MS - OFFSET_MS)),
        IndexPeriod::Week => {
            // 1970-01-01 is a Thursday; weeks start on Monday.
            let week = (day + 3).div_euclid(7);
            (week.to_string(), Some(((week + 1) * 7 - 3) * DAY_MS - OFFSET_MS))
        }
        IndexPeriod::Month => {
            // Civil date from the day number (proleptic Gregorian).
            let shifted = day + 719_468;
            let era = shifted.div_euclid(146_097);
            let day_of_era = shifted - era * 146_097;
            let year_of_era = (day_of_era - day_of_era / 1_460 + day_of_era / 36_524 - day_of_era / 146_096) / 365;
            let day_of_year = day_of_era - (365 * year_of_era + year_of_era / 4 - year_of_era / 100);
            let march_month = (5 * day_of_year + 2) / 153;
            let day_of_month = day_of_year - (153 * march_month + 2) / 5 + 1;
            let month = if march_month < 10 { march_month + 3 } else { march_month - 9 };
            let year = year_of_era + era * 400 + i64::from(month <= 2);
            let length = match month {
                2 if year % 4 == 0 && (year % 100 != 0 || year % 400 == 0) => 29,
                2 => 28,
                4 | 6 | 9 | 11 => 30,
                _ => 31,
            };
            ((year * 12 + month - 1).to_string(), Some((day - day_of_month + 1 + length) * DAY_MS - OFFSET_MS))
        }
    }
}

#[derive(Serialize, Deserialize)]
struct SavedGameData {
    version: u32,
    objects: Vec<((String, String), ObjectRecord)>,
    counters: Vec<((String, String), CounterRecord)>,
    scores: Vec<((String, String), i64)>,
    // Added later: absent in older files, where every index is undeclared.
    #[serde(default)]
    index_meta: Vec<(String, IndexMeta)>,
    #[serde(default)]
    index_watermarks: Vec<(String, u64)>,
    // A restart cannot reconstruct Host operation handles. Reject old explicit IDs
    // conservatively instead of risking a second execution.
    watermarks: Vec<((String, String, String), u64)>,
}

/// Async completion queue of one Room owner.
#[derive(Default)]
struct AsyncChannel {
    completions: VecDeque<(u32, u64)>,
    rescan: bool,
}

/// Owner of operations started directly on the store (single-Room use and store tests).
pub const DEFAULT_OWNER: u64 = 0;

pub struct GameDataStore {
    data_path: Option<PathBuf>,
    // Local capabilities fixture. No public Guest/WIT field is added.
    dedupe_window_ms: Option<u64>,
    max_dedupe_entries: usize,
    receipts: BTreeMap<(String, String, String), ReplayState>,
    recoveries: BTreeMap<u64, Recovery>,
    drop_next_response: bool,
    next_write_failure: Option<(String, Option<String>, Option<u32>)>,
    // Local fixture only: persistent terminal rejection, without network timing.
    persistent_write_failure: Option<(String, Option<String>, Option<u32>)>,
    objects: BTreeMap<(String, String), ObjectRecord>,
    counters: BTreeMap<(String, String), CounterRecord>,
    scores: BTreeMap<(String, String), i64>,
    index_meta: BTreeMap<String, IndexMeta>,
    index_receipts: BTreeMap<String, IndexReplay>,
    index_recoveries: BTreeMap<u64, IndexRecovery>,
    index_operations: BTreeMap<u64, HostIndexPoll>,
    max_index_members: u32,
    max_index_bytes: u64,
    queues: BTreeMap<String, Vec<QueueRecord>>,
    operations: BTreeMap<u64, Stored>,
    next_id: u64,
    now_ms: i64,
    async_generation: u64,
    // Completion notifications go to the Room that started each operation: one channel per Room owner, each with
    // its own 64-entry queue and rescan flag. Objects, counters and indexes stay shared, as game-level data is online.
    async_channels: HashMap<u64, AsyncChannel>,
    operation_owners: HashMap<u64, u64>,
    managed_allowlist: HashSet<String>,
    manual_queue_namespaces: HashSet<String>,
    managed_ready: HashSet<String>,
    pending_managed_ensures: HashMap<String, (String, u32)>,
    managed_definitions: HashMap<String, (String, u32)>,
    managed_handles: HashMap<u64, (String, String, i64, bool, bool)>,
    next_managed_handle: u64,
    queue_mutations: HashMap<(String, String), (Vec<u8>, u64, String, u64)>,
    size_warned: HashSet<(String, String)>,
    // Bounded index warnings: eviction once per (namespace, mock-clock hour), legacy mixing once per namespace.
    eviction_warned: HashSet<(String, i64)>,
    mixing_warned: HashSet<String>,
    index_warnings: Vec<String>,
}

/// Stored JSON limit per Game Data object, the same value `capabilities()` publishes.
pub const OBJECT_JSON_MAX_BYTES: usize = 262_144;
/// Room cost limit for one Game Data object read or written in a Room.
pub const ROOM_JSON_COST_MAX: usize = 1_048_576;
/// Objects above half of either hard limit get one local warning so they are split before they reach it.
pub const WARN_OBJECT_BYTES: usize = OBJECT_JSON_MAX_BYTES / 2;
pub const WARN_ROOM_JSON_COST: usize = ROOM_JSON_COST_MAX / 2;

/// Room cost of serialized JSON: bytes, plus 2 per byte inside strings, plus 128 per JSON value AND per object key
/// (every string token, object and array, and each number, boolean or null). Returns `None` once the cost exceeds `max`.
pub fn room_json_cost(bytes: &[u8], max: usize) -> Option<usize> {
    let mut cost = bytes.len();
    let mut in_string = false;
    let mut escaped = false;
    let mut scalar = false;
    for &byte in bytes {
        if in_string {
            cost = cost.saturating_add(2);
            if escaped {
                escaped = false;
            } else if byte == b'\\' {
                escaped = true;
            } else if byte == b'"' {
                in_string = false;
            }
        } else {
            match byte {
                b'"' => {
                    cost = cost.saturating_add(128);
                    in_string = true;
                    scalar = false;
                }
                b'{' | b'[' => {
                    cost = cost.saturating_add(128);
                    scalar = false;
                }
                b'}' | b']' | b',' | b':' | b' ' | b'\n' | b'\r' | b'\t' => scalar = false,
                _ if !scalar => {
                    cost = cost.saturating_add(128);
                    scalar = true;
                }
                _ => {}
            }
        }
        if cost > max {
            return None;
        }
    }
    Some(cost)
}

impl GameDataStore {
    pub fn new() -> Self {
        Self {
            data_path: None,
            dedupe_window_ms: Some(900_000),
            max_dedupe_entries: 64,
            receipts: BTreeMap::new(),
            recoveries: BTreeMap::new(),
            drop_next_response: false,
            next_write_failure: None,
            persistent_write_failure: None,
            objects: BTreeMap::new(),
            counters: BTreeMap::new(),
            scores: BTreeMap::new(),
            index_meta: BTreeMap::new(),
            index_receipts: BTreeMap::new(),
            index_recoveries: BTreeMap::new(),
            index_operations: BTreeMap::new(),
            max_index_members: INDEX_MEMBERS_MAX,
            max_index_bytes: INDEX_MAX_BYTES,
            queues: BTreeMap::new(),
            operations: BTreeMap::new(),
            next_id: 1,
            now_ms: 0,
            async_generation: 1,
            async_channels: HashMap::new(),
            operation_owners: HashMap::new(),
            managed_allowlist: HashSet::new(),
            manual_queue_namespaces: HashSet::new(),
            managed_ready: HashSet::new(),
            pending_managed_ensures: HashMap::new(),
            managed_definitions: HashMap::new(),
            managed_handles: HashMap::new(),
            next_managed_handle: 0,
            queue_mutations: HashMap::new(),
            size_warned: HashSet::new(),
            eviction_warned: HashSet::new(),
            mixing_warned: HashSet::new(),
            index_warnings: Vec::new(),
        }
    }

    /// Reject objects above the stored limit (reason object_limit_exceeded, as online) and warn once per key near
    /// either limit. The Room cost limit is enforced earlier, when the operation starts or an update proposes.
    fn check_object_size(&mut self, ns: &str, key: &str, value_json: &[u8]) -> Option<HostPoll> {
        let cost = room_json_cost(value_json, ROOM_JSON_COST_MAX).unwrap_or(ROOM_JSON_COST_MAX + 1);
        if value_json.len() > OBJECT_JSON_MAX_BYTES {
            return Some(failed_with_reason(ResultKind::ObjectWrite, "capacity-exceeded", Some("object_limit_exceeded")));
        }
        if (value_json.len() > WARN_OBJECT_BYTES || cost > WARN_ROOM_JSON_COST)
            && self.size_warned.insert((ns.to_string(), key.to_string()))
        {
            eprintln!("{}", object_size_warning(ns, key, value_json.len(), cost));
        }
        None
    }

    #[cfg(test)]
    /// Bounded index warnings printed so far, oldest first (test and tooling hook).
    pub fn index_warnings(&self) -> &[String] {
        &self.index_warnings
    }

    fn emit_index_warning(&mut self, line: String) {
        eprintln!("{line}");
        self.index_warnings.push(line);
    }

    #[cfg(test)]
    /// Whether a size warning was already emitted for this key (test and tooling hook).
    pub fn size_warning_emitted(&self, ns: &str, key: &str) -> bool {
        self.size_warned.contains(&(ns.to_string(), key.to_string()))
    }

    pub fn enable_persistence(&mut self, path: PathBuf) -> Result<(), String> {
        if let Some(saved) = crate::persistence::load::<SavedGameData>(&path)? {
            if saved.version != 1 { return Err("Unsupported local Mock data format".into()); }
            self.objects = saved.objects.into_iter().collect();
            self.counters = saved.counters.into_iter().collect();
            self.scores = saved.scores.into_iter().collect();
            self.index_meta = saved.index_meta.into_iter().collect();
            self.index_receipts = saved.index_watermarks.into_iter().map(|(ns, watermark)|
                (ns, IndexReplay { receipts: VecDeque::new(), watermark: Some(watermark) })).collect();
            self.receipts = saved.watermarks.into_iter().map(|(key, watermark)|
                (key, ReplayState { receipts: VecDeque::new(), watermark: Some(watermark) })).collect();
        }
        self.data_path = Some(path);
        Ok(())
    }

    fn save_data(&self) -> Result<(), String> {
        let Some(path) = &self.data_path else { return Ok(()) };
        let saved = SavedGameData {
            version: 1,
            objects: self.objects.iter().map(|(k, v)| (k.clone(), v.clone())).collect(),
            counters: self.counters.iter().map(|(k, v)| (k.clone(), v.clone())).collect(),
            scores: self.scores.iter().map(|(k, v)| (k.clone(), *v)).collect(),
            index_meta: self.index_meta.iter().map(|(k, v)| (k.clone(), v.clone())).collect(),
            index_watermarks: self.index_receipts.iter().filter_map(|(ns, state)| {
                state.receipts.iter().map(|r| r.issued).chain(state.watermark).max().map(|watermark| (ns.clone(), watermark))
            }).collect(),
            watermarks: self.receipts.iter().filter_map(|(key, state)| {
                state.receipts.iter().map(|r| r.issued).chain(state.watermark).max().map(|watermark| (key.clone(), watermark))
            }).collect(),
        };
        crate::persistence::save(path, &saved)
    }

    pub fn async_generation(&self) -> u64 {
        self.async_generation
    }

    /// At most 16 completions of the operations this owner started; never another Room's.
    pub fn drain_async_completions_for(&mut self, owner: u64, limit: u32) -> cysj_room_sdk::CompletionBatch {
        use cysj_room_sdk::{Completion, CompletionBatch};
        let capped = limit.min(16);
        let mut events = Vec::new();
        let mut rescan = false;
        if let Some(channel) = self.async_channels.get_mut(&owner) {
            for _ in 0..capped {
                let Some((source, operation_id)) = channel.completions.pop_front() else { break };
                events.push(Completion { source, operation_id });
            }
            rescan = std::mem::take(&mut channel.rescan);
        }
        CompletionBatch {
            generation: self.async_generation,
            rescan,
            events,
        }
    }

    /// Queue a completion for the owner of the operation; a full queue asks that owner to rescan.
    fn notify_async(&mut self, id: u64) {
        const SOURCE: u32 = 1;
        let owner = self.operation_owners.get(&id).copied().unwrap_or(DEFAULT_OWNER);
        let channel = self.async_channels.entry(owner).or_default();
        if channel.completions.iter().any(|(_, op)| *op == id) {
            return;
        }
        if channel.completions.len() >= 64 {
            channel.rescan = true;
            return;
        }
        channel.completions.push_back((SOURCE, id));
    }

    /// A Room ended: drop its operations and queued completions. Shared data is kept.
    pub fn close_owner(&mut self, owner: u64) {
        let ids: Vec<u64> = self.operation_owners.iter().filter(|(_, o)| **o == owner).map(|(id, _)| *id).collect();
        for id in ids {
            self.operation_owners.remove(&id);
            self.operations.remove(&id);
            self.index_operations.remove(&id);
        }
        self.async_channels.remove(&owner);
    }

    pub fn set_now(&mut self, now_ms: i64) {
        self.now_ms = now_ms;
    }

    pub fn configure_managed_queue_namespaces(&mut self, namespaces: &[String]) {
        for namespace in namespaces {
            self.managed_allowlist.insert(namespace.clone());
        }
    }

    pub fn seed_managed_queue_message(
        &mut self,
        namespace: String,
        message_id: String,
        payload_json: Vec<u8>,
        visible_until_millis: i64,
    ) {
        self.queues.entry(namespace).or_default().push(QueueRecord {
            message_id,
            payload_json,
            receipt: String::new(),
            expires_at: u64::MAX,
            visible_until_millis,
            managed_receipt: None,
        });
    }

    /// Adds pending local Ensure requests after validating the entire snapshot.
    /// The durable definition table is changed only by the later Ensure step.
    pub fn sync_managed_queue_registrations(
        &mut self,
        registrations: &[HostQueueRegistration],
    ) -> Result<(), HostQueueSyncError> {
        if registrations.is_empty() {
            return Ok(());
        }
        if registrations.len() > 32 {
            return Err(HostQueueSyncError::TooManyRegistrations);
        }
        let mut seen = HashSet::new();
        for entry in registrations {
            if entry.namespace.is_empty() || entry.namespace.len() > 128 || entry.namespace.contains('\0') {
                return Err(HostQueueSyncError::InvalidNamespace);
            }
            if entry.handler_id.is_empty() || entry.handler_id.len() > 128 || entry.handler_id.contains('\0') {
                return Err(HostQueueSyncError::InvalidHandlerId);
            }
            if entry.compat_version == 0 {
                return Err(HostQueueSyncError::InvalidCompatVersion);
            }
            if !seen.insert(entry.namespace.as_str()) {
                return Err(HostQueueSyncError::DuplicateRegistration);
            }
            if !self.managed_allowlist.contains(&entry.namespace) {
                return Err(HostQueueSyncError::CapabilityUnavailable);
            }
            let definition = (entry.handler_id.clone(), entry.compat_version);
            if self.managed_definitions.get(&entry.namespace).is_some_and(|current| current != &definition)
                || self.pending_managed_ensures.get(&entry.namespace).is_some_and(|current| current != &definition)
            {
                return Err(HostQueueSyncError::DefinitionConflict);
            }
        }
        for entry in registrations {
            self.pending_managed_ensures.insert(
                entry.namespace.clone(),
                (entry.handler_id.clone(), entry.compat_version),
            );
        }
        Ok(())
    }

    /// Simulates a later asynchronous Ensure pass. Existing manual namespaces
    /// stay manual and do not acquire or overwrite a managed definition.
    pub fn advance_managed_queue_ensures(&mut self) {
        let now = self.now_ms;
        self.managed_handles.retain(|_, (_, _, deadline, completed, acked)| {
            *deadline > now && !(*completed && *acked)
        });
        let pending = std::mem::take(&mut self.pending_managed_ensures);
        for (namespace, definition) in pending {
            if self.manual_queue_namespaces.contains(&namespace)
                || self.managed_definitions.get(&namespace).is_some_and(|existing| existing != &definition)
            {
                continue;
            }
            self.managed_definitions.insert(namespace.clone(), definition);
            self.managed_ready.insert(namespace);
        }
    }

    #[cfg(test)]
    pub fn managed_queue_is_ready(&self, namespace: &str) -> bool {
        self.managed_ready.contains(namespace)
    }

    #[cfg(test)]
    pub fn queue_message_count(&self, namespace: &str) -> usize {
        self.queues.get(namespace).map_or(0, Vec::len)
    }

    #[cfg(test)]
    pub fn managed_queue_definition(&self, namespace: &str) -> Option<(&str, u32)> {
        self.managed_definitions
            .get(namespace)
            .map(|(handler, version)| (handler.as_str(), *version))
    }

    #[cfg(test)]
    pub fn force_managed_queue_definition(&mut self, namespace: &str, handler_id: &str, compat_version: u32) {
        self.managed_definitions.insert(namespace.into(), (handler_id.into(), compat_version));
        self.managed_ready.insert(namespace.into());
    }

    pub fn claim_managed_queue_messages(
        &mut self,
        registrations: &HashMap<String, (String, u32)>,
        limit: u32,
    ) -> Vec<HostDispatchedMessage> {
        if limit == 0 { return Vec::new(); }
        let now = self.now_ms;
        self.managed_handles.retain(|_, (_, _, deadline, completed, acked)| {
            *deadline > now && !(*completed && *acked)
        });
        let active = self.managed_handles.values().filter(|(_, _, deadline, completed, _)| *deadline > now && !completed).count();
        let cap = (limit.min(16) as usize).min(32usize.saturating_sub(active));
        let mut claimed_namespaces = self.managed_handles.values()
            .filter(|(_, _, deadline, _, acked)| *deadline > now && !acked)
            .map(|(namespace, _, _, _, _)| namespace.clone())
            .collect::<HashSet<_>>();
        let mut output = Vec::new();
        let names = self.queues.keys().cloned().collect::<Vec<_>>();
        'queues: for namespace in names {
            if output.len() >= cap { break; }
            let Some(candidate) = registrations.get(&namespace) else { continue; };
            if !self.managed_ready.contains(&namespace)
                || self.managed_definitions.get(&namespace) != Some(candidate)
            { continue; }
            if let Some(records) = self.queues.get_mut(&namespace) {
                for record in records.iter_mut() {
                    if output.len() >= cap { break 'queues; }
                    if record.expires_at <= now.max(0) as u64
                        || record.visible_until_millis > now
                        || record.receipt.len() > 0
                        || claimed_namespaces.contains(&namespace)
                    { continue; }
                    self.next_managed_handle = self.next_managed_handle.saturating_add(1).max(1);
                    let handle_id = self.next_managed_handle;
                    let deadline = now.saturating_add(30_000);
                    record.visible_until_millis = deadline;
                    record.managed_receipt = Some(handle_id);
                    self.managed_handles.insert(handle_id, (namespace.clone(), record.message_id.clone(), deadline, false, false));
                    claimed_namespaces.insert(namespace.clone());
                    output.push(HostDispatchedMessage {
                        handle: HostQueueDispatchHandle(handle_id),
                        namespace: namespace.clone(),
                        message_id: record.message_id.clone(),
                        payload_json: record.payload_json.clone(),
                        visible_until_millis: deadline,
                    });
                    break;
                }
            }
            if claimed_namespaces.contains(&namespace) { continue; }
        }
        output
    }

    pub fn complete_managed_queue_message(
        &mut self,
        handle: HostQueueDispatchHandle,
        success: bool,
    ) -> Result<(), cysj_room_sdk::HostQueueCompleteError> {
        use cysj_room_sdk::HostQueueCompleteError as Error;
        let now = self.now_ms;
        let Some((namespace, message_id, deadline, completed, acked)) = self.managed_handles.get(&handle.0).cloned() else {
            return Err(Error::HandleUnknown);
        };
        if deadline <= now { return Err(Error::HandleExpired); }
        if completed { return Err(Error::AlreadyCompleted); }
        let Some(queue) = self.queues.get_mut(&namespace) else { return Err(Error::HandleExpired); };
        let Some(index) = queue.iter().position(|record| record.message_id == message_id && record.managed_receipt == Some(handle.0)) else {
            return Err(Error::HandleExpired);
        };
        if success {
            queue.remove(index);
        } else {
            queue[index].managed_receipt = None;
        }
        if success {
            self.managed_handles.remove(&handle.0);
        } else if let Some(current) = self.managed_handles.get_mut(&handle.0) {
            current.3 = true;
            current.4 = acked;
        }
        Ok(())
    }

    pub fn release_managed_queue_message(&mut self, handle: HostQueueDispatchHandle) {
        let Some((namespace, message_id, _, _, _)) = self.managed_handles.get(&handle.0).cloned() else { return; };
        if let Some(queue) = self.queues.get_mut(&namespace) {
            if let Some(record) = queue.iter_mut().find(|record| record.message_id == message_id && record.managed_receipt == Some(handle.0)) {
                record.managed_receipt = None;
            }
        }
    }

    fn alloc(&mut self) -> u64 {
        let id = self.next_id;
        self.next_id = self.next_id.saturating_add(1);
        id
    }

    fn mutation_id(&mut self) -> String {
        format!("m1.{}.{}", self.now_ms.max(0), uuid::Uuid::new_v4().simple())
    }

    fn limits(&self) -> GameDataLimits {
        GameDataLimits {
            ns_max_bytes: 128,
            key_max_bytes: 512,
            member_max_bytes: 2048,
            object_json_max_bytes: 262_144,
            object_max_depth: 32,
            batch_read_max: 20,
            batch_response_max_bytes: 1_048_576,
            page_default: 50,
            page_max: 100,
            queue_message_json_max_bytes: 16_384,
            receive_max: 20,
            message_ttl_default_ms: 3_600_000,
            message_ttl_max_ms: 604_800_000,
            visibility_default_ms: 30_000,
            visibility_max_ms: 300_000,
            wait_timeout_max_ms: 10_000,
            cursor_ttl_ms: 900_000,
            idempotency_window_ms: self.dedupe_window_ms.unwrap_or(0),
            transport_max_bytes: 2_097_152,
        }
    }
}

impl GameDataStore {
    pub fn start_disabled_message_queue_for(
        &mut self,
        owner: u64,
        request: &HostOperation,
    ) -> Result<u64, HostStartError> {
        let (kind, mutation_id) = match request {
            HostOperation::QueueEnqueue { mutation_id, .. } => (ResultKind::QueueEnqueue, mutation_id.as_deref()),
            HostOperation::QueueReceive { mutation_id, .. } => (ResultKind::QueueReceive, mutation_id.as_deref()),
            HostOperation::QueueAck { mutation_id, .. } => (ResultKind::QueueAck, mutation_id.as_deref()),
            _ => return Err(HostStartError::UnsupportedCapability),
        };
        let id = self.alloc();
        let failure = failed_with_reason_and_mutation(
            kind,
            "unsupported-capability",
            Some("game_data_message_queue_disabled"),
            mutation_id,
        );
        self.operations.insert(id, Stored::Terminal(failure));
        self.operation_owners.insert(id, owner);
        self.notify_async(id);
        Ok(id)
    }

    /// Store-level entry for the default owner (single-Room tests).
    #[cfg(test)]
    pub fn start_mut(&mut self, request: &HostOperation) -> Result<u64, HostStartError> {
        self.start_for(DEFAULT_OWNER, request)
    }

    /// Start an operation whose completions are reported only to `owner`.
    pub fn start_for(&mut self, owner: u64, request: &HostOperation) -> Result<u64, HostStartError> {
        // Like online, a value above the Room cost limit is refused at start, without a reason.
        if let HostOperation::ObjectsSet { value_json, .. }
        | HostOperation::ObjectsCreate { value_json, .. }
        | HostOperation::ObjectsCompareExchange { value_json, .. } = request
        {
            if exceeds_room_cost(value_json) {
                return Err(HostStartError::CapacityExceeded);
            }
        }
        let id = self.alloc();
        let stored = match request {
            HostOperation::ObjectsUpdate { ns, key, max_attempts } => Stored::Update {
                request_ns: ns.clone(),
                request_key: key.clone(),
                read_generation: 1,
                attempts: *max_attempts,
                proposed: None,
                read: self.object_found(ns, key),
                terminal: None,
            },
            other => Stored::Terminal(self.execute(other)),
        };
        self.operations.insert(id, stored);
        self.operation_owners.insert(id, owner);
        if matches!(self.operations.get(&id), Some(Stored::Terminal(_))) {
            self.notify_async(id);
        }
        Ok(id)
    }

    pub fn release_mut(&mut self, id: u64) {
        self.index_operations.remove(&id);
        self.operations.remove(&id);
        self.operation_owners.remove(&id);
    }

    pub fn poll_mut(&mut self, id: u64) -> HostPoll {
        match self.operations.get(&id) {
            None => HostPoll::Expired,
            Some(Stored::Terminal(value)) => value.clone(),
            Some(Stored::Update { terminal: Some(value), .. }) => value.clone(),
            Some(Stored::Update { read_generation, read, .. }) => {
                let result = HostPoll::NeedsTransform {
                    read_generation: *read_generation,
                    read: read.clone(),
                };
                self.notify_async(id);
                result
            }
        }
    }

    pub fn propose_mut(&mut self, id: u64, generation: u64, proposal: HostProposal) -> Result<(), HostProposeError> {
        let Some(Stored::Update { request_ns, request_key, read_generation, attempts, proposed, read, .. }) = self.operations.get(&id).cloned_update() else {
            return Err(HostProposeError::NotUpdate);
        };
        if generation != read_generation { return Err(HostProposeError::StaleGeneration) }
        if proposed == Some(generation) { return Err(HostProposeError::DuplicateGeneration) }
        let token = match &read {
            HostFound::Present { state_token, .. } | HostFound::Absent { state_token } => state_token.clone(),
        };
        let terminal = match proposal {
            HostProposal::CallbackAbort => Some(failed(ResultKind::ObjectWrite, "callback-failed")),
            // Online refuses a proposal above the Room cost limit; the update then ends as callback-failed.
            HostProposal::Object(bytes) if exceeds_room_cost(&bytes) => {
                if let Some(Stored::Update { terminal, .. }) = self.operations.get_mut(&id) {
                    *terminal = Some(failed(ResultKind::ObjectWrite, "callback-failed"));
                }
                self.notify_async(id);
                return Err(HostProposeError::InvalidProposal);
            }
            HostProposal::Object(bytes) => {
                let write = self.execute(&HostOperation::ObjectsCompareExchange {
                    ns: request_ns.clone(), key: request_key.clone(), state_token: token,
                    value_json: bytes, mutation_id: None,
                });
                if matches!(&write, HostPoll::Failed(error) if error.code == "conflict") && generation < u64::from(attempts) {
                    let refreshed = self.object_found(&request_ns, &request_key);
                    if let Some(Stored::Update { read_generation, read, proposed, .. }) = self.operations.get_mut(&id) {
                        *read_generation = generation + 1;
                        *read = refreshed;
                        *proposed = None;
                    }
                    return Ok(());
                }
                Some(write)
            }
        };
        if let Some(Stored::Update { terminal: slot, proposed: seen, .. }) = self.operations.get_mut(&id) {
            *seen = Some(generation);
            *slot = terminal.clone();
            if terminal.is_some() {
                self.notify_async(id);
            }
        }
        Ok(())
    }

    fn write_identity(request: &HostOperation) -> Option<((String, String, String), Option<String>, ResultKind)> {
        let (family, ns, key, id, kind) = match request {
            HostOperation::ObjectsCreate { ns, key, mutation_id, .. } |
            HostOperation::ObjectsSet { ns, key, mutation_id, .. } |
            HostOperation::ObjectsCompareExchange { ns, key, mutation_id, .. } => ("objects", ns, key.as_str(), mutation_id, ResultKind::ObjectWrite),
            HostOperation::ObjectsRemove { ns, key, mutation_id, .. } => ("objects", ns, key.as_str(), mutation_id, ResultKind::ObjectRemove),
            HostOperation::CountersAdd { ns, key, mutation_id, .. } |
            HostOperation::CountersCompareExchange { ns, key, mutation_id, .. } => ("counters", ns, key.as_str(), mutation_id, ResultKind::CounterWrite),
            HostOperation::CountersRemove { ns, key, mutation_id, .. } => ("counters", ns, key.as_str(), mutation_id, ResultKind::CounterRemove),
            HostOperation::SortedSetScore { ns, mutation_id, .. } => ("sorted", ns, "", mutation_id, ResultKind::SortedWrite),
            HostOperation::SortedRemove { ns, mutation_id, .. } => ("sorted", ns, "", mutation_id, ResultKind::SortedRemove),
            _ => return None,
        };
        Some(((family.into(), ns.clone(), key.into()), id.clone(), kind))
    }

    fn set_mutation(request: &mut HostOperation, id: String) {
        match request {
            HostOperation::ObjectsCreate { mutation_id, .. } |
            HostOperation::ObjectsSet { mutation_id, .. } |
            HostOperation::ObjectsCompareExchange { mutation_id, .. } |
            HostOperation::ObjectsRemove { mutation_id, .. } |
            HostOperation::CountersAdd { mutation_id, .. } |
            HostOperation::CountersCompareExchange { mutation_id, .. } |
            HostOperation::CountersRemove { mutation_id, .. } |
            HostOperation::SortedSetScore { mutation_id, .. } |
            HostOperation::SortedRemove { mutation_id, .. } => *mutation_id = Some(id),
            _ => {}
        }
    }

    fn execute(&mut self, request: &HostOperation) -> HostPoll {
        let Some((resource, supplied, kind)) = Self::write_identity(request) else { return self.execute_raw(request) };
        let Some(window) = self.dedupe_window_ms.filter(|w| (60_000..=86_400_000).contains(w)) else {
            return failed_with_reason(kind, "unavailable", Some("capabilities_unavailable"));
        };
        if !(1..=256).contains(&self.max_dedupe_entries) {
            return failed_with_reason(kind, "unavailable", Some("capabilities_unavailable"));
        }
        if let Some((code, reason, retry_after)) = self.next_write_failure.take().or_else(|| self.persistent_write_failure.clone()) {
            let mut failure = match failed_with_reason_and_mutation(kind, &code, reason.as_deref(), supplied.as_deref()) {
                HostPoll::Failed(failure) => failure, _ => unreachable!(),
            };
            failure.retry_after_ms = retry_after;
            return HostPoll::Failed(failure);
        }
        let first = supplied.is_none();
        let id = supplied.unwrap_or_else(|| self.mutation_id());
        let parts: Vec<_> = id.split('.').collect();
        let issued = if parts.len() == 3 && parts[0] == "m1" && parts[2].len() == 32
            && parts[2].bytes().all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b)) {
            parts[1].parse::<u64>().ok()
        } else { None };
        let Some(issued) = issued else { return failed_with_reason(kind, "invalid-argument", Some("mutation_id")) };
        let now = self.now_ms.max(0) as u64;
        if issued > now.saturating_add(30_000) {
            return failed_with_reason_and_mutation(kind, "invalid-argument", Some("mutation_from_future"), Some(&id));
        }
        if now >= issued.saturating_add(window) {
            return failed_with_reason_and_mutation(kind, "idempotency-expired", Some("mutation_expired"), Some(&id));
        }
        let mut normalized = request.clone();
        Self::set_mutation(&mut normalized, id.clone());
        if let HostOperation::CountersAdd { min, max, .. } = &mut normalized {
            min.get_or_insert_with(|| i64::MIN.to_string());
            max.get_or_insert_with(|| i64::MAX.to_string());
        }
        // Legacy sorted writes and bounded writes of one index share one receipt space, as online.
        let (cross_seen, cross_watermark) = if resource.0 == "sorted" { self.index_replay_of(&resource.1, &id) } else { (false, None) };
        let before = self.data_path.as_ref().map(|_| (self.objects.clone(), self.counters.clone(), self.scores.clone(), self.receipts.clone()));
        let state = self.receipts.entry(resource.clone()).or_default();
        if let Some(prior) = state.receipts.iter().find(|r| r.id == id) {
            if prior.request != normalized {
                return failed_with_reason_and_mutation(kind, "idempotency-mismatch", None, Some(&id));
            }
            let mut result = prior.result.clone();
            if let HostPoll::Completed(value) = &mut result {
                match value {
                    HostValue::ObjectWrite(r) | HostValue::CounterWrite { result: r, .. } => r.replayed = true,
                    HostValue::ObjectRemove(r) | HostValue::CounterRemove(r) => r.replayed = true,
                    HostValue::SortedWrite { replayed, .. } | HostValue::SortedRemove { replayed, .. } => *replayed = true,
                    _ => {}
                }
            }
            return result;
        }
        if cross_seen {
            return failed_with_reason_and_mutation(kind, "idempotency-mismatch", None, Some(&id));
        }
        if !first && state.watermark.max(cross_watermark).is_some_and(|watermark| issued <= watermark) {
            return failed_with_reason_and_mutation(kind, "idempotency-expired", Some("receipt_evicted"), Some(&id));
        }
        let mut result = self.execute_raw(&normalized);
        if let HostPoll::Failed(error) = &mut result { error.mutation_id = Some(id.clone()); }
        let state = self.receipts.get_mut(&resource).unwrap();
        state.receipts.push_back(Receipt { id, issued, request: normalized.clone(), result: result.clone() });
        while state.receipts.len() > self.max_dedupe_entries {
            let evicted = state.receipts.pop_front().unwrap();
            state.watermark = Some(state.watermark.unwrap_or(0).max(evicted.issued));
        }
        if self.save_data().is_err() {
            if let Some((objects, counters, scores, receipts)) = before {
                self.objects = objects; self.counters = counters; self.scores = scores; self.receipts = receipts;
            }
            return failed_with_reason(kind, "unavailable", Some("local_storage_failed"));
        }
        if self.drop_next_response {
            self.drop_next_response = false;
            self.recoveries.retain(|_, saved| now < saved.expires);
            if self.recoveries.len() >= 64 {
                let (_, mutation, _) = Self::write_identity(&normalized).unwrap();
                return failed_with_reason_and_mutation(kind, "outcome-unknown", None, mutation.as_deref());
            }
            let recovery_id = self.alloc();
            let recovery = Recovery { request: normalized, kind, expires: now.saturating_add(600_000).min(issued.saturating_add(window)) };
            let result = Self::unknown(&recovery, recovery_id, None);
            self.recoveries.insert(recovery_id, recovery);
            return result;
        }
        result
    }

    fn unknown(saved: &Recovery, id: u64, error: Option<&HostFailure>) -> HostPoll {
        let mutation = Self::write_identity(&saved.request).and_then(|(_, id, _)| id);
        let mut failure = match failed_with_reason_and_mutation(saved.kind, "outcome-unknown", None, mutation.as_deref()) {
            HostPoll::Failed(failure) => failure, _ => unreachable!(),
        };
        failure.recovery_id = Some(id);
        failure.recovery_error = error.map(|e| cysj_room_sdk::RecoveryError { code: e.code.clone(), reason: e.reason.clone() });
        HostPoll::Failed(failure)
    }

    /// Store-level entry for the default owner (single-Room tests).
    #[cfg(test)]
    pub fn resume_mut(&mut self, recovery_id: u64, timeout_ms: u32) -> Result<u64, HostStartError> {
        self.resume_for(DEFAULT_OWNER, recovery_id, timeout_ms)
    }

    /// Resume a recovery; the new operation reports its completion only to `owner`.
    pub fn resume_for(&mut self, owner: u64, recovery_id: u64, timeout_ms: u32) -> Result<u64, HostStartError> {
        if !(1..=30_000).contains(&timeout_ms) { return Err(HostStartError::InvalidDeadline) }
        if self.index_recoveries.contains_key(&recovery_id) { return self.resume_index_for(owner, recovery_id) }
        let Some(saved) = self.recoveries.get(&recovery_id).cloned() else { return Err(HostStartError::RecoveryExpired) };
        if self.now_ms.max(0) as u64 >= saved.expires {
            self.recoveries.remove(&recovery_id);
            return Err(HostStartError::RecoveryExpired);
        }
        // Retention uses the frozen deadline; acceptance uses current service limits.
        let result = self.execute(&saved.request);
        let result = match result {
            HostPoll::Failed(ref error) if matches!(error.code.as_str(), "idempotency-expired" | "unavailable" | "rate-limited") => Self::unknown(&saved, recovery_id, Some(error)),
            other => other,
        };
        let id = self.alloc();
        self.operations.insert(id, Stored::Terminal(result));
        self.operation_owners.insert(id, owner);
        self.notify_async(id);
        Ok(id)
    }

    pub fn release_recovery_mut(&mut self, id: u64) {
        self.recoveries.remove(&id);
        self.index_recoveries.remove(&id);
    }

    fn execute_raw(&mut self, request: &HostOperation) -> HostPoll {
        if let HostOperation::SortedSetScore { ns, .. }
        | HostOperation::SortedGetScore { ns, .. }
        | HostOperation::SortedRemove { ns, .. }
        | HostOperation::SortedCount { ns }
        | HostOperation::SortedRank { ns, .. }
        | HostOperation::SortedRange { ns, .. } = request
        {
            self.expire_index_period(ns);
        }
        match request {
            HostOperation::Capabilities => HostPoll::Completed(HostValue::Capabilities(Capabilities {
                api_major: 1,
                capability_ids: if crate::message_queue_enabled() {
                    vec!["objects_v1".into(), "sorted_index_v1".into(), "sorted_index_bounded_v1".into(), "queue_v1".into(), "counters_v1".into()]
                } else {
                    vec!["objects_v1".into(), "sorted_index_v1".into(), "sorted_index_bounded_v1".into(), "counters_v1".into()]
                },
                limits: self.limits(),
            })),
            HostOperation::ObjectsGet { ns, key, fresh: _ } => HostPoll::Completed(HostValue::ObjectRead(self.object_found(ns, key))),
            HostOperation::ObjectsGetMany { ns, keys, fresh: _ } => HostPoll::Completed(HostValue::ObjectBatch(keys.iter().map(|key| HostBatchItem::Ok { key: key.clone(), found: self.object_found(ns, key) }).collect())),
            HostOperation::ObjectsSet { ns, key, value_json, .. } | HostOperation::ObjectsCreate { ns, key, value_json, .. } => {
                self.write_object(ns, key, value_json, matches!(request, HostOperation::ObjectsCreate { .. }))
            }
            HostOperation::ObjectsCompareExchange { ns, key, state_token, value_json, .. } => self.compare_object(ns, key, state_token, value_json),
            HostOperation::ObjectsRemove { ns, key, expected_revision, .. } => self.remove_object(ns, key, expected_revision.as_deref()),
            HostOperation::ObjectsListKeys { ns, prefix, .. } => self.list_keys(ns, prefix.as_deref()),
            HostOperation::CountersGet { ns, key } => self.read_counter(ns, key),
            HostOperation::CountersAdd { ns, key, delta, min, max, .. } => self.add_counter(ns, key, delta, min.as_deref(), max.as_deref()),
            HostOperation::CountersCompareExchange { ns, key, state_token, value, .. } => self.exchange_counter(ns, key, state_token, value),
            HostOperation::CountersRemove { ns, key, expected_revision, .. } => self.remove_counter(ns, key, expected_revision.as_deref()),
            HostOperation::SortedSetScore { ns, member_id, score, .. } => self.set_score(ns, member_id, score),
            HostOperation::SortedGetScore { ns, member_id } => self.get_score(ns, member_id),
            HostOperation::SortedRemove { ns, member_id, .. } => self.remove_score(ns, member_id),
            HostOperation::SortedCount { ns } => HostPoll::Completed(HostValue::SortedCount(self.scores.keys().filter(|(space, _)| space == ns).count() as u64)),
            HostOperation::SortedRank { ns, member_id, order_descending } => self.rank(ns, member_id, order_descending.unwrap_or(false)),
            HostOperation::SortedRange { ns, order_descending, min_score, max_score, .. } => self.range(ns, order_descending.unwrap_or(false), min_score.as_deref(), max_score.as_deref()),
            HostOperation::QueueEnqueue { ns, payload_json, mutation_id, message_ttl_ms } => self.enqueue(ns, payload_json, mutation_id.as_deref(), *message_ttl_ms),
            HostOperation::QueueReceive { ns, mutation_id, limit, visibility_timeout_ms, .. } => self.receive(ns, mutation_id.as_deref(), (*limit).unwrap_or(1), *visibility_timeout_ms),
            HostOperation::QueueAck { ns, receipt, mutation_id } => self.ack(ns, receipt, mutation_id.as_deref()),
            HostOperation::ObjectsUpdate { .. } => failed(ResultKind::ObjectWrite, "invalid-argument"),
        }
    }

    fn object_found(&self, ns: &str, key: &str) -> HostFound {
        match self.objects.get(&(ns.to_string(), key.to_string())) {
            Some(record) if !record.removed => HostFound::Present { value_json: record.value_json.clone(), revision: record.revision.clone(), state_token: record.state_token.clone() },
            Some(record) => HostFound::Absent { state_token: record.state_token.clone() },
            None => HostFound::Absent { state_token: format!("missing:{ns}:{key}") },
        }
    }

    fn write_object(&mut self, ns: &str, key: &str, value_json: &[u8], create: bool) -> HostPoll {
        if let Some(rejected) = self.check_object_size(ns, key, value_json) {
            return rejected;
        }
        let id = (ns.to_string(), key.to_string());
        if create && self.objects.get(&id).is_some_and(|record| !record.removed) {
            return failed_with_reason(ResultKind::ObjectWrite, "conflict", Some("already_exists"));
        }
        let revision = self.mutation_id();
        self.objects.insert(id, ObjectRecord { value_json: value_json.to_vec(), revision: revision.clone(), state_token: revision.clone(), removed: false });
        HostPoll::Completed(HostValue::ObjectWrite(WriteResult { revision, changed: true, replayed: false }))
    }

    fn compare_object(&mut self, ns: &str, key: &str, state_token: &str, value_json: &[u8]) -> HostPoll {
        let current = self.object_found(ns, key);
        let token = match &current {
            HostFound::Present { state_token, .. } | HostFound::Absent { state_token } => state_token.clone(),
        };
        if token != state_token { return failed(ResultKind::ObjectWrite, "conflict") }
        self.write_object(ns, key, value_json, false)
    }

    fn remove_object(&mut self, ns: &str, key: &str, expected: Option<&str>) -> HostPoll {
        let id = (ns.to_string(), key.to_string());
        let current = self.objects.get(&id);
        if expected.is_some_and(|revision| current.map(|record| record.revision.as_str()) != Some(revision)) {
            return failed(ResultKind::ObjectRemove, "conflict");
        }
        let removed = current.is_some_and(|record| !record.removed);
        let revision = current.map(|record| record.revision.clone()).unwrap_or_else(|| format!("missing:{ns}:{key}"));
        if let Some(record) = self.objects.get_mut(&id) { record.removed = true; }
        HostPoll::Completed(HostValue::ObjectRemove(RemoveResult { revision, changed: removed, replayed: false, removed }))
    }

    fn list_keys(&self, ns: &str, prefix: Option<&str>) -> HostPoll {
        let mut keys: Vec<String> = self.objects.iter().filter(|((space, _), record)| space == ns && !record.removed).map(|((_, key), _)| key.clone()).filter(|key| prefix.is_none_or(|prefix| key.starts_with(prefix))).collect();
        keys.sort();
        HostPoll::Completed(HostValue::ObjectListKeys { keys, next_cursor: None })
    }

    fn read_counter(&self, ns: &str, key: &str) -> HostPoll {
        let value = match self.counters.get(&(ns.to_string(), key.to_string())) {
            Some(record) if !record.removed => HostCounter::Present { value: record.value.to_string(), revision: record.revision.clone(), state_token: record.state_token.clone() },
            Some(record) => HostCounter::Absent { state_token: record.state_token.clone() },
            None => HostCounter::Absent { state_token: format!("missing:{ns}:{key}") },
        };
        HostPoll::Completed(HostValue::CounterRead(value))
    }

    fn add_counter(&mut self, ns: &str, key: &str, delta: &str, min: Option<&str>, max: Option<&str>) -> HostPoll {
        let Ok(delta) = delta.parse::<i64>() else { return failed(ResultKind::CounterWrite, "invalid-argument") };
        let current = self.counters.get(&(ns.to_string(), key.to_string())).filter(|record| !record.removed).map(|record| record.value).unwrap_or(0);
        let Some(next) = current.checked_add(delta) else { return failed_with_reason(ResultKind::CounterWrite, "invalid-argument", Some("integer_overflow")) };
        if min.and_then(|value| value.parse::<i64>().ok()).is_some_and(|min| next < min) || max.and_then(|value| value.parse::<i64>().ok()).is_some_and(|max| next > max) {
            return failed_with_reason(ResultKind::CounterWrite, "invalid-argument", Some("value_out_of_range"));
        }
        self.store_counter(ns, key, next)
    }

    fn exchange_counter(&mut self, ns: &str, key: &str, state_token: &str, value: &str) -> HostPoll {
        let current = self.counters.get(&(ns.to_string(), key.to_string()));
        let token = current.map(|record| record.state_token.clone()).unwrap_or_else(|| format!("missing:{ns}:{key}"));
        if token != state_token { return failed(ResultKind::CounterWrite, "conflict") }
        let Ok(value) = value.parse::<i64>() else { return failed(ResultKind::CounterWrite, "invalid-argument") };
        self.store_counter(ns, key, value)
    }

    fn store_counter(&mut self, ns: &str, key: &str, value: i64) -> HostPoll {
        let revision = self.mutation_id();
        self.counters.insert((ns.to_string(), key.to_string()), CounterRecord { value, revision: revision.clone(), state_token: revision.clone(), removed: false });
        HostPoll::Completed(HostValue::CounterWrite { result: WriteResult { revision, changed: true, replayed: false }, value: value.to_string() })
    }

    fn remove_counter(&mut self, ns: &str, key: &str, expected: Option<&str>) -> HostPoll {
        let id = (ns.to_string(), key.to_string());
        let current = self.counters.get(&id);
        if expected.is_some_and(|revision| current.map(|record| record.revision.as_str()) != Some(revision)) {
            return failed(ResultKind::CounterRemove, "conflict");
        }
        let removed = current.is_some_and(|record| !record.removed);
        let revision = current.map(|record| record.revision.clone()).unwrap_or_else(|| format!("missing:{ns}:{key}"));
        if let Some(record) = self.counters.get_mut(&id) { record.removed = true; }
        HostPoll::Completed(HostValue::CounterRemove(RemoveResult { revision, changed: removed, replayed: false, removed }))
    }

    fn set_score(&mut self, ns: &str, member_id: &str, score: &str) -> HostPoll {
        let Ok(score) = score.parse::<i64>() else { return failed(ResultKind::SortedWrite, "invalid-argument") };
        if index_ids_too_long(ns, member_id) {
            return failed_with_reason(ResultKind::SortedWrite, "capacity-exceeded", Some("effective_limit_exceeded"));
        }
        let new_member = !self.scores.contains_key(&(ns.to_string(), member_id.to_string()));
        // Like online, the legacy write refuses a new member once the index is full; it never trims.
        if new_member && self.index_len(ns) >= self.max_index_members as usize {
            return failed_with_reason(ResultKind::SortedWrite, "capacity-exceeded", Some("index_members"));
        }
        if new_member && self.index_bytes(ns) + member_id.len() as u64 + 8 > self.max_index_bytes {
            return failed_with_reason(ResultKind::SortedWrite, "capacity-exceeded", Some("index_bytes"));
        }
        if self.index_meta.contains_key(ns) && self.mixing_warned.insert(ns.to_string()) {
            self.emit_index_warning(index_mixing_warning(ns));
        }
        let changed = self.scores.insert((ns.to_string(), member_id.to_string()), score) != Some(score);
        HostPoll::Completed(HostValue::SortedWrite { changed, replayed: false })
    }

    fn get_score(&self, ns: &str, member_id: &str) -> HostPoll {
        HostPoll::Completed(HostValue::SortedScore(self.scores.get(&(ns.to_string(), member_id.to_string())).map(|score| score.to_string())))
    }

    fn remove_score(&mut self, ns: &str, member_id: &str) -> HostPoll {
        if index_ids_too_long(ns, member_id) {
            return failed_with_reason(ResultKind::SortedRemove, "capacity-exceeded", Some("effective_limit_exceeded"));
        }
        let removed = self.scores.remove(&(ns.to_string(), member_id.to_string())).is_some();
        HostPoll::Completed(HostValue::SortedRemove { removed, replayed: false })
    }

    fn ranked<'a>(&'a self, ns: &'a str, descending: bool) -> Vec<(&'a str, i64)> {
        let mut items: Vec<_> = self.scores.iter().filter(|((space, _), _)| space == ns).map(|((_, member), score)| (member.as_str(), *score)).collect();
        items.sort_by(|left, right| left.1.cmp(&right.1).then_with(|| left.0.cmp(right.0)));
        if descending { items.reverse(); }
        items
    }

    fn rank(&self, ns: &str, member_id: &str, descending: bool) -> HostPoll {
        let rank = self.ranked(ns, descending).iter().position(|(member, _)| *member == member_id).map(|index| index as u64 + 1);
        HostPoll::Completed(HostValue::SortedRank(rank))
    }

    fn range(&self, ns: &str, descending: bool, min_score: Option<&str>, max_score: Option<&str>) -> HostPoll {
        let min = min_score.and_then(|value| value.parse::<i64>().ok());
        let max = max_score.and_then(|value| value.parse::<i64>().ok());
        let items = self.ranked(ns, descending).into_iter().filter(|(_, score)| min.is_none_or(|min| *score >= min) && max.is_none_or(|max| *score <= max)).map(|(member, score)| (member.to_string(), score.to_string())).collect();
        HostPoll::Completed(HostValue::SortedPage { items, next_cursor: None })
    }

    fn enqueue(&mut self, ns: &str, payload_json: &[u8], mutation_id: Option<&str>, ttl: Option<u64>) -> HostPoll {
        if self.managed_allowlist.contains(ns)
            && !self.managed_ready.contains(ns)
            && !self.manual_queue_namespaces.contains(ns)
        {
            return failed_with_reason_and_mutation(ResultKind::QueueEnqueue, "conflict", Some("managed_queue_not_initialized"), mutation_id);
        }
        if !self.managed_ready.contains(ns) {
            self.manual_queue_namespaces.insert(ns.to_string());
        }
        if let Some(mutation_id) = mutation_id {
            let key = (ns.to_string(), mutation_id.to_string());
            let effective_ttl = ttl.unwrap_or(3_600_000);
            if let Some((stored_payload, stored_ttl, message_id, expires_at)) = self.queue_mutations.get(&key) {
                if stored_payload != payload_json || *stored_ttl != effective_ttl {
                    return failed(ResultKind::QueueEnqueue, "idempotency-mismatch");
                }
                return HostPoll::Completed(HostValue::QueueEnqueue {
                    message_id: message_id.clone(), expires_at: *expires_at, replayed: true,
                });
            }
        }
        let message_id = self.mutation_id();
        let expires_at = (self.now_ms.max(0) as u64).saturating_add(ttl.unwrap_or(3_600_000));
        self.queues.entry(ns.to_string()).or_default().push(QueueRecord {
            message_id: message_id.clone(), payload_json: payload_json.to_vec(), receipt: String::new(), expires_at,
            visible_until_millis: 0, managed_receipt: None,
        });
        if let Some(mutation_id) = mutation_id {
            self.queue_mutations.insert(
                (ns.to_string(), mutation_id.to_string()),
                (payload_json.to_vec(), ttl.unwrap_or(3_600_000), message_id.clone(), expires_at),
            );
        }
        HostPoll::Completed(HostValue::QueueEnqueue { message_id, expires_at, replayed: false })
    }

    fn receive(&mut self, ns: &str, mutation_id: Option<&str>, limit: u32, visibility: Option<u64>) -> HostPoll {
        if (self.managed_ready.contains(ns) || self.managed_allowlist.contains(ns))
            && !self.manual_queue_namespaces.contains(ns)
        {
            return failed_with_reason_and_mutation(ResultKind::QueueReceive, "conflict", Some("managed_queue_required"), mutation_id);
        }
        let visible_until = (self.now_ms.max(0) as u64).saturating_add(visibility.unwrap_or(30_000));
        let mut messages = Vec::new();
        if let Some(queue) = self.queues.get_mut(ns) {
            for record in queue.iter_mut().filter(|record| record.receipt.is_empty() && record.managed_receipt.is_none()).take(limit as usize) {
                record.receipt = format!("receipt-{}", record.message_id);
                messages.push(HostQueueMessage { message_id: record.message_id.clone(), payload_json: record.payload_json.clone(), receipt: record.receipt.clone(), visible_until, expires_at: record.expires_at });
            }
        }
        HostPoll::Completed(HostValue::QueueReceive { messages, replayed: false })
    }

    fn ack(&mut self, ns: &str, receipt: &str, mutation_id: Option<&str>) -> HostPoll {
        if (self.managed_ready.contains(ns) || self.managed_allowlist.contains(ns))
            && !self.manual_queue_namespaces.contains(ns)
        {
            return failed_with_reason_and_mutation(ResultKind::QueueAck, "conflict", Some("managed_queue_required"), mutation_id);
        }
        let Some(queue) = self.queues.get_mut(ns) else { return failed(ResultKind::QueueAck, "stale-receipt") };
        let Some(index) = queue.iter().position(|record| record.receipt == receipt) else { return failed(ResultKind::QueueAck, "stale-receipt") };
        queue.remove(index);
        HostPoll::Completed(HostValue::QueueAck { replayed: false })
    }
}

/// Bounded index writes. Same semantics as online: declared policy, UTC+8 periods, trim of the other end.
impl GameDataStore {
    #[cfg(test)]
    /// Local fixture: lower the platform limit so tests can fill an index.
    pub fn set_max_index_members(&mut self, limit: u32) {
        self.max_index_members = limit;
    }

    #[cfg(test)]
    /// Local fixture: lower the platform index size limit (bytes) so tests can reach it.
    pub fn set_max_index_bytes(&mut self, limit: u64) {
        self.max_index_bytes = limit;
    }

    #[cfg(test)]
    pub fn index_start_mut(&mut self, request: &HostIndexOperation) -> Result<u64, HostStartError> {
        self.index_start_for(DEFAULT_OWNER, request)
    }

    /// Start a bounded index operation whose completion is reported only to `owner`.
    pub fn index_start_for(&mut self, owner: u64, request: &HostIndexOperation) -> Result<u64, HostStartError> {
        let result = self.execute_index(request);
        Ok(self.finish_index(owner, result))
    }

    pub fn index_poll_mut(&mut self, id: u64) -> HostIndexPoll {
        self.index_operations.get(&id).cloned().unwrap_or(HostIndexPoll::Expired)
    }

    fn finish_index(&mut self, owner: u64, result: HostIndexPoll) -> u64 {
        let id = self.alloc();
        self.index_operations.insert(id, result);
        self.operation_owners.insert(id, owner);
        self.notify_async(id);
        id
    }

    fn resume_index_for(&mut self, owner: u64, recovery_id: u64) -> Result<u64, HostStartError> {
        let Some(saved) = self.index_recoveries.get(&recovery_id).cloned() else { return Err(HostStartError::RecoveryExpired) };
        if self.now_ms.max(0) as u64 >= saved.expires {
            self.index_recoveries.remove(&recovery_id);
            return Err(HostStartError::RecoveryExpired);
        }
        let result = match self.execute_index(&saved.request) {
            HostIndexPoll::Failed(error) if matches!(error.code.as_str(), "idempotency-expired" | "unavailable" | "rate-limited") => {
                let mut unknown = index_failure("outcome-unknown", None, index_mutation(&saved.request));
                unknown.recovery_id = Some(recovery_id);
                unknown.recovery_error = Some(cysj_room_sdk::RecoveryError { code: error.code, reason: error.reason });
                HostIndexPoll::Failed(unknown)
            }
            other => other,
        };
        Ok(self.finish_index(owner, result))
    }

    /// Whether a bounded write of this index used the mutation id, and the watermark of its evicted receipts.
    fn index_replay_of(&self, ns: &str, id: &str) -> (bool, Option<u64>) {
        self.index_receipts.get(ns).map_or((false, None), |state| (state.receipts.iter().any(|receipt| receipt.id == id), state.watermark))
    }

    /// Whether a legacy sorted write of this index used the mutation id, and the watermark of its evicted receipts.
    fn sorted_replay_of(&self, ns: &str, id: &str) -> (bool, Option<u64>) {
        self.receipts.get(&("sorted".to_string(), ns.to_string(), String::new()))
            .map_or((false, None), |state| (state.receipts.iter().any(|receipt| receipt.id == id), state.watermark))
    }

    fn index_len(&self, ns: &str) -> usize {
        self.scores.keys().filter(|(space, _)| space == ns).count()
    }

    /// Logical size of one index as online counts it: id bytes plus 8 per member.
    fn index_bytes(&self, ns: &str) -> u64 {
        self.scores.keys().filter(|(space, _)| space == ns).map(|(_, member)| member.len() as u64 + 8).sum()
    }

    /// A finished period leaves an empty index, as if the stored members had expired.
    fn expire_index_period(&mut self, ns: &str) {
        let now = self.now_ms;
        let Some(meta) = self.index_meta.get_mut(ns) else { return };
        if meta.period_end.is_none_or(|end| now < end) { return }
        meta.period_end = None;
        self.scores.retain(|(space, _), _| space != ns);
    }

    /// Idempotent execution of one bounded index request. A refused write leaves no receipt.
    fn execute_index(&mut self, request: &HostIndexOperation) -> HostIndexPoll {
        let (ns, supplied) = match request {
            HostIndexOperation::Limits => return HostIndexPoll::Completed(HostIndexValue::Limits { max_entries_limit: self.max_index_members }),
            HostIndexOperation::Put { ns, mutation_id, .. } | HostIndexOperation::Clear { ns, mutation_id } => (ns.clone(), mutation_id.clone()),
            _ => return HostIndexPoll::Failed(index_failure("unsupported-capability", None, None)),
        };
        let fail = |code: &str, reason: Option<&str>, mutation: Option<&str>| HostIndexPoll::Failed(index_failure(code, reason, mutation.map(str::to_string)));
        let window = self.dedupe_window_ms.filter(|w| (60_000..=86_400_000).contains(w));
        let Some(window) = window.filter(|_| (1..=256).contains(&self.max_dedupe_entries)) else {
            return fail("unavailable", Some("capabilities_unavailable"), None);
        };
        if let Some((code, reason, retry_after)) = self.next_write_failure.take().or_else(|| self.persistent_write_failure.clone()) {
            let mut failure = index_failure(&code, reason.as_deref(), supplied);
            failure.retry_after_ms = retry_after;
            return HostIndexPoll::Failed(failure);
        }
        let first = supplied.is_none();
        let id = supplied.unwrap_or_else(|| self.mutation_id());
        let parts: Vec<_> = id.split('.').collect();
        let issued = if parts.len() == 3 && parts[0] == "m1" && parts[2].len() == 32
            && parts[2].bytes().all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b)) {
            parts[1].parse::<u64>().ok()
        } else { None };
        let Some(issued) = issued else { return fail("invalid-argument", Some("mutation_id"), None) };
        let now = self.now_ms.max(0) as u64;
        if issued > now.saturating_add(30_000) { return fail("invalid-argument", Some("mutation_from_future"), Some(&id)) }
        if now >= issued.saturating_add(window) { return fail("idempotency-expired", Some("mutation_expired"), Some(&id)) }
        let mut normalized = request.clone();
        if let HostIndexOperation::Put { mutation_id, .. } | HostIndexOperation::Clear { mutation_id, .. } = &mut normalized {
            *mutation_id = Some(id.clone());
        }
        let (cross_seen, cross_watermark) = self.sorted_replay_of(&ns, &id);
        let before = self.data_path.as_ref().map(|_| (self.scores.clone(), self.index_meta.clone(), self.index_receipts.clone()));
        let state = self.index_receipts.entry(ns.clone()).or_default();
        if let Some(prior) = state.receipts.iter().find(|receipt| receipt.id == id) {
            if prior.request != normalized { return fail("idempotency-mismatch", None, Some(&id)) }
            let mut result = prior.result.clone();
            if let HostIndexPoll::Completed(HostIndexValue::Put { replayed, .. } | HostIndexValue::Clear { replayed, .. }) = &mut result {
                *replayed = true;
            }
            return result;
        }
        if cross_seen { return fail("idempotency-mismatch", None, Some(&id)) }
        if !first && state.watermark.max(cross_watermark).is_some_and(|watermark| issued <= watermark) {
            return fail("idempotency-expired", Some("receipt_evicted"), Some(&id));
        }
        let mut result = match &normalized {
            HostIndexOperation::Put { ns, member_id, score, policy, mode, .. } => self.index_put(ns, member_id, score, *policy, *mode),
            HostIndexOperation::Clear { ns, .. } => self.index_clear(ns),
            _ => unreachable!(),
        };
        if let HostIndexPoll::Failed(error) = &mut result {
            error.mutation_id = Some(id);
            return result;
        }
        let max_entries = self.max_dedupe_entries;
        let state = self.index_receipts.entry(ns).or_default();
        state.receipts.push_back(IndexReceipt { id: id.clone(), issued, request: normalized.clone(), result: result.clone() });
        while state.receipts.len() > max_entries {
            let evicted = state.receipts.pop_front().unwrap();
            state.watermark = Some(state.watermark.unwrap_or(0).max(evicted.issued));
        }
        if self.save_data().is_err() {
            if let Some((scores, index_meta, index_receipts)) = before {
                self.scores = scores; self.index_meta = index_meta; self.index_receipts = index_receipts;
            }
            return fail("unavailable", Some("local_storage_failed"), None);
        }
        if self.drop_next_response {
            self.drop_next_response = false;
            self.index_recoveries.retain(|_, saved| now < saved.expires);
            let mut unknown = index_failure("outcome-unknown", None, Some(id));
            if self.index_recoveries.len() < 64 {
                let recovery_id = self.alloc();
                self.index_recoveries.insert(recovery_id, IndexRecovery { request: normalized, expires: now.saturating_add(600_000).min(issued.saturating_add(window)) });
                unknown.recovery_id = Some(recovery_id);
            }
            return HostIndexPoll::Failed(unknown);
        }
        result
    }

    /// One declared write: adopt or check the declaration, start a new period, then keep at most max_entries.
    fn index_put(&mut self, ns: &str, member_id: &str, score: &str, policy: IndexPolicy, mode: HostIndexWriteMode) -> HostIndexPoll {
        let fail = |code: &str, reason: &str| HostIndexPoll::Failed(index_failure(code, Some(reason), None));
        let Ok(score) = score.parse::<i64>() else { return fail("invalid-argument", "integer_overflow") };
        if policy.max_entries == 0 { return fail("invalid-argument", "invalid_index_policy") }
        if policy.max_entries > self.max_index_members { return fail("invalid-argument", "index_max_entries_exceeds_limit") }
        if index_ids_too_long(ns, member_id) { return fail("capacity-exceeded", "effective_limit_exceeded") }
        let highest = policy.keep == IndexKeep::Highest;
        let declaration = format!(
            "v1:{}:{}",
            if highest { "highest" } else { "lowest" },
            match policy.period { IndexPeriod::Forever => "forever", IndexPeriod::Day => "day", IndexPeriod::Week => "week", IndexPeriod::Month => "month" },
        );
        // max_entries is not part of the declaration: it may change between versions.
        if self.index_meta.get(ns).is_some_and(|meta| meta.decl != declaration) {
            return fail("conflict", "index_declaration_mismatch");
        }
        let (period, period_end) = index_period(policy.period, self.now_ms);
        // An undeclared index is adopted as it is; only a declared one can enter a new period.
        let reset = self.index_meta.get(ns).is_some_and(|meta| meta.period != period);
        let better = |left: i64, right: i64| if highest { left > right } else { left < right };
        let key = (ns.to_string(), member_id.to_string());
        // A new period starts empty; it is cleared only once nothing below can refuse the write, as online.
        let old = if reset { None } else { self.scores.get(&key).copied() };
        let count = if reset { 0 } else { self.index_len(ns) };
        let max = policy.max_entries as usize;
        let (mut write, mut insert, mut late) = (false, false, 0);
        let mut evict: Vec<String> = Vec::new();
        match old {
            Some(old) => {
                write = if mode == HostIndexWriteMode::Best { better(score, old) } else { old != score };
                // Only an adopted legacy index or a lowered max_entries can be over the limit here.
                late = count.saturating_sub(max);
            }
            None if count < max => insert = true,
            None => {
                let excess = count - max + 1;
                let tail = self.worst_members(ns, highest, excess);
                // A tie with the last kept member never evicts it.
                insert = tail.len() == excess && better(score, tail[excess - 1].1);
                evict = tail.into_iter().enumerate().filter(|(index, _)| *index < excess - 1 || insert).map(|(_, (member, _))| member).collect();
            }
        }
        if insert {
            let freed: u64 = evict.iter().map(|member| member.len() as u64 + 8).sum();
            let size = if reset { 0 } else { self.index_bytes(ns) } - freed + member_id.len() as u64 + 8;
            if size > self.max_index_bytes { return fail("capacity-exceeded", "index_bytes") }
        }
        if reset { self.scores.retain(|(space, _), _| space != ns); }
        for member in &evict { self.scores.remove(&(ns.to_string(), member.clone())); }
        if write || insert { self.scores.insert(key.clone(), score); }
        // Worst first: either the members pushed out by this insert, or the late trim of an over-full index.
        let mut evicted = evict;
        if late > 0 {
            for (member, _) in self.worst_members(ns, highest, late) {
                self.scores.remove(&(ns.to_string(), member.clone()));
                evicted.push(member);
            }
        }
        let trimmed = evicted.len();
        let cutoff = self.worst_members(ns, highest, 1).first().map(|(_, score)| *score);
        if trimmed > 0 && self.eviction_warned.insert((ns.to_string(), self.now_ms.div_euclid(HOUR_MS))) {
            self.emit_index_warning(index_eviction_warning(ns, trimmed, policy.max_entries, cutoff, &evicted));
        }
        if mode == HostIndexWriteMode::Replace && old.is_none() && !insert && trimmed == 0
            && self.eviction_warned.insert((format!("not-retained:{ns}"), self.now_ms.div_euclid(HOUR_MS)))
        {
            self.emit_index_warning(index_not_retained_warning(ns, policy.max_entries, cutoff));
        }
        evicted.truncate(INDEX_EVICTED_MAX);
        self.index_meta.insert(ns.to_string(), IndexMeta { decl: declaration, period, period_end });
        let stored = self.scores.get(&key).copied();
        let rank = stored.and_then(|_| self.ranked(ns, highest).iter().position(|(member, _)| *member == member_id)).map_or(0, |index| index as u64 + 1);
        HostIndexPoll::Completed(HostIndexValue::Put {
            changed: write || insert,
            replayed: false,
            retained: stored.is_some(),
            score: stored.unwrap_or(0).to_string(),
            rank,
            count: self.index_len(ns) as u64,
            max_entries: policy.max_entries,
            trimmed: trimmed as u32,
            period_reset: reset,
            evicted,
            cutoff: cutoff.map(|score| score.to_string()),
        })
    }

    /// The `count` members furthest from the kept end, worst first.
    fn worst_members(&self, ns: &str, highest: bool, count: usize) -> Vec<(String, i64)> {
        self.ranked(ns, !highest).into_iter().take(count).map(|(member, score)| (member.to_string(), score)).collect()
    }

    /// Remove every member and the declaration; works on an undeclared index too.
    fn index_clear(&mut self, ns: &str) -> HostIndexPoll {
        self.expire_index_period(ns);
        let removed = self.index_len(ns) as u64;
        self.scores.retain(|(space, _), _| space != ns);
        self.index_meta.remove(ns);
        HostIndexPoll::Completed(HostIndexValue::Clear { removed, replayed: false })
    }
}

fn index_mutation(request: &HostIndexOperation) -> Option<String> {
    match request {
        HostIndexOperation::Put { mutation_id, .. } | HostIndexOperation::Clear { mutation_id, .. } => mutation_id.clone(),
        _ => None,
    }
}

fn index_failure(code: &str, reason: Option<&str>, mutation_id: Option<String>) -> HostFailure {
    HostFailure {
        code: code.into(),
        request_id: "local".into(),
        reason: reason.map(str::to_string),
        mutation_id,
        retry_after_ms: None,
        recovery_id: None,
        // Ignored for bounded index handles.
        result_kind: ResultKind::SortedWrite,
        recovery_error: None,
    }
}

trait CloneUpdate {
    fn cloned_update(&self) -> Option<Stored>;
}

impl CloneUpdate for Option<&Stored> {
    fn cloned_update(&self) -> Option<Stored> {
        match self {
            Some(Stored::Update { request_ns, request_key, read_generation, attempts, proposed, read, terminal }) => Some(Stored::Update {
                request_ns: request_ns.clone(),
                request_key: request_key.clone(),
                read_generation: *read_generation,
                attempts: *attempts,
                proposed: *proposed,
                read: read.clone(),
                terminal: terminal.clone(),
            }),
            _ => None,
        }
    }
}

#[cfg(test)]
mod managed_queue_tests {
    use super::*;

    #[test]
    fn ensure_rechecks_remote_definition_before_committing_candidate() {
        let mut game = GameDataStore::new();
        game.configure_managed_queue_namespaces(&["queue".into()]);
        game.sync_managed_queue_registrations(&[HostQueueRegistration {
            namespace: "queue".into(), handler_id: "candidate".into(), compat_version: 1,
        }]).unwrap();
        game.managed_definitions.insert("queue".into(), ("remote".into(), 2));
        game.advance_managed_queue_ensures();
        assert!(!game.managed_queue_is_ready("queue"));
        assert_eq!(game.managed_queue_definition("queue"), Some(("remote", 2)));
    }
}

/// Whether serialized JSON is above the Room cost limit (or the 1 MiB raw size), as online checks it.
pub fn exceeds_room_cost(bytes: &[u8]) -> bool {
    bytes.len() > ROOM_JSON_COST_MAX || room_json_cost(bytes, ROOM_JSON_COST_MAX).is_none()
}

/// At most this many evicted member ids are listed in one write result; `trimmed` stays the full count.
pub const INDEX_EVICTED_MAX: usize = 100;
const HOUR_MS: i64 = 3_600_000;

/// Local mirror of the online warn event for a list write whose new member did not get in.
pub fn index_not_retained_warning(ns: &str, max_entries: u32, cutoff: Option<i64>) -> String {
    let cutoff = cutoff.map_or_else(|| "none".to_string(), |score| score.to_string());
    format!(
        "builda-room-mock WARN game_data_index_member_not_retained ns={ns} max_entries={max_entries} cutoff={cutoff} \
         The bounded list is full and this new member's score does not beat the last one kept, so it was not stored \
         (result.retained is false, no error is raised). Online the same write is recorded as a warn-level gamedata.index_put \
         platform event. Score list entries so newer ones rank higher (for example by time), raise max_entries, or remove \
         entries that no longer apply. Shown at most once per index per hour."
    )
}

/// Local mirror of the online warn-level `gamedata.index_put` event. It never changes the write result.
pub fn index_eviction_warning(ns: &str, trimmed: usize, max_entries: u32, cutoff: Option<i64>, evicted: &[String]) -> String {
    let cutoff = cutoff.map_or_else(|| "none".to_string(), |score| score.to_string());
    let shown = evicted.iter().take(5).cloned().collect::<Vec<_>>().join(",");
    format!(
        "builda-room-mock WARN game_data_index_members_evicted ns={ns} trimmed={trimmed} max_entries={max_entries} \
         cutoff={cutoff} evicted={shown} \
         This write pushed {trimmed} member(s) out of the bounded index to stay within max_entries; they are no longer listed \
         and no error is raised. result.evicted lists the pushed-out ids (up to 100) so you can clean up linked data; \
         result.cutoff is the worst score still kept. Online the same write is recorded as a warn-level gamedata.index_put \
         platform event. Raise max_entries if these members must stay, and never use a bounded index for a list that must not \
         lose anyone. Shown at most once per index per hour."
    )
}

/// One-time local warning when the legacy write targets a namespace that has a bounded declaration.
pub fn index_mixing_warning(ns: &str) -> String {
    format!(
        "builda-room-mock WARN game_data_index_mixed_writes ns={ns} \
         The legacy sorted_index().set_score wrote to an index that has a bounded_index declaration. \
         Mixing legacy and bounded writes on one index is your choice, but legacy writes ignore max_entries and period; \
         a period reset will drop them. Shown once per index."
    )
}

/// Local warning text for a Game Data object that is approaching the online limits.
pub fn object_size_warning(ns: &str, key: &str, bytes: usize, cost: usize) -> String {
    format!(
        "builda-room-mock WARN game_data_object_large ns={ns} key={key} bytes={bytes} room_cost={cost} \
         limits: stored {OBJECT_JSON_MAX_BYTES} bytes, room cost {ROOM_JSON_COST_MAX}. \
         An object that grows with players, listings, trades or time becomes unreadable online; \
         split it into one object per entity (see room-game-data.md \"Size limits\"). \
         This is a heuristic local check, not proof of online capacity."
    )
}

fn failed(kind: ResultKind, code: &str) -> HostPoll {
    failed_with_reason(kind, code, None)
}

fn failed_with_reason(kind: ResultKind, code: &str, reason: Option<&str>) -> HostPoll {
    failed_with_reason_and_mutation(kind, code, reason, None)
}

fn failed_with_reason_and_mutation(
    kind: ResultKind,
    code: &str,
    reason: Option<&str>,
    mutation_id: Option<&str>,
) -> HostPoll {
    HostPoll::Failed(HostFailure {
        code: code.into(),
        request_id: "local".into(),
        reason: reason.map(str::to_string),
        mutation_id: mutation_id.map(str::to_string),
        retry_after_ms: None,
        recovery_id: None,
        result_kind: kind,
        recovery_error: None,
    })
}

#[cfg(test)]
mod replay_tests {
    use super::*;
    const NOW: i64 = 1_700_000_000_000;
    fn fixture() -> GameDataStore {
        let mut store = GameDataStore::new();
        store.set_now(NOW);
        store.dedupe_window_ms = Some(60_000);
        store.max_dedupe_entries = 2;
        store
    }
    fn add(id: Option<u64>) -> HostOperation {
        HostOperation::CountersAdd { ns: "wallet".into(), key: "coins".into(), delta: "1".into(),
            mutation_id: id.map(|n| format!("m1.{NOW}.{n:032x}")), min: None, max: None }
    }
    fn failure(result: HostPoll) -> HostFailure {
        match result { HostPoll::Failed(e) => e, other => panic!("expected failure: {other:?}") }
    }
    #[test]
    fn save_failure_rolls_back_write_and_receipt() {
        let dir = std::env::temp_dir().join(format!("room-mock-game-failure-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("game.json");
        let mut store = fixture();
        store.enable_persistence(path.clone()).unwrap();
        std::fs::create_dir(&path).unwrap();
        assert_eq!(failure(store.execute(&add(Some(1)))).code, "unavailable");
        assert_eq!(failure(store.execute(&add(Some(1)))).code, "unavailable");
        std::fs::remove_dir(&path).unwrap();
        assert!(matches!(store.execute(&add(Some(1))), HostPoll::Completed(HostValue::CounterWrite { ref value, .. }) if value == "1"));
        std::fs::remove_dir_all(dir).unwrap();
    }
    #[test]
    fn saved_game_data_survives_restart_and_old_write_ids_are_not_reapplied() {
        let dir = std::env::temp_dir().join(format!("room-mock-game-{}", uuid::Uuid::new_v4()));
        let path = dir.join("game.json");
        let mut first = fixture();
        first.enable_persistence(path.clone()).unwrap();
        assert!(matches!(first.execute(&add(Some(1))), HostPoll::Completed(_)));
        assert!(matches!(first.execute(&HostOperation::ObjectsCreate { ns: "world".into(), key: "object".into(), value_json: br#"{"a":1}"#.to_vec(), mutation_id: None }), HostPoll::Completed(_)));
        assert!(matches!(first.execute(&HostOperation::SortedSetScore { ns: "board".into(), member_id: "alice".into(), score: "42".into(), mutation_id: None }), HostPoll::Completed(_)));
        drop(first);
        let mut second = fixture();
        second.enable_persistence(path).unwrap();
        assert!(matches!(second.read_counter("wallet", "coins"), HostPoll::Completed(HostValue::CounterRead(HostCounter::Present { ref value, .. })) if value == "1"));
        assert!(matches!(second.object_found("world", "object"), HostFound::Present { ref value_json, .. } if value_json == br#"{"a":1}"#));
        assert!(matches!(second.get_score("board", "alice"), HostPoll::Completed(HostValue::SortedScore(Some(ref value))) if value == "42"));
        assert_eq!(failure(second.execute(&add(Some(1)))).code, "idempotency-expired");
        assert!(matches!(second.execute(&add(None)), HostPoll::Completed(HostValue::CounterWrite { ref value, .. }) if value == "2"));
        std::fs::remove_dir_all(dir).unwrap();
    }
    #[test]
    fn eviction_preserves_unknown_without_reapplying_and_freezes_recovery_deadline() {
        let mut store = fixture();
        store.drop_next_response = true;
        let first = failure(store.execute(&add(Some(1))));
        assert_eq!(first.code, "outcome-unknown");
        let handle = first.recovery_id.unwrap();
        for _ in 0..300 { assert!(matches!(store.execute(&add(None)), HostPoll::Completed(_))); }
        let expired = failure(store.execute(&add(Some(1))));
        assert_eq!(expired.code, "idempotency-expired");
        assert_eq!(expired.recovery_id, None);
        assert_eq!(expired.recovery_error, None);
        store.dedupe_window_ms = Some(900_000);
        let op = store.resume_mut(handle, 5000).unwrap();
        let unknown = failure(store.poll_mut(op));
        assert_eq!(unknown.code, "outcome-unknown");
        assert_eq!(unknown.recovery_id, Some(handle));
        assert_eq!(unknown.mutation_id, first.mutation_id);
        assert_eq!(unknown.recovery_error.unwrap().code, "idempotency-expired");
        assert!(matches!(store.read_counter("wallet", "coins"), HostPoll::Completed(HostValue::CounterRead(HostCounter::Present { value, .. })) if value == "301"));
        store.set_now(NOW + 60_000);
        assert_eq!(store.resume_mut(handle, 5000), Err(HostStartError::RecoveryExpired));
    }
    #[test]
    fn retained_decisions_replay_and_bind_method_and_parameters() {
        let mut store = fixture();
        store.execute(&add(Some(1)));
        store.execute(&add(Some(2)));
        assert!(matches!(store.execute(&add(Some(1))), HostPoll::Completed(HostValue::CounterWrite { value, result }) if value == "1" && result.replayed));
        let mut changed = add(Some(1));
        if let HostOperation::CountersAdd { delta, .. } = &mut changed { *delta = "2".into(); }
        assert_eq!(failure(store.execute(&changed)).code, "idempotency-mismatch");
        let mut rejected = add(None);
        if let HostOperation::CountersAdd { max, mutation_id, .. } = &mut rejected {
            *max = Some("0".into()); *mutation_id = Some(format!("m1.{NOW}.{:032x}", 3));
        }
        assert_eq!(failure(store.execute(&rejected)).reason.as_deref(), Some("value_out_of_range"));
        let mut lower = add(None);
        if let HostOperation::CountersAdd { delta, .. } = &mut lower { *delta = "-10".into(); }
        store.execute(&lower);
        assert_eq!(failure(store.execute(&rejected)).reason.as_deref(), Some("value_out_of_range"));
    }
    #[test]
    fn index_receipts_are_shared_and_removal_keeps_watermark() {
        let mut store = fixture();
        let original = HostOperation::SortedSetScore { ns: "board".into(), member_id: "a".into(), score: "10".into(), mutation_id: Some(format!("m1.{NOW}.{:032x}", 1)) };
        store.execute(&original);
        store.execute(&HostOperation::SortedSetScore { ns: "board".into(), member_id: "b".into(), score: "20".into(), mutation_id: None });
        store.execute(&HostOperation::SortedRemove { ns: "board".into(), member_id: "a".into(), mutation_id: None });
        assert_eq!(failure(store.execute(&original)).code, "idempotency-expired");
        assert_eq!(store.get_score("board", "a"), HostPoll::Completed(HostValue::SortedScore(None)));
    }
    #[test]
    fn capabilities_fail_closed_and_expiry_precedes_replay() {
        let mut store = fixture();
        store.execute(&add(Some(1)));
        store.set_now(NOW + 60_000);
        assert_eq!(failure(store.execute(&add(Some(1)))).code, "idempotency-expired");
        store.dedupe_window_ms = None;
        assert_eq!(failure(store.execute(&add(None))).code, "unavailable");
        assert!(matches!(store.read_counter("wallet", "coins"), HostPoll::Completed(_)));
    }
    #[test]
    fn transient_failure_fixture_preserves_retry_hint_without_writing() {
        let mut store = fixture();
        store.next_write_failure = Some(("rate-limited".into(), None, Some(300)));
        let error = failure(store.execute(&add(Some(1))));
        assert_eq!(error.code, "rate-limited");
        assert_eq!(error.retry_after_ms, Some(300));
        assert!(matches!(store.execute(&add(Some(1))), HostPoll::Completed(HostValue::CounterWrite { value, .. }) if value == "1"));
    }
    #[test]
    fn persistent_limits_keep_reason_without_writing_or_becoming_timeouts() {
        let mut store = fixture();
        for reason in ["game_write_limit", "key_write_limit", "circuit_open", "replica_busy", "quota_wait_too_long", "quota_queue_full", "quota_deadline_short", "quota_replica_memory", "quota_shutdown"] {
            store.persistent_write_failure = Some(("rate-limited".into(), Some(reason.into()), Some(300)));
            for _ in 0..2 {
                let error = failure(store.execute(&add(Some(1))));
                assert_eq!(error.code, "rate-limited");
                assert_eq!(error.reason.as_deref(), Some(reason));
                assert_eq!(error.retry_after_ms, Some(300));
            }
            assert!(matches!(store.read_counter("wallet", "coins"), HostPoll::Completed(HostValue::CounterRead(HostCounter::Absent { .. }))));
            store.persistent_write_failure = None;
        }
        assert!(matches!(store.execute(&add(Some(1))), HostPoll::Completed(HostValue::CounterWrite { value, .. }) if value == "1"));
    }
    #[test]
    fn a_limit_while_resuming_unknown_preserves_original_recovery() {
        let mut store = fixture();
        store.drop_next_response = true;
        let first = failure(store.execute(&add(Some(1))));
        let handle = first.recovery_id.unwrap();
        store.persistent_write_failure = Some(("rate-limited".into(), Some("key_write_limit".into()), Some(300)));
        let op = store.resume_mut(handle, 5000).unwrap();
        let unknown = failure(store.poll_mut(op));
        assert_eq!(unknown.code, "outcome-unknown");
        assert_eq!(unknown.recovery_id, Some(handle));
        let recovery = unknown.recovery_error.unwrap();
        assert_eq!(recovery.code, "rate-limited");
        assert_eq!(recovery.reason.as_deref(), Some("key_write_limit"));
        store.persistent_write_failure = None;
        let op = store.resume_mut(handle, 5000).unwrap();
        assert!(matches!(store.poll_mut(op), HostPoll::Completed(HostValue::CounterWrite { value, .. }) if value == "1"));
    }
    #[test]
    fn shortened_service_window_does_not_erase_live_unknown_recovery() {
        let mut store = fixture();
        store.dedupe_window_ms = Some(900_000);
        store.drop_next_response = true;
        let original = failure(store.execute(&add(Some(1))));
        let handle = original.recovery_id.unwrap();
        store.dedupe_window_ms = Some(60_000);
        store.set_now(NOW + 60_000);
        let op = store.resume_mut(handle, 5000).unwrap();
        let unknown = failure(store.poll_mut(op));
        assert_eq!(unknown.code, "outcome-unknown");
        assert_eq!(unknown.recovery_id, Some(handle));
        assert_eq!(unknown.recovery_error.unwrap().code, "idempotency-expired");
    }
    #[test]
    fn counter_overflow_is_invalid_argument_with_reason() {
        let mut store = fixture();
        let mut max = add(None);
        if let HostOperation::CountersAdd { delta, .. } = &mut max { *delta = i64::MAX.to_string(); }
        store.execute(&max);
        let error = failure(store.execute(&add(None)));
        assert_eq!(error.code, "invalid-argument");
        assert_eq!(error.reason.as_deref(), Some("integer_overflow"));
    }

    fn set(key: &str, value_json: Vec<u8>) -> HostOperation {
        HostOperation::ObjectsSet { ns: "market".into(), key: key.into(), value_json, mutation_id: None }
    }

    #[test]
    fn object_size_limits_match_online_and_warn_once() {
        let mut store = fixture();
        assert!(matches!(store.execute(&set("small", br#"{"price":10}"#.to_vec())), HostPoll::Completed(_)));
        assert!(!store.size_warning_emitted("market", "small"));

        // Stored size: 49% of the stored limit does not warn, just above 50% does.
        let below = format!("{{\"note\":\"{}\"}}", "x".repeat(OBJECT_JSON_MAX_BYTES * 49 / 100));
        assert!(matches!(store.execute(&set("below", below.into_bytes())), HostPoll::Completed(_)));
        assert!(!store.size_warning_emitted("market", "below"));
        let medium = format!("{{\"note\":\"{}\"}}", "x".repeat(WARN_OBJECT_BYTES + 16));
        assert!(matches!(store.execute(&set("medium", medium.clone().into_bytes())), HostPoll::Completed(_)));
        assert!(store.size_warning_emitted("market", "medium"));
        // Room cost: about 49% of the cost limit does not warn, just above 50% does.
        let cheap = format!("{{\"ids\":[{}]}}", vec!["1"; 3_900].join(","));
        assert!(room_json_cost(cheap.as_bytes(), ROOM_JSON_COST_MAX).unwrap() < WARN_ROOM_JSON_COST);
        assert!(matches!(store.execute(&set("cheap", cheap.into_bytes())), HostPoll::Completed(_)));
        assert!(!store.size_warning_emitted("market", "cheap"));
        let costly = format!("{{\"ids\":[{}]}}", vec!["1"; 4_100].join(","));
        assert!(room_json_cost(costly.as_bytes(), ROOM_JSON_COST_MAX).unwrap() > WARN_ROOM_JSON_COST);
        assert!(matches!(store.execute(&set("costly", costly.into_bytes())), HostPoll::Completed(_)));
        assert!(store.size_warning_emitted("market", "costly"));

        // 10,000 small numbers: about 20 KiB stored, but well above the Room cost limit.
        let many = format!("{{\"ids\":[{}]}}", vec!["1"; 10_000].join(","));
        assert!(many.len() < OBJECT_JSON_MAX_BYTES);
        // Like online, it is refused when the operation starts, with no reason.
        assert_eq!(store.start_mut(&set("catalog", many.clone().into_bytes())), Err(HostStartError::CapacityExceeded));
        // An update proposing it is refused and ends as callback-failed.
        let id = store.start_mut(&HostOperation::ObjectsUpdate { ns: "market".into(), key: "catalog".into(), max_attempts: 3 }).unwrap();
        assert_eq!(store.propose_mut(id, 1, HostProposal::Object(many.into_bytes())), Err(HostProposeError::InvalidProposal));
        assert_eq!(failure(store.poll_mut(id)).code, "callback-failed");
        assert!(matches!(store.object_found("market", "catalog"), HostFound::Absent { .. }));

        let huge = format!("{{\"blob\":\"{}\"}}", "y".repeat(OBJECT_JSON_MAX_BYTES));
        assert_eq!(failure(store.execute(&set("huge", huge.into_bytes()))).reason.as_deref(), Some("object_limit_exceeded"));
    }

    #[test]
    fn room_json_cost_counts_values_and_string_bytes() {
        assert_eq!(room_json_cost(br#"{}"#, ROOM_JSON_COST_MAX), Some(2 + 128));
        assert_eq!(room_json_cost(br#"{"a":1}"#, ROOM_JSON_COST_MAX), Some(7 + 128 + 128 + 2 * 2 + 128));
        assert_eq!(room_json_cost(br#"[1,2]"#, 10), None);
    }
}

#[cfg(test)]
mod bounded_index_tests {
    use super::*;

    // 2026-11-25 12:00 UTC+8, a Wednesday.
    const NOON: i64 = 1_795_579_200_000;
    const HOUR: i64 = 3_600_000;
    const DAY: i64 = 24 * HOUR;

    const TOP3: IndexPolicy = IndexPolicy { keep: IndexKeep::Highest, max_entries: 3, period: IndexPeriod::Forever };

    fn fixture() -> GameDataStore {
        let mut store = GameDataStore::new();
        store.set_now(NOON);
        store
    }

    struct Put {
        changed: bool,
        replayed: bool,
        retained: bool,
        score: String,
        rank: u64,
        count: u64,
        trimmed: u32,
        period_reset: bool,
    }

    fn run(store: &mut GameDataStore, request: HostIndexOperation) -> HostIndexPoll {
        let id = store.index_start_mut(&request).expect("start");
        store.index_poll_mut(id)
    }

    fn put_with(store: &mut GameDataStore, ns: &str, policy: IndexPolicy, member: &str, score: i64, mode: HostIndexWriteMode, id: Option<u64>) -> HostIndexPoll {
        run(store, HostIndexOperation::Put {
            ns: ns.into(), member_id: member.into(), score: score.to_string(),
            mutation_id: id.map(|n| format!("m1.{NOON}.{n:032x}")), policy, mode,
        })
    }

    fn put(store: &mut GameDataStore, ns: &str, policy: IndexPolicy, member: &str, score: i64) -> Put {
        match put_with(store, ns, policy, member, score, HostIndexWriteMode::Best, None) {
            HostIndexPoll::Completed(HostIndexValue::Put { changed, replayed, retained, score, rank, count, trimmed, period_reset, .. }) => {
                Put { changed, replayed, retained, score, rank, count, trimmed, period_reset }
            }
            other => panic!("expected a put result, got {other:?}"),
        }
    }

    fn refusal(result: HostIndexPoll) -> (String, Option<String>) {
        match result {
            HostIndexPoll::Failed(error) => (error.code, error.reason),
            other => panic!("expected a failure, got {other:?}"),
        }
    }

    /// Members from the highest score down.
    fn members(store: &mut GameDataStore, ns: &str) -> Vec<String> {
        match store.execute(&HostOperation::SortedRange { ns: ns.into(), order_descending: Some(true), min_score: None, max_score: None, limit: None, cursor: None }) {
            HostPoll::Completed(HostValue::SortedPage { items, .. }) => items.into_iter().map(|(member, score)| format!("{member}:{score}")).collect(),
            other => panic!("expected a page, got {other:?}"),
        }
    }

    fn legacy_set(store: &mut GameDataStore, ns: &str, member: &str, score: i64) -> HostPoll {
        store.execute(&HostOperation::SortedSetScore { ns: ns.into(), member_id: member.into(), score: score.to_string(), mutation_id: None })
    }

    #[test]
    fn a_full_highest_index_trims_the_lowest_and_a_tie_never_evicts_an_incumbent() {
        let mut store = fixture();
        for (member, score) in [("m1", 10), ("m2", 20), ("m3", 30)] {
            let result = put(&mut store, "board", TOP3, member, score);
            assert!(result.changed && result.retained && result.trimmed == 0);
        }
        // Equal to the last place: stays out, whether its name sorts before or after the incumbent.
        for member in ["a0", "z9"] {
            let result = put(&mut store, "board", TOP3, member, 10);
            assert!(!result.changed && !result.retained);
            assert_eq!((result.rank, result.score.as_str(), result.trimmed, result.count), (0, "0", 0, 3));
        }
        assert_eq!(members(&mut store, "board"), ["m3:30", "m2:20", "m1:10"]);
        let entered = put(&mut store, "board", TOP3, "new", 25);
        assert!(entered.changed && entered.retained);
        assert_eq!((entered.rank, entered.trimmed, entered.count), (2, 1, 3));
        assert_eq!(members(&mut store, "board"), ["m3:30", "new:25", "m2:20"]);
        assert!(!put(&mut store, "board", TOP3, "low", 5).retained);
    }

    #[test]
    fn a_lowest_index_keeps_the_smallest_scores_and_ranks_from_the_low_end() {
        let mut store = fixture();
        let fastest = IndexPolicy { keep: IndexKeep::Lowest, max_entries: 2, period: IndexPeriod::Forever };
        put(&mut store, "race", fastest, "a", 300);
        put(&mut store, "race", fastest, "b", 200);
        assert!(!put(&mut store, "race", fastest, "c", 300).retained);
        let entered = put(&mut store, "race", fastest, "d", 100);
        assert_eq!((entered.retained, entered.rank, entered.trimmed), (true, 1, 1));
        assert_eq!(members(&mut store, "race"), ["b:200", "d:100"]);
    }

    #[test]
    fn best_keeps_the_better_score_and_replace_always_overwrites() {
        let mut store = fixture();
        put(&mut store, "high", TOP3, "p", 50);
        assert!(!put(&mut store, "high", TOP3, "p", 40).changed);
        assert!(!put(&mut store, "high", TOP3, "p", 50).changed);
        assert!(put(&mut store, "high", TOP3, "p", 60).changed);
        assert_eq!(members(&mut store, "high"), ["p:60"]);
        let low = IndexPolicy { keep: IndexKeep::Lowest, ..TOP3 };
        put(&mut store, "low", low, "p", 50);
        assert!(!put(&mut store, "low", low, "p", 60).changed);
        assert!(put(&mut store, "low", low, "p", 40).changed);
        assert_eq!(members(&mut store, "low"), ["p:40"]);
        assert!(matches!(
            put_with(&mut store, "high", TOP3, "p", 1, HostIndexWriteMode::Replace, None),
            HostIndexPoll::Completed(HostIndexValue::Put { changed: true, ref score, .. }) if score == "1"
        ));
        assert_eq!(members(&mut store, "high"), ["p:1"]);
    }

    #[test]
    fn periods_follow_the_fixed_utc8_calendar() {
        // Unix ms of a UTC+8 wall-clock hour, from days since 1970-01-01.
        let utc8 = |days: i64, hour: i64| days * DAY + (hour - 8) * HOUR;
        let (nov25, nov23, nov30, dec1) = (20_782, 20_780, 20_787, 20_788);
        assert_eq!(utc8(nov25, 12), NOON);
        assert_eq!(index_period(IndexPeriod::Forever, NOON), ("0".to_string(), None));
        // Day: 00:00 UTC+8.
        assert_eq!(index_period(IndexPeriod::Day, NOON).1, Some(utc8(nov25 + 1, 0)));
        assert_eq!(index_period(IndexPeriod::Day, utc8(nov25, 0)).0, index_period(IndexPeriod::Day, utc8(nov25, 23)).0);
        assert_ne!(index_period(IndexPeriod::Day, utc8(nov25, 23)).0, index_period(IndexPeriod::Day, utc8(nov25 + 1, 0)).0);
        // Week: Monday 00:00 UTC+8. 2026-11-23 is a Monday.
        assert_eq!(index_period(IndexPeriod::Week, NOON).1, Some(utc8(nov30, 0)));
        assert_eq!(index_period(IndexPeriod::Week, utc8(nov23, 0)).0, index_period(IndexPeriod::Week, utc8(nov30 - 1, 23)).0);
        assert_ne!(index_period(IndexPeriod::Week, utc8(nov23 - 1, 23)).0, index_period(IndexPeriod::Week, utc8(nov23, 0)).0);
        // Month: 1st 00:00 UTC+8.
        assert_eq!(index_period(IndexPeriod::Month, NOON), ((2026 * 12 + 10).to_string(), Some(utc8(dec1, 0))));
        assert_ne!(index_period(IndexPeriod::Month, utc8(dec1 - 1, 23)).0, index_period(IndexPeriod::Month, utc8(dec1, 0)).0);
        // Leap February 2028 ends on the 29th; 2028-02-01 is day 21215 and 2028-03-01 is day 21244.
        assert_eq!(index_period(IndexPeriod::Month, utc8(21_215, 5)), ((2028 * 12 + 1).to_string(), Some(utc8(21_244, 0))));
        // Year boundary: 2027-01-01 is day 20819.
        assert_eq!(index_period(IndexPeriod::Month, utc8(20_818, 23)), ((2026 * 12 + 11).to_string(), Some(utc8(20_819, 0))));
        assert_eq!(index_period(IndexPeriod::Month, utc8(20_819, 0)).0, (2027 * 12).to_string());
    }

    #[test]
    fn a_new_period_starts_from_an_empty_index_and_reads_see_the_expiry() {
        let mut store = fixture();
        let daily = IndexPolicy { period: IndexPeriod::Day, ..TOP3 };
        put(&mut store, "daily", daily, "a", 10);
        put(&mut store, "daily", daily, "b", 20);
        store.set_now(NOON + 11 * HOUR);
        assert!(!put(&mut store, "daily", daily, "c", 5).period_reset);
        assert_eq!(members(&mut store, "daily").len(), 3);
        // 00:00 UTC+8 the next day: reads are empty even before any write.
        store.set_now(NOON + 12 * HOUR);
        assert!(members(&mut store, "daily").is_empty());
        let first = put(&mut store, "daily", daily, "d", 1);
        assert!(first.period_reset && first.retained);
        assert_eq!((first.rank, first.count), (1, 1));
        assert!(!put(&mut store, "daily", daily, "e", 2).period_reset);
        // A forever index never resets.
        put(&mut store, "all", TOP3, "a", 1);
        store.set_now(NOON + 400 * DAY);
        assert!(!put(&mut store, "all", TOP3, "b", 2).period_reset);
        assert_eq!(members(&mut store, "all"), ["b:2", "a:1"]);
    }

    #[test]
    fn a_different_keep_or_period_is_refused_without_touching_data_and_max_entries_may_change() {
        let mut store = fixture();
        for (member, score) in [("a", 1), ("b", 2), ("c", 3)] { put(&mut store, "board", TOP3, member, score); }
        for policy in [IndexPolicy { keep: IndexKeep::Lowest, ..TOP3 }, IndexPolicy { period: IndexPeriod::Week, ..TOP3 }] {
            let refused = put_with(&mut store, "board", policy, "x", 99, HostIndexWriteMode::Best, Some(1));
            assert_eq!(refusal(refused), ("conflict".into(), Some("index_declaration_mismatch".into())));
        }
        assert_eq!(members(&mut store, "board"), ["c:3", "b:2", "a:1"]);
        // The refused id left no receipt: the same id works with the right declaration.
        assert!(matches!(
            put_with(&mut store, "board", TOP3, "x", 99, HostIndexWriteMode::Best, Some(1)),
            HostIndexPoll::Completed(HostIndexValue::Put { retained: true, replayed: false, .. })
        ));
        put(&mut store, "board", IndexPolicy { max_entries: 5, ..TOP3 }, "y", 50);
        assert_eq!(members(&mut store, "board").len(), 4);
        let lowered = put(&mut store, "board", IndexPolicy { max_entries: 2, ..TOP3 }, "x", 99);
        assert_eq!((lowered.trimmed, lowered.count), (2, 2));
        assert_eq!(members(&mut store, "board"), ["x:99", "y:50"]);
    }

    #[test]
    fn the_first_declared_write_adopts_an_undeclared_index_without_clearing_it() {
        let mut store = fixture();
        for (member, score) in [("a", 1), ("b", 2), ("c", 3), ("d", 4), ("e", 5)] { legacy_set(&mut store, "old", member, score); }
        let adopted = put(&mut store, "old", TOP3, "f", 6);
        assert!(!adopted.period_reset && adopted.retained);
        assert_eq!((adopted.trimmed, adopted.count), (3, 3));
        assert_eq!(members(&mut store, "old"), ["f:6", "e:5", "d:4"]);
        legacy_set(&mut store, "week", "a", 1);
        assert!(!put(&mut store, "week", IndexPolicy { period: IndexPeriod::Week, ..TOP3 }, "b", 2).period_reset);
        assert_eq!(members(&mut store, "week"), ["b:2", "a:1"]);
    }

    #[test]
    fn clear_removes_members_and_the_declaration_and_is_replayed_once() {
        let mut store = fixture();
        put(&mut store, "board", TOP3, "a", 1);
        put(&mut store, "board", TOP3, "b", 2);
        let clear = HostIndexOperation::Clear { ns: "board".into(), mutation_id: Some(format!("m1.{NOON}.{:032x}", 2)) };
        assert_eq!(run(&mut store, clear.clone()), HostIndexPoll::Completed(HostIndexValue::Clear { removed: 2, replayed: false }));
        assert!(members(&mut store, "board").is_empty());
        put(&mut store, "board", IndexPolicy { keep: IndexKeep::Lowest, max_entries: 3, period: IndexPeriod::Day }, "c", 3);
        assert_eq!(run(&mut store, clear), HostIndexPoll::Completed(HostIndexValue::Clear { removed: 2, replayed: true }));
        assert_eq!(members(&mut store, "board"), ["c:3"]);
    }

    #[test]
    fn a_replayed_write_returns_the_first_result_and_a_changed_request_is_a_mismatch() {
        let mut store = fixture();
        let first = put_with(&mut store, "board", TOP3, "a", 10, HostIndexWriteMode::Best, Some(3));
        for (member, score) in [("b", 20), ("c", 30), ("d", 40)] { put(&mut store, "board", TOP3, member, score); }
        assert_eq!(members(&mut store, "board"), ["d:40", "c:30", "b:20"]);
        let replayed = put_with(&mut store, "board", TOP3, "a", 10, HostIndexWriteMode::Best, Some(3));
        let (HostIndexPoll::Completed(HostIndexValue::Put { rank: first_rank, count: first_count, .. }),
            HostIndexPoll::Completed(HostIndexValue::Put { replayed: true, retained: true, rank, count, .. })) = (first, replayed) else {
            panic!("expected the first result replayed");
        };
        assert_eq!((rank, count), (first_rank, first_count));
        assert_eq!((rank, count), (1, 1));
        assert_eq!(members(&mut store, "board"), ["d:40", "c:30", "b:20"]);
        for changed in [
            put_with(&mut store, "board", TOP3, "a", 11, HostIndexWriteMode::Best, Some(3)),
            put_with(&mut store, "board", TOP3, "a", 10, HostIndexWriteMode::Replace, Some(3)),
            put_with(&mut store, "board", IndexPolicy { max_entries: 4, ..TOP3 }, "a", 10, HostIndexWriteMode::Best, Some(3)),
        ] {
            assert_eq!(refusal(changed).0, "idempotency-mismatch");
        }
    }

    #[test]
    fn invalid_declarations_are_refused_with_stable_reasons() {
        let mut store = fixture();
        assert_eq!(run(&mut store, HostIndexOperation::Limits), HostIndexPoll::Completed(HostIndexValue::Limits { max_entries_limit: INDEX_MEMBERS_MAX }));
        store.set_max_index_members(5);
        let over = put_with(&mut store, "b", IndexPolicy { max_entries: 6, ..TOP3 }, "a", 1, HostIndexWriteMode::Best, None);
        assert_eq!(refusal(over), ("invalid-argument".into(), Some("index_max_entries_exceeds_limit".into())));
        let zero = put_with(&mut store, "b", IndexPolicy { max_entries: 0, ..TOP3 }, "a", 1, HostIndexWriteMode::Best, None);
        assert_eq!(refusal(zero), ("invalid-argument".into(), Some("invalid_index_policy".into())));
        assert!(members(&mut store, "b").is_empty());
        assert!(put(&mut store, "b", IndexPolicy { max_entries: 5, ..TOP3 }, "a", 1).retained);
        assert_eq!(run(&mut store, HostIndexOperation::Limits), HostIndexPoll::Completed(HostIndexValue::Limits { max_entries_limit: 5 }));
    }

    /// (retained, trimmed, evicted, cutoff, period_reset) of one write.
    fn outcome(result: HostIndexPoll) -> (bool, u32, Vec<String>, Option<String>, bool) {
        match result {
            HostIndexPoll::Completed(HostIndexValue::Put { retained, trimmed, evicted, cutoff, period_reset, .. }) => (retained, trimmed, evicted, cutoff, period_reset),
            other => panic!("expected a put result, got {other:?}"),
        }
    }

    fn best(store: &mut GameDataStore, ns: &str, policy: IndexPolicy, member: &str, score: i64) -> (bool, u32, Vec<String>, Option<String>, bool) {
        outcome(put_with(store, ns, policy, member, score, HostIndexWriteMode::Best, None))
    }

    fn ids(values: &[&str]) -> Vec<String> {
        values.iter().map(|value| value.to_string()).collect()
    }

    #[test]
    fn evicted_lists_the_pushed_out_members_worst_first_and_cutoff_is_the_worst_kept_score() {
        let mut store = fixture();
        let top2 = IndexPolicy { keep: IndexKeep::Highest, max_entries: 2, period: IndexPeriod::Forever };
        assert_eq!(best(&mut store, "b", top2, "a", 10), (true, 0, vec![], Some("10".into()), false));
        best(&mut store, "b", top2, "b", 20);
        assert_eq!(best(&mut store, "b", top2, "c", 30), (true, 1, ids(&["a"]), Some("20".into()), false));
        assert_eq!(best(&mut store, "b", top2, "d", 5), (false, 0, vec![], Some("20".into()), false));
        // Lowering max_entries trims several at once, worst first, capped at 100 ids while trimmed is the full count.
        let wide = IndexPolicy { keep: IndexKeep::Lowest, max_entries: 150, period: IndexPeriod::Forever };
        for index in 0..150 { best(&mut store, "w", wide, &format!("m{index:03}"), index); }
        let (retained, trimmed, evicted, cutoff, _) = best(&mut store, "w", IndexPolicy { max_entries: 20, ..wide }, "m000", 0);
        assert_eq!((retained, trimmed, evicted.len(), cutoff), (true, 130, 100, Some("19".into())));
        assert_eq!(evicted[..2], ids(&["m149", "m148"]));
    }

    #[test]
    fn a_period_reset_is_not_an_eviction() {
        let mut store = fixture();
        let daily = IndexPolicy { keep: IndexKeep::Highest, max_entries: 1, period: IndexPeriod::Day };
        best(&mut store, "d", daily, "a", 10);
        store.set_now(NOON + DAY);
        assert_eq!(best(&mut store, "d", daily, "b", 1), (true, 0, vec![], Some("1".into()), true));
        assert!(store.index_warnings().is_empty());
    }

    #[test]
    fn eviction_warns_once_per_index_per_hour_and_never_changes_the_result() {
        let mut store = fixture();
        let top1 = IndexPolicy { keep: IndexKeep::Highest, max_entries: 1, period: IndexPeriod::Forever };
        best(&mut store, "w", top1, "a", 1);
        assert_eq!(best(&mut store, "w", top1, "b", 2), (true, 1, ids(&["a"]), Some("2".into()), false));
        best(&mut store, "w", top1, "c", 3);
        best(&mut store, "other", top1, "a", 1);
        best(&mut store, "other", top1, "b", 2);
        assert_eq!(store.index_warnings().len(), 2, "{:?}", store.index_warnings());
        let first = &store.index_warnings()[0];
        assert!(first.starts_with("builda-room-mock WARN game_data_index_members_evicted ns=w trimmed=1 max_entries=1 cutoff=2 evicted=a "), "{first}");
        assert!(first.contains("result.evicted"));
        store.set_now(NOON + HOUR);
        best(&mut store, "w", top1, "d", 4);
        assert_eq!(store.index_warnings().len(), 3);
    }

    #[test]
    fn a_full_list_warns_when_a_new_member_does_not_get_in() {
        let mut store = fixture();
        let list = IndexPolicy { keep: IndexKeep::Highest, max_entries: 1, period: IndexPeriod::Forever };
        put_with(&mut store, "rooms", list, "a", 5, HostIndexWriteMode::Replace, None);
        put_with(&mut store, "rooms", list, "b", 5, HostIndexWriteMode::Replace, None);
        assert_eq!(store.index_warnings().len(), 1, "{:?}", store.index_warnings());
        let line = &store.index_warnings()[0];
        assert!(line.starts_with("builda-room-mock WARN game_data_index_member_not_retained ns=rooms max_entries=1 cutoff=5 "), "{line}");
        put_with(&mut store, "rooms", list, "a", 1, HostIndexWriteMode::Replace, None); // Existing member: always updated.
        best(&mut store, "board", list, "x", 5);
        best(&mut store, "board", list, "y", 1); // A leaderboard miss is expected.
        assert_eq!(store.index_warnings().len(), 1, "{:?}", store.index_warnings());
    }

    #[test]
    fn a_legacy_set_score_on_a_bounded_namespace_warns_once_and_still_writes() {
        let mut store = fixture();
        legacy_set(&mut store, "plain", "a", 1);
        assert!(store.index_warnings().is_empty(), "an undeclared namespace does not warn");
        put(&mut store, "mixed", TOP3, "a", 1);
        for member in ["x", "y"] {
            assert!(matches!(legacy_set(&mut store, "mixed", member, 5), HostPoll::Completed(HostValue::SortedWrite { changed: true, .. })));
        }
        assert_eq!(store.index_warnings().len(), 1);
        let warning = &store.index_warnings()[0];
        assert!(warning.contains("game_data_index_mixed_writes ns=mixed") && warning.contains("sorted_index().set_score"), "{warning}");
        assert!(warning.contains("ignore max_entries and period; a period reset will drop them"));
    }

    #[test]
    fn legacy_and_bounded_writes_share_the_receipts_of_one_index() {
        let mut store = fixture();
        let id = format!("m1.{NOON}.{:032x}", 7);
        let legacy = HostOperation::SortedSetScore { ns: "shared".into(), member_id: "a".into(), score: "1".into(), mutation_id: Some(id.clone()) };
        assert!(matches!(store.execute(&legacy), HostPoll::Completed(HostValue::SortedWrite { changed: true, .. })));
        assert_eq!(refusal(put_with(&mut store, "shared", TOP3, "b", 2, HostIndexWriteMode::Best, Some(7))).0, "idempotency-mismatch");
        assert_eq!(members(&mut store, "shared"), ["a:1"], "the refused bounded write changes nothing");
        // The other direction: a bounded mutation id cannot be reused by a legacy write.
        put_with(&mut store, "other", TOP3, "a", 1, HostIndexWriteMode::Best, Some(8));
        let reused = HostOperation::SortedSetScore { ns: "other".into(), member_id: "z".into(), score: "9".into(), mutation_id: Some(format!("m1.{NOON}.{:032x}", 8)) };
        let HostPoll::Failed(error) = store.execute(&reused) else { panic!("expected a mismatch") };
        assert_eq!(error.code, "idempotency-mismatch");
        // Another index keeps its own receipts.
        assert!(matches!(put_with(&mut store, "third", TOP3, "a", 1, HostIndexWriteMode::Best, Some(7)), HostIndexPoll::Completed(_)));
    }

    #[test]
    fn the_legacy_set_score_refuses_a_new_member_once_the_index_is_full() {
        let mut store = fixture();
        store.set_max_index_members(3);
        for (member, score) in [("a", 1), ("b", 2), ("c", 3)] {
            assert!(matches!(legacy_set(&mut store, "old", member, score), HostPoll::Completed(HostValue::SortedWrite { changed: true, .. })));
        }
        let HostPoll::Failed(full) = legacy_set(&mut store, "old", "d", 99) else { panic!("expected the index to be full") };
        assert_eq!((full.code.as_str(), full.reason.as_deref()), ("capacity-exceeded", Some("index_members")));
        // An existing member can still be updated, and remove frees a place.
        assert!(matches!(legacy_set(&mut store, "old", "a", 5), HostPoll::Completed(HostValue::SortedWrite { changed: true, .. })));
        store.execute(&HostOperation::SortedRemove { ns: "old".into(), member_id: "b".into(), mutation_id: None });
        assert!(matches!(legacy_set(&mut store, "old", "d", 99), HostPoll::Completed(_)));
        assert!(matches!(legacy_set(&mut store, "old", "e", 100), HostPoll::Failed(_)));
        // The same namespace opened as a bounded index accepts the write and trims instead.
        let adopted = put(&mut store, "old", TOP3, "e", 100);
        assert_eq!((adopted.retained, adopted.trimmed), (true, 1));
        assert_eq!(members(&mut store, "old"), ["e:100", "d:99", "a:5"]);
    }

    #[test]
    fn member_ids_and_namespaces_above_the_platform_byte_limits_are_refused() {
        let mut store = fixture();
        let limit = ("capacity-exceeded".to_string(), Some("effective_limit_exceeded".to_string()));
        let long_id = "x".repeat(2049);
        assert_eq!(refusal(put_with(&mut store, "b", TOP3, &long_id, 1, HostIndexWriteMode::Best, None)), limit);
        // The limit counts UTF-8 bytes, not characters.
        assert_eq!(refusal(put_with(&mut store, "b", TOP3, &"é".repeat(1025), 1, HostIndexWriteMode::Best, None)), limit);
        assert_eq!(refusal(put_with(&mut store, &"n".repeat(129), TOP3, "a", 1, HostIndexWriteMode::Best, None)), limit);
        let HostPoll::Failed(set) = legacy_set(&mut store, "old", &long_id, 1) else { panic!("expected a refusal") };
        assert_eq!((set.code.as_str(), set.reason.as_deref()), ("capacity-exceeded", Some("effective_limit_exceeded")));
        let HostPoll::Failed(removed) = store.execute(&HostOperation::SortedRemove { ns: "old".into(), member_id: long_id, mutation_id: None }) else {
            panic!("expected a refusal")
        };
        assert_eq!(removed.reason.as_deref(), Some("effective_limit_exceeded"));
        assert!(put(&mut store, "b", TOP3, &"x".repeat(2048), 1).retained);
        assert!(put(&mut store, &"n".repeat(128), TOP3, "a", 1).retained);
    }

    #[test]
    fn an_index_above_its_size_limit_refuses_growth_and_keeps_its_data() {
        assert_eq!(INDEX_MAX_BYTES, 64 * 1024 * 1024);
        // Each member counts its id bytes plus 8: three 4-byte ids are 36 bytes.
        let mut store = fixture();
        store.set_max_index_bytes(30);
        assert!(matches!(legacy_set(&mut store, "old", "aaaa", 1), HostPoll::Completed(_)));
        assert!(matches!(legacy_set(&mut store, "old", "bbbb", 2), HostPoll::Completed(_)));
        let HostPoll::Failed(full) = legacy_set(&mut store, "old", "cccc", 3) else { panic!("expected index_bytes") };
        assert_eq!((full.code.as_str(), full.reason.as_deref()), ("capacity-exceeded", Some("index_bytes")));
        assert!(matches!(legacy_set(&mut store, "old", "aaaa", 9), HostPoll::Completed(HostValue::SortedWrite { changed: true, .. })));
        put(&mut store, "b", TOP3, "m001", 1);
        put(&mut store, "b", TOP3, "m002", 2);
        let refused = refusal(put_with(&mut store, "b", TOP3, "m003", 3, HostIndexWriteMode::Best, None));
        assert_eq!(refused, ("capacity-exceeded".to_string(), Some("index_bytes".to_string())));
        assert_eq!(members(&mut store, "b"), ["m002:2", "m001:1"]);
        // A push-out frees its bytes first: a better member of the same size replaces the worst one.
        let top2 = IndexPolicy { max_entries: 2, ..TOP3 };
        put(&mut store, "c", top2, "m001", 1);
        put(&mut store, "c", top2, "m002", 2);
        let entered = put(&mut store, "c", top2, "m003", 3);
        assert_eq!((entered.retained, entered.trimmed), (true, 1));
        assert_eq!(members(&mut store, "c"), ["m003:3", "m002:2"]);
        // A write refused at the start of a new period does not start the period: the next accepted write still resets it.
        let daily = IndexPolicy { period: IndexPeriod::Day, ..TOP3 };
        put(&mut store, "d", daily, "m001", 1);
        store.now_ms += 24 * 3_600_000;
        let refused = refusal(put_with(&mut store, "d", daily, &"x".repeat(30), 2, HostIndexWriteMode::Best, None));
        assert_eq!(refused.1.as_deref(), Some("index_bytes"));
        assert!(put(&mut store, "d", daily, "m002", 2).period_reset);
        assert_eq!(put(&mut store, "d", daily, "m003", 3).count, 2);
    }

    #[test]
    fn an_unknown_bounded_write_resumes_to_the_first_result() {
        let mut store = fixture();
        store.drop_next_response = true;
        let HostIndexPoll::Failed(unknown) = put_with(&mut store, "board", TOP3, "a", 10, HostIndexWriteMode::Best, None) else { panic!("expected unknown") };
        assert_eq!(unknown.code, "outcome-unknown");
        assert_eq!(members(&mut store, "board"), ["a:10"]);
        let id = store.resume_mut(unknown.recovery_id.expect("recovery"), 1_000).expect("resume");
        assert!(matches!(store.index_poll_mut(id), HostIndexPoll::Completed(HostIndexValue::Put { replayed: true, retained: true, .. })));
    }

    #[test]
    fn the_declaration_survives_saved_data() {
        let path = std::env::temp_dir().join(format!("cysj-bounded-index-{}.json", uuid::Uuid::new_v4().simple()));
        let mut first = fixture();
        first.enable_persistence(path.clone()).expect("persistence");
        put(&mut first, "board", TOP3, "a", 1);
        let mut second = fixture();
        second.enable_persistence(path.clone()).expect("reload");
        let refused = put_with(&mut second, "board", IndexPolicy { keep: IndexKeep::Lowest, ..TOP3 }, "b", 2, HostIndexWriteMode::Best, None);
        assert_eq!(refusal(refused).1.as_deref(), Some("index_declaration_mismatch"));
        assert_eq!(members(&mut second, "board"), ["a:1"]);
        let _ = std::fs::remove_file(path);
    }

    #[test]
    fn the_room_sdk_drives_the_mock_bounded_index_end_to_end() {
        use cysj_room_sdk::{CallOptions, GameData, Poll, WriteOptions};
        let host = std::sync::Arc::new(crate::MockHost::new("bounded-index".into()));
        host.game_data.lock().unwrap().set_now(NOON);
        cysj_room_sdk::install_room_host(host.clone());
        cysj_room_sdk::discard_game_data_generation();
        // The SDK result trait is sealed, so the helper is a macro rather than a generic function.
        macro_rules! done {
            ($operation:expr) => {{
                let operation = $operation;
                cysj_room_sdk::drive_game_data();
                match operation.poll() {
                    Poll::Done(Ok(value)) => Ok(value),
                    Poll::Done(Err(error)) => Err((error.code, error.reason)),
                    _ => panic!("operation did not complete"),
                }
            }};
        }
        let board = GameData.bounded_index("weekly", IndexPolicy { keep: IndexKeep::Highest, max_entries: 2, period: IndexPeriod::Week });
        let first = done!(board.submit("alice", 10, WriteOptions::default())).unwrap();
        assert_eq!((first.retained, first.rank, first.count, first.trimmed), (true, 1, 1, 0));
        done!(board.submit("bob", 30, WriteOptions::default())).unwrap();
        let third = done!(board.submit("carol", 20, WriteOptions::default())).unwrap();
        assert_eq!((third.retained, third.rank, third.score, third.trimmed), (true, 2, 20, 1));
        assert!(!done!(board.submit("dave", 5, WriteOptions::default())).unwrap().retained);
        // Default order of the bounded handle is from the kept end; the legacy handle stays ascending.
        assert_eq!(done!(board.rank("bob", None, CallOptions::default())).unwrap(), Some(1));
        assert_eq!(done!(GameData.sorted_index("weekly").rank("bob", None, CallOptions::default())).unwrap(), Some(2));
        let page = done!(board.range(None, None, None, None, None, CallOptions::default())).unwrap();
        assert_eq!(page.items, vec![("bob".to_string(), 30), ("carol".to_string(), 20)]);
        let other = GameData.bounded_index("weekly", IndexPolicy { keep: IndexKeep::Lowest, max_entries: 2, period: IndexPeriod::Week });
        assert_eq!(
            done!(other.submit("erin", 1, WriteOptions::default())).unwrap_err(),
            ("conflict".to_string(), Some("index_declaration_mismatch".to_string())),
        );
        assert_eq!(done!(board.clear(WriteOptions::default())).unwrap().removed, 2);
        assert_eq!(done!(GameData.bounded_index_limits(CallOptions::default())).unwrap().max_entries_limit, INDEX_MEMBERS_MAX);
        // The Mock follows the platform default member limit (10,000; Builda gamedataconfig.DefaultLimits).
        assert_eq!(INDEX_MEMBERS_MAX, 10_000);
    }
}
