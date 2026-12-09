//! Bounded local target API/CAS simulation, not production permissions or recovery.
use cysj_room_sdk::{PlayerDataHost, player_data_abi as a};
use std::{
    collections::HashMap,
    path::PathBuf,
    sync::Mutex,
    time::{Duration, Instant},
};
#[derive(Default)]
pub struct LocalPlayerData {
    state: Mutex<State>,
    data_path: Mutex<Option<PathBuf>>,
}

#[derive(serde::Serialize, serde::Deserialize)]
struct SavedPlayerData { version: u32, values: Vec<(String, String, SavedRead)>, #[serde(default)] orders: HashMap<String, crate::economy::OrderRecord> }
#[derive(serde::Serialize, serde::Deserialize)]
struct SavedRead { value: Option<SavedValue>, revision: u64, schema_id: String, schema_version: u32 }
#[derive(serde::Serialize, serde::Deserialize)]
enum SavedValue { Bool(bool), Int(u64), Float(u64), String(String), Bytes(Vec<u8>), Object(Vec<u8>) }

fn save_read(value: &a::ReadResult) -> SavedRead {
    use cysj_room_sdk::player_data_bindings::builda::cloud::cloud_state_bits_api::CloudValueBitsV1 as V;
    SavedRead {
        value: value.value.as_ref().map(|v| match v {
            V::BoolValue(v) => SavedValue::Bool(*v), V::Int64Bits(v) => SavedValue::Int(*v),
            V::Float64Bits(v) => SavedValue::Float(*v), V::StringValue(v) => SavedValue::String(v.clone()),
            V::BytesInline(v) => SavedValue::Bytes(v.data.clone()), V::ObjectCbor(v) => SavedValue::Object(v.clone()),
        }),
        revision: value.value_revision, schema_id: value.schema_id.clone(), schema_version: value.schema_version,
    }
}

fn restore_read(value: SavedRead) -> a::ReadResult {
    use cysj_room_sdk::player_data_bindings::builda::cloud::cloud_state_bits_api::CloudValueBitsV1 as V;
    use cysj_room_sdk::cloud_data_bindings::builda::cloud::types::InlineBytesV1;
    a::ReadResult {
        value: value.value.map(|v| match v {
            SavedValue::Bool(v) => V::BoolValue(v), SavedValue::Int(v) => V::Int64Bits(v),
            SavedValue::Float(v) => V::Float64Bits(v), SavedValue::String(v) => V::StringValue(v),
            SavedValue::Bytes(data) => V::BytesInline(InlineBytesV1 { data }), SavedValue::Object(v) => V::ObjectCbor(v),
        }),
        value_revision: value.revision, schema_id: value.schema_id, schema_version: value.schema_version,
    }
}
#[derive(Default)]
struct State {
    next: u64,
    targets: HashMap<u64, Target>,
    ops: HashMap<u64, Op>,
    values: HashMap<(String, String), a::ReadResult>,
    dirty: HashMap<String, usize>,
    orders: HashMap<String, crate::economy::OrderRecord>,
}
struct Target {
    role: String,
    closed: bool,
}
struct Op {
    target: u64,
    role: String,
    key: String,
    current: a::ReadResult,
    read_generation: u64,
    attempts: u8,
    deadline: Instant,
    expires: Instant,
    result: Option<a::PollResult>,
}
fn missing() -> a::ReadResult {
    a::ReadResult {
        value: None,
        value_revision: 0,
        schema_id: String::new(),
        schema_version: 0,
    }
}
fn failed(c: a::ErrorCode, id: u64) -> a::PollResult {
    a::PollResult::Failed(a::Failure {
        code: c,
        request_id: format!("local-player-data-{id}"),
        recovery: None,
        recovery_error: None,
    })
}
fn duration(d: u32) -> Result<Duration, a::ErrorCode> {
    if d == 0 || d > 30000 {
        Err(a::ErrorCode::InvalidArgument)
    } else {
        Ok(Duration::from_millis(d as u64))
    }
}
impl State {
    fn allocate(&mut self, op: Op) -> Result<a::OperationHandle, a::ErrorCode> {
        self.ops.retain(|_, o| Instant::now() < o.expires);
        if self.ops.len() >= 64 {
            return Err(a::ErrorCode::CapacityExceeded);
        }
        self.next += 1;
        self.ops.insert(self.next, op);
        Ok(a::OperationHandle { id: self.next })
    }
}
impl PlayerDataHost for LocalPlayerData {
    fn open(&self, role: &str) -> Result<a::TargetHandle, a::ErrorCode> {
        if role.is_empty()
            || role.len() > 128
            || role.contains("__")
            || !role
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b"_:-".contains(&b))
        {
            return Err(a::ErrorCode::InvalidArgument);
        }
        let mut s = self.state.lock().unwrap();
        if s.targets.values().filter(|t| !t.closed).count() >= 64 || s.targets.len() >= 128 {
            return Err(a::ErrorCode::CapacityExceeded);
        }
        s.next += 1;
        let id = s.next;
        s.targets.insert(
            id,
            Target {
                role: role.into(),
                closed: false,
            },
        );
        Ok(a::TargetHandle { id })
    }
    fn start(
        &self,
        target: a::TargetHandle,
        key: &str,
        kind: a::OperationKind,
        d: u32,
    ) -> Result<a::OperationHandle, a::ErrorCode> {
        let duration = duration(d)?;
        if key.is_empty() || key.len() > 128 || key.starts_with("builda.") || key.contains('\0') {
            return Err(a::ErrorCode::InvalidArgument);
        }
        let mut s = self.state.lock().unwrap();
        let t = s
            .targets
            .get(&target.id)
            .filter(|t| !t.closed)
            .ok_or(a::ErrorCode::Closed)?;
        let role = t.role.clone();
        let current = s
            .values
            .get(&(role.clone(), key.into()))
            .cloned()
            .unwrap_or_else(missing);
        let result =
            matches!(kind, a::OperationKind::Read).then(|| a::PollResult::Read(current.clone()));
        s.allocate(Op {
            target: target.id,
            role,
            key: key.into(),
            current,
            read_generation: 1,
            attempts: 0,
            deadline: Instant::now() + duration,
            expires: Instant::now() + Duration::from_secs(60),
            result,
        })
    }
    fn poll(&self, op: a::OperationHandle) -> a::PollResult {
        let s = self.state.lock().unwrap();
        let Some(o) = s.ops.get(&op.id) else {
            return failed(a::ErrorCode::Expired, op.id);
        };
        if Instant::now() >= o.expires {
            return failed(a::ErrorCode::Expired, op.id);
        }
        if let Some(r) = &o.result {
            return r.clone();
        }
        if !s.targets.get(&o.target).is_some_and(|t| !t.closed) {
            return failed(a::ErrorCode::Closed, op.id);
        }
        if Instant::now() >= o.deadline {
            return failed(a::ErrorCode::DeadlineExceeded, op.id);
        }
        a::PollResult::NeedsTransform(a::TransformRead {
            read_generation: o.read_generation,
            current: o.current.clone(),
        })
    }
    fn propose(&self, op: a::OperationHandle, g: u64, p: &a::Decision) -> Result<(), a::ErrorCode> {
        let mut s = self.state.lock().unwrap();
        let mut o = s.ops.remove(&op.id).ok_or(a::ErrorCode::InvalidArgument)?;
        let result = (|| {
            if o.result.is_some() || o.read_generation != g {
                return Err(a::ErrorCode::InvalidArgument);
            }
            if !s.targets.get(&o.target).is_some_and(|t| !t.closed) {
                return Err(a::ErrorCode::Closed);
            }
            if Instant::now() >= o.deadline {
                o.result = Some(failed(a::ErrorCode::DeadlineExceeded, op.id));
                return Ok(());
            }
            if matches!(p, a::Decision::CallbackAbort) {
                o.result = Some(failed(a::ErrorCode::CallbackFailed, op.id));
                return Ok(());
            }
            if matches!(p, a::Decision::Keep) {
                o.result = Some(a::PollResult::Written(a::WriteResult {
                    status: a::WriteStatus::Unchanged,
                    value_revision: o.current.value_revision,
                }));
                return Ok(());
            }
            if s.dirty.get(&o.role).copied().unwrap_or(0) > 0 {
                o.result = Some(failed(a::ErrorCode::Busy, op.id));
                return Ok(());
            }
            let k = (o.role.clone(), o.key.clone());
            let current = s.values.get(&k).cloned().unwrap_or_else(missing);
            if current.value_revision != o.current.value_revision {
                if o.attempts >= 3 {
                    o.result = Some(failed(a::ErrorCode::VersionConflict, op.id))
                } else {
                    o.attempts += 1;
                    o.read_generation += 1;
                    o.current = current
                }
                return Ok(());
            }
            if s.values.len() >= 4096 && !s.values.contains_key(&k) {
                o.result = Some(failed(a::ErrorCode::CapacityExceeded, op.id));
                return Ok(());
            }
            let revision = current.value_revision + 1;
            let mut next = missing();
            next.value_revision = revision;
            if let a::Decision::Set(v) = p {
                use cysj_room_sdk::player_data_bindings::builda::cloud::cloud_state_bits_api::CloudValueBitsV1 as V;
                let bytes = match &v.value {
                    V::StringValue(v) => v.len(),
                    V::BytesInline(v) => v.data.len(),
                    V::ObjectCbor(v) => v.len(),
                    _ => 8,
                };
                if bytes > 4 * 1024 * 1024 {
                    o.result = Some(failed(a::ErrorCode::ValueTooLarge, op.id));
                    return Ok(());
                }
                next.value = Some(v.value.clone());
                next.schema_id = v.schema_id.clone();
                next.schema_version = v.schema_version;
            }
            let previous = s.values.insert(k.clone(), next);
            if self.save_data(&s).is_err() {
                if let Some(value) = previous { s.values.insert(k, value); } else { s.values.remove(&k); }
                return Err(a::ErrorCode::Unavailable);
            }
            o.result = Some(a::PollResult::Written(a::WriteResult {
                status: a::WriteStatus::Applied,
                value_revision: revision,
            }));
            Ok(())
        })();
        s.ops.insert(op.id, o);
        result
    }
    fn close(&self, target: a::TargetHandle, d: u32) -> Result<a::OperationHandle, a::ErrorCode> {
        let mut s = self.state.lock().unwrap();
        let t = s.targets.get_mut(&target.id).ok_or(a::ErrorCode::Closed)?;
        t.closed = true;
        duration(d)?;
        for (id, o) in &mut s.ops {
            if o.target == target.id && o.result.is_none() {
                o.result = Some(failed(a::ErrorCode::Closed, *id))
            }
        }
        s.allocate(Op {
            target: 0,
            role: String::new(),
            key: String::new(),
            current: missing(),
            read_generation: 0,
            attempts: 0,
            deadline: Instant::now(),
            expires: Instant::now() + Duration::from_secs(60),
            result: Some(a::PollResult::Closed(a::CloseResult::Closed)),
        })
    }
    fn release_operation(&self, h: a::OperationHandle) {
        self.state.lock().unwrap().ops.remove(&h.id);
    }
    fn release_target(&self, h: a::TargetHandle) {
        self.state.lock().unwrap().targets.remove(&h.id);
    }
}

impl LocalPlayerData {
    pub fn enable_persistence(&self, path: PathBuf) -> Result<(), String> {
        if let Some(saved) = crate::persistence::load::<SavedPlayerData>(&path)? {
            if saved.version != 1 { return Err("Unsupported local Mock data format".into()); }
            let mut state = self.state.lock().map_err(|_| "Local Mock data lock failed")?;
            state.values = saved.values.into_iter().map(|(role, key, value)| ((role, key), restore_read(value))).collect();
            state.orders = saved.orders;
        }
        *self.data_path.lock().map_err(|_| "Local Mock data lock failed")? = Some(path);
        Ok(())
    }
    fn save_data(&self, state: &State) -> Result<(), String> {
        let path = self.data_path.lock().unwrap();
        let Some(path) = path.as_ref() else { return Ok(()) };
        let saved = SavedPlayerData { version: 1, values: state.values.iter().map(|((role, key), value)|
            (role.clone(), key.clone(), save_read(value))).collect(), orders: state.orders.clone() };
        crate::persistence::save(path, &saved)
    }
    pub fn reset_room(&self) {
        let mut s = self.state.lock().unwrap();
        s.targets.clear();
        s.ops.clear();
        s.dirty.clear();
    }
    pub fn cancel_ordinary(&self, role: &str) {
        let mut state = self.state.lock().unwrap();
        if let Some(count) = state.dirty.get_mut(role) {
            *count = count.saturating_sub(1);
            if *count == 0 {
                state.dirty.remove(role);
            }
        }
    }
    pub fn note_ordinary(&self, role: &str) {
        *self
            .state
            .lock()
            .unwrap()
            .dirty
            .entry(role.into())
            .or_default() += 1;
    }
    pub fn int64(&self, role: &str, key: &str) -> Option<i64> {
        use cysj_room_sdk::player_data_bindings::builda::cloud::cloud_state_bits_api::CloudValueBitsV1 as V;
        self.state
            .lock()
            .unwrap()
            .values
            .get(&(role.into(), key.into()))
            .and_then(|r| match r.value.as_ref() {
                Some(V::Int64Bits(v)) => Some(*v as i64),
                _ => None,
            })
    }
    #[cfg(test)]
    pub(crate) fn order(&self, order_id: &str) -> Option<crate::economy::OrderRecord> {
        self.state.lock().ok()?.orders.get(order_id).cloned()
    }
    /// The process-wide record of an order; a first-seen order is recorded for `owner` (none when empty).
    pub(crate) fn order_or_insert(&self, order_id: &str, owner: &str, pay_id: &str) -> Option<crate::economy::OrderRecord> {
        let mut state = self.state.lock().ok()?;
        if let Some(record) = state.orders.get(order_id) {
            return Some(record.clone());
        }
        if owner.is_empty() {
            return None;
        }
        let record = crate::economy::OrderRecord { user_id: owner.to_string(), pay_id: pay_id.to_string(), completed: false };
        state.orders.insert(order_id.to_string(), record.clone());
        Some(record)
    }
    /// Apply the fulfill writes and mark the order completed in one save, against the shared order records.
    pub(crate) fn commit_order(&self, writes: &[cysj_room_sdk::cloud_data_bindings::builda::cloud::types::CloudWriteRequestV1], order_id: &str) -> Result<(), String> {
        let mut state = self.state.lock().map_err(|_| "Local Mock data lock failed")?;
        let previous_values = state.values.clone();
        let previous_dirty = state.dirty.clone();
        let previous_orders = state.orders.clone();
        for write in writes { Self::apply_ordinary_state(&mut state, write); }
        if let Some(order) = state.orders.get_mut(order_id) { order.completed = true; }
        if let Err(error) = self.save_data(&state) {
            state.values = previous_values; state.dirty = previous_dirty; state.orders = previous_orders;
            return Err(error);
        }
        Ok(())
    }
    fn apply_ordinary_state(s: &mut State, w: &cysj_room_sdk::cloud_data_bindings::builda::cloud::types::CloudWriteRequestV1) {
        use cysj_room_sdk::cloud_data_bindings::builda::cloud::types::{
            CloudOperation as O, CloudValueV1 as C, InlineBytesV1,
        };
        use cysj_room_sdk::player_data_bindings::builda::cloud::cloud_state_bits_api::CloudValueBitsV1 as V;
        let k = (w.role_id.clone(), w.key.clone());
        let mut r = s.values.get(&k).cloned().unwrap_or_else(missing);
        r.value_revision += 1;
        r.schema_id = w.schema_id.clone();
        r.schema_version = w.schema_version;
        r.value = match w.operation {
            O::Delete => None,
            O::Increment => {
                let base = match r.value {
                    Some(V::Int64Bits(v)) => v as i64,
                    _ => 0,
                };
                Some(V::Int64Bits(
                    base.saturating_add(w.delta.unwrap_or(0)) as u64
                ))
            }
            O::Set => w.value.as_ref().map(|v| match v {
                C::BoolValue(v) => V::BoolValue(*v),
                C::Int64Value(v) => V::Int64Bits(*v as u64),
                C::Float64Value(v) => V::Float64Bits(v.to_bits()),
                C::StringValue(v) => V::StringValue(v.clone()),
                C::BytesInline(v) => V::BytesInline(InlineBytesV1 {
                    data: v.data.clone(),
                }),
                C::ObjectCbor(v) => V::ObjectCbor(v.clone()),
            }),
        };
        s.values.insert(k, r);
        if let Some(n) = s.dirty.get_mut(&w.role_id) {
            *n = n.saturating_sub(1);
            if *n == 0 {
                s.dirty.remove(&w.role_id);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use cysj_room_sdk::player_data_bindings::builda::cloud::cloud_state_bits_api::CloudValueBitsV1 as V;
    #[test]
    fn failed_save_returns_unavailable_and_allows_retry() {
        let dir = std::env::temp_dir().join(format!("room-mock-player-failure-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("players.json");
        let store = LocalPlayerData::default();
        store.enable_persistence(path.clone()).unwrap();
        let target = store.open("alice").unwrap();
        let op = store.start(target, "coins", a::OperationKind::Update, 5000).unwrap();
        std::fs::create_dir(&path).unwrap();
        assert!(matches!(store.propose(op, 1, &a::Decision::Delete), Err(a::ErrorCode::Unavailable)));
        std::fs::remove_dir(&path).unwrap();
        store.propose(op, 1, &a::Decision::Delete).unwrap();
        assert!(matches!(store.poll(op), a::PollResult::Written(_)));
        std::fs::remove_dir_all(dir).unwrap();
    }
    #[test]
    fn saved_player_values_and_tombstone_revisions_survive_restart() {
        let dir = std::env::temp_dir().join(format!("room-mock-player-{}", uuid::Uuid::new_v4()));
        let path = dir.join("players.json");
        let first = LocalPlayerData::default();
        first.enable_persistence(path.clone()).unwrap();
        let target = first.open("alice").unwrap();
        let op = first.start(target, "score", a::OperationKind::Update, 5000).unwrap();
        first.propose(op, 1, &a::Decision::Set(a::SetValue { value: V::Int64Bits((-9i64) as u64), schema_id: "".into(), schema_version: 0 })).unwrap();
        let op = first.start(target, "removed", a::OperationKind::Update, 5000).unwrap();
        first.propose(op, 1, &a::Decision::Delete).unwrap();
        drop(first);
        let second = LocalPlayerData::default();
        second.enable_persistence(path).unwrap();
        let target = second.open("alice").unwrap();
        let read = second.start(target, "score", a::OperationKind::Read, 5000).unwrap();
        assert!(matches!(second.poll(read), a::PollResult::Read(a::ReadResult { value: Some(V::Int64Bits(v)), value_revision: 1, .. }) if v as i64 == -9));
        let read = second.start(target, "removed", a::OperationKind::Read, 5000).unwrap();
        assert!(matches!(second.poll(read), a::PollResult::Read(a::ReadResult { value: None, value_revision: 1, .. })));
        std::fs::remove_dir_all(dir).unwrap();
    }
    #[test]
    fn corrupt_saved_player_data_does_not_start_empty() {
        let dir = std::env::temp_dir().join(format!("room-mock-corrupt-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("players.json");
        std::fs::write(&path, b"not valid data").unwrap();
        assert!(LocalPlayerData::default().enable_persistence(path).unwrap_err().contains("Cannot read local Mock data"));
        std::fs::remove_dir_all(dir).unwrap();
    }
    #[test]
    fn offline_target_cas_conflict_tombstone_and_close() {
        let s = LocalPlayerData::default();
        let t = s.open("offline").unwrap();
        let first = s.start(t, "k", a::OperationKind::Update, 5000).unwrap();
        let second = s.start(t, "k", a::OperationKind::Update, 5000).unwrap();
        let set = a::Decision::Set(a::SetValue {
            value: V::Int64Bits((-9i64) as u64),
            schema_id: String::new(),
            schema_version: 0,
        });
        s.propose(first, 1, &set).unwrap();
        s.propose(second, 1, &a::Decision::Delete).unwrap();
        assert!(matches!(
            s.poll(second),
            a::PollResult::NeedsTransform(a::TransformRead {
                read_generation: 2,
                ..
            })
        ));
        s.propose(second, 2, &a::Decision::Delete).unwrap();
        let get = s.start(t, "k", a::OperationKind::Read, 5000).unwrap();
        assert!(matches!(
            s.poll(get),
            a::PollResult::Read(a::ReadResult {
                value: None,
                value_revision: 2,
                ..
            })
        ));
        s.close(t, 5000).unwrap();
        assert!(matches!(
            s.start(t, "k", a::OperationKind::Read, 5000),
            Err(a::ErrorCode::Closed)
        ));
    }
    #[test]
    fn ordinary_pending_blocks_submit_not_authoritative_read() {
        let s = LocalPlayerData::default();
        let t = s.open("123").unwrap();
        s.note_ordinary("123");
        let get = s.start(t, "coins", a::OperationKind::Read, 5000).unwrap();
        assert!(matches!(
            s.poll(get),
            a::PollResult::Read(a::ReadResult { value: None, .. })
        ));
        let update = s.start(t, "coins", a::OperationKind::Update, 5000).unwrap();
        s.propose(update, 1, &a::Decision::Delete).unwrap();
        assert!(matches!(
            s.poll(update),
            a::PollResult::Failed(a::Failure {
                code: a::ErrorCode::Busy,
                ..
            })
        ));
    }
    #[test]
    fn generation_reset_reclaims_targets_but_preserves_values() {
        let s = LocalPlayerData::default();
        let t = s.open("123").unwrap();
        let op = s.start(t, "k", a::OperationKind::Update, 5000).unwrap();
        s.propose(op, 1, &a::Decision::Delete).unwrap();
        s.reset_room();
        assert!(matches!(s.poll(op), a::PollResult::Failed(_)));
        let new = s.open("123").unwrap();
        assert_ne!(new.id, t.id);
        let get = s.start(new, "k", a::OperationKind::Read, 5000).unwrap();
        assert!(matches!(
            s.poll(get),
            a::PollResult::Read(a::ReadResult {
                value: None,
                value_revision: 1,
                ..
            })
        ));
    }
}
