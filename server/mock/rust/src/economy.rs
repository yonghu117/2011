//! In-process fake order delivery + fulfill buffer for the Rust Room Mock.

use std::collections::HashMap;
use std::{path::PathBuf, sync::Mutex};

use cysj_room_sdk::{
    CloudStateError, DoOrderError, HostOrderDeliveryPoll, VerifiedOrder,
    cloud_data_bindings::builda::cloud::types::{
        CloudOperation, CloudValueV1, CloudWriteRequestV1,
    },
};

#[derive(Clone, serde::Serialize, serde::Deserialize)]
pub(crate) struct OrderRecord {
    pub(crate) user_id: String,
    pub(crate) pay_id: String,
    pub(crate) completed: bool,
}

enum OrderPhase {
    Allowed { order_id: String, pay_id: String },
    Rejected,
    Completed,
    Finished,
}

/// payId of a first-seen order: the saleId embedded by the Builda local client mock
/// (`mock_order.<saleId>.<suffix>`), otherwise the order id itself.
pub(crate) fn mock_order_pay_id(order_id: &str) -> &str {
    let Some(rest) = order_id.strip_prefix("mock_order.") else { return order_id };
    let Some((sale_id, suffix)) = rest.split_once('.') else { return order_id };
    let sale_ok = (1..=64).contains(&sale_id.len())
        && sale_id.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-');
    let suffix_ok = !suffix.is_empty() && suffix.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_');
    if sale_ok && suffix_ok { sale_id } else { order_id }
}

#[derive(Default)]
pub struct MockEconomy {
    inner: Mutex<Inner>,
    pub(crate) player_data: std::sync::Arc<crate::player_data::LocalPlayerData>,
    data_path: Mutex<Option<PathBuf>>,
}

/// Order records live in the shared player data store so every Room of the process sees the same completions.
#[derive(Default)]
struct Inner {
    /// Client of the running callback; empty outside client callbacks (tick, async work).
    caller: String,
    /// Players holding a Seat in this Room during the running callback.
    members: Vec<String>,
    handles: HashMap<u64, OrderPhase>,
    pending: Vec<CloudWriteRequestV1>,
    cloud_int64: HashMap<(String, String), i64>,
    next_handle: u64,
}

impl MockEconomy {
    pub(crate) fn with_player_data(player_data: std::sync::Arc<crate::player_data::LocalPlayerData>) -> Self {
        Self { inner: Mutex::default(), player_data, data_path: Mutex::default() }
    }
    pub(crate) fn enable_persistence(&self, path: PathBuf) -> Result<(), String> {
        *self.data_path.lock().map_err(|_| "Local Mock data lock failed")? = Some(path);
        Ok(())
    }
    pub(crate) fn persistence_path(&self) -> Option<PathBuf> {
        self.data_path.lock().ok().and_then(|path| path.clone())
    }
    /// Standalone use (tests): the user is both the caller and the only member.
    #[cfg(test)]
    pub fn set_active_user_id(&self, user_id: &str) {
        if let Ok(mut inner) = self.inner.lock() {
            inner.caller = user_id.to_string();
            inner.members = if user_id.is_empty() { Vec::new() } else { vec![user_id.to_string()] };
        }
    }
    /// Start a Room callback: no caller until a client callback names one.
    pub(crate) fn begin_callback(&self, members: Vec<String>) {
        if let Ok(mut inner) = self.inner.lock() {
            inner.caller.clear();
            inner.members = members;
        }
    }
    pub(crate) fn set_caller(&self, user_id: &str) {
        if let Ok(mut inner) = self.inner.lock() {
            inner.caller = user_id.to_string();
        }
    }
    pub(crate) fn end_callback(&self) {
        if let Ok(mut inner) = self.inner.lock() {
            inner.caller.clear();
        }
    }

    #[cfg(test)]
    pub fn do_order_start(&self, order_id: &str) -> Result<u64, DoOrderError> {
        self.start_order(order_id).map(|(id, _)| id)
    }

    /// Like online, an order is delivered only to its owner while that player belongs to the Room. A first-seen order
    /// belongs to the client of the running callback; outside client callbacks it can be attributed only when the Room
    /// holds exactly one player. The flag reports an order that could not be attributed.
    pub(crate) fn start_order(&self, order_id: &str) -> Result<(u64, bool), DoOrderError> {
        let mut inner = self.inner.lock().map_err(|_| DoOrderError::Unavailable)?;
        inner.next_handle = inner.next_handle.saturating_add(1);
        let id = inner.next_handle;
        let owner = if !inner.caller.is_empty() {
            inner.caller.clone()
        } else if inner.members.len() == 1 {
            inner.members[0].clone()
        } else {
            String::new()
        };
        let Some(record) = self.player_data.order_or_insert(order_id, &owner, mock_order_pay_id(order_id)) else {
            inner.handles.insert(id, OrderPhase::Rejected);
            return Ok((id, true));
        };
        let phase = if record.user_id != inner.caller && !inner.members.contains(&record.user_id) {
            OrderPhase::Rejected
        } else if record.completed {
            OrderPhase::Completed
        } else {
            OrderPhase::Allowed { order_id: order_id.to_string(), pay_id: record.pay_id }
        };
        inner.handles.insert(id, phase);
        Ok((id, false))
    }

    pub fn do_order_poll(&self, handle: u64) -> HostOrderDeliveryPoll {
        let Ok(inner) = self.inner.lock() else {
            return HostOrderDeliveryPoll::Unavailable;
        };
        match inner.handles.get(&handle) {
            Some(OrderPhase::Allowed { order_id, pay_id }) => {
                HostOrderDeliveryPoll::Allowed(VerifiedOrder {
                    order_id: order_id.clone(),
                    pay_id: pay_id.clone(),
                })
            }
            Some(OrderPhase::Rejected) => HostOrderDeliveryPoll::Rejected,
            Some(OrderPhase::Completed) | Some(OrderPhase::Finished) => {
                HostOrderDeliveryPoll::Completed
            }
            None => HostOrderDeliveryPoll::Unavailable,
        }
    }

    pub fn do_order_finish(&self, handle: u64) -> Result<(), DoOrderError> {
        let mut inner = self.inner.lock().map_err(|_| DoOrderError::Unavailable)?;
        let Some(OrderPhase::Allowed { order_id, .. }) = inner.handles.get(&handle) else {
            return Err(DoOrderError::Unavailable);
        };
        let order_id = order_id.clone();
        let pending = std::mem::take(&mut inner.pending);
        let previous_cloud = inner.cloud_int64.clone();
        for write in &pending {
            if let Some(current) = self.player_data.int64(&write.role_id, &write.key) {
                inner.cloud_int64.insert((write.role_id.clone(), write.key.clone()), current);
            }
            if apply_write(&mut inner.cloud_int64, write).is_err() {
                inner.cloud_int64 = previous_cloud;
                for write in &pending { self.player_data.cancel_ordinary(&write.role_id); }
                return Err(DoOrderError::Unavailable);
            }
        }
        if self.player_data.commit_order(&pending, &order_id).is_err() {
            inner.cloud_int64 = previous_cloud;
            inner.pending = pending;
            return Err(DoOrderError::Unavailable);
        }
        inner.handles.insert(handle, OrderPhase::Finished);
        Ok(())
    }

    pub fn fulfill_enqueue(&self, write: &CloudWriteRequestV1) -> Result<(), CloudStateError> {
        let mut inner = self
            .inner
            .lock()
            .map_err(|_| CloudStateError::from_code("unavailable"))?;
        if write.key.starts_with("builda.") {
            return Err(CloudStateError::from_code("schema-error"));
        }
        self.player_data.note_ordinary(&write.role_id);
        inner.pending.push(write.clone());
        Ok(())
    }

    #[cfg(test)]
    pub fn debug_int64(&self, role_id: &str, key: &str) -> Option<i64> {
        self.inner.lock().ok().and_then(|inner| {
            inner
                .cloud_int64
                .get(&(role_id.to_string(), key.to_string()))
                .copied()
        })
    }

    #[cfg(test)]
    pub fn debug_completed(&self, order_id: &str) -> bool {
        self.inner
            .lock()
            .ok()
            .and_then(|_| self.player_data.order(order_id).map(|order| order.completed))
            .unwrap_or(false)
    }
}

fn apply_write(
    cloud: &mut HashMap<(String, String), i64>,
    write: &CloudWriteRequestV1,
) -> Result<(), CloudStateError> {
    let key = (write.role_id.clone(), write.key.clone());
    match write.operation {
        CloudOperation::Set => {
            let Some(CloudValueV1::Int64Value(value)) = write.value.clone() else {
                return Err(CloudStateError::from_code("schema-error"));
            };
            cloud.insert(key, value);
        }
        CloudOperation::Increment => {
            let delta = write.delta.unwrap_or(0);
            let current = cloud.get(&key).copied().unwrap_or(0);
            cloud.insert(key, current.saturating_add(delta));
        }
        CloudOperation::Delete => {
            cloud.remove(&key);
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn failed_order_save_rolls_back_reward_and_retry_survives_restart() {
        let dir = std::env::temp_dir().join(format!("room-mock-order-failure-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("players.json");
        let first = MockEconomy::default();
        first.player_data.enable_persistence(path.clone()).unwrap();
        first.enable_persistence(dir.join("orders.json")).unwrap();
        first.set_active_user_id("alice");
        let handle = first.do_order_start("order-1").unwrap();
        first.fulfill_enqueue(&CloudWriteRequestV1 {
            role_id: "alice".into(), key: "coins".into(), operation: CloudOperation::Increment,
            value: None, delta: Some(1), schema_id: String::new(), schema_version: 0,
        }).unwrap();
        std::fs::create_dir(&path).unwrap();
        assert!(first.do_order_finish(handle).is_err());
        assert!(matches!(first.do_order_poll(handle), HostOrderDeliveryPoll::Allowed(_)));
        assert_eq!(first.player_data.int64("alice", "coins"), None);
        std::fs::remove_dir(&path).unwrap();
        first.do_order_finish(handle).unwrap();
        drop(first);
        let second = MockEconomy::default();
        second.player_data.enable_persistence(path).unwrap();
        second.enable_persistence(dir.join("orders.json")).unwrap();
        second.set_active_user_id("alice");
        let handle = second.do_order_start("order-1").unwrap();
        assert!(matches!(second.do_order_poll(handle), HostOrderDeliveryPoll::Completed));
        assert_eq!(second.player_data.int64("alice", "coins"), Some(1));
        std::fs::remove_dir_all(dir).unwrap();
    }
    #[test]
    fn local_client_mock_order_yields_sale_id_as_pay_id() {
        assert_eq!(mock_order_pay_id("mock_order.coins_100.lx3k9a_0"), "coins_100");
        assert_eq!(mock_order_pay_id("ord-1"), "ord-1");
        assert_eq!(mock_order_pay_id("mock_order.bad:key.lx3k9a_0"), "mock_order.bad:key.lx3k9a_0");
        let economy = MockEconomy::default();
        economy.set_active_user_id("alice");
        let order_id = "mock_order.coins_100.lx3k9a_0";
        let handle = economy.do_order_start(order_id).unwrap();
        match economy.do_order_poll(handle) {
            HostOrderDeliveryPoll::Allowed(order) => {
                assert_eq!(order.order_id, order_id);
                assert_eq!(order.pay_id, "coins_100");
            }
            _ => panic!("first delivery must be allowed"),
        }
        economy.do_order_finish(handle).unwrap();
        let replay = economy.do_order_start(order_id).unwrap();
        assert!(matches!(economy.do_order_poll(replay), HostOrderDeliveryPoll::Completed));
        economy.set_active_user_id("bob");
        let other = economy.do_order_start(order_id).unwrap();
        assert!(matches!(economy.do_order_poll(other), HostOrderDeliveryPoll::Rejected));
    }
    #[test]
    fn rooms_of_one_process_share_completed_orders() {
        let dir = std::env::temp_dir().join(format!("room-mock-shared-orders-{}", uuid::Uuid::new_v4()));
        let shared = std::sync::Arc::new(crate::player_data::LocalPlayerData::default());
        shared.enable_persistence(dir.join("player-data.json")).unwrap();
        let room = |shared: &std::sync::Arc<crate::player_data::LocalPlayerData>| {
            let economy = MockEconomy::with_player_data(shared.clone());
            economy.set_active_user_id("alice");
            economy
        };
        let deliver = |economy: &MockEconomy, order_id: &str| {
            let handle = economy.do_order_start(order_id).unwrap();
            let allowed = matches!(economy.do_order_poll(handle), HostOrderDeliveryPoll::Allowed(_));
            if allowed { economy.do_order_finish(handle).unwrap(); }
            allowed
        };
        let (a, b) = (room(&shared), room(&shared));
        assert!(deliver(&a, "X"));
        assert!(!deliver(&b, "X"), "a second live Room must see X completed");
        assert!(deliver(&b, "Y"));
        let restarted = std::sync::Arc::new(crate::player_data::LocalPlayerData::default());
        restarted.enable_persistence(dir.join("player-data.json")).unwrap();
        let c = room(&restarted);
        assert!(!deliver(&c, "X"), "Room B's save must keep Room A's completion");
        assert!(!deliver(&c, "Y"));
        let memory_only = std::sync::Arc::new(crate::player_data::LocalPlayerData::default());
        assert!(deliver(&room(&memory_only), "Z"));
        assert!(!deliver(&room(&memory_only), "Z"), "a later Room without a data directory must see Z completed");
        std::fs::remove_dir_all(dir).unwrap();
    }
    #[test]
    fn orders_are_attributed_to_the_callback_client_and_room_members() {
        let economy = MockEconomy::default();
        let start = |order_id: &str| {
            let handle = economy.do_order_start(order_id).unwrap();
            economy.do_order_poll(handle)
        };
        // Tick in a two-player Room: a first-seen order has no owner and is not recorded.
        economy.begin_callback(vec!["alice".into(), "bob".into()]);
        let (_, unattributed) = economy.start_order("first").unwrap();
        assert!(unattributed);
        assert!(economy.player_data.order("first").is_none());
        // Message from bob: the order becomes bob's, even though alice acted in the previous callback.
        economy.set_caller("alice");
        economy.end_callback();
        economy.begin_callback(vec!["alice".into(), "bob".into()]);
        economy.set_caller("bob");
        assert!(matches!(start("first"), HostOrderDeliveryPoll::Allowed(_)));
        assert_eq!(economy.player_data.order("first").unwrap().user_id, "bob");
        economy.end_callback();
        // Tick: a known order is delivered while its owner is in the Room.
        economy.begin_callback(vec!["alice".into(), "bob".into()]);
        assert!(matches!(start("first"), HostOrderDeliveryPoll::Allowed(_)));
        // After bob left, his order is rejected in this Room.
        economy.begin_callback(vec!["alice".into()]);
        assert!(matches!(start("first"), HostOrderDeliveryPoll::Rejected));
        // Tick in a one-player Room: a first-seen order belongs to that player.
        assert!(matches!(start("solo"), HostOrderDeliveryPoll::Allowed(_)));
        assert_eq!(economy.player_data.order("solo").unwrap().user_id, "alice");
    }
    #[test]
    fn completed_order_survives_restart() {
        let dir = std::env::temp_dir().join(format!("room-mock-orders-{}", uuid::Uuid::new_v4()));
        let path = dir.join("orders.json");
        let first = MockEconomy::default();
        first.player_data.enable_persistence(path.clone()).unwrap();
        first.enable_persistence(dir.join("orders.json")).unwrap();
        first.set_active_user_id("alice");
        let handle = first.do_order_start("order-1").unwrap();
        assert!(matches!(first.do_order_poll(handle), HostOrderDeliveryPoll::Allowed(_)));
        first.do_order_finish(handle).unwrap();
        drop(first);
        let second = MockEconomy::default();
        second.player_data.enable_persistence(path).unwrap();
        second.enable_persistence(dir.join("orders.json")).unwrap();
        second.set_active_user_id("alice");
        let handle = second.do_order_start("order-1").unwrap();
        assert!(matches!(second.do_order_poll(handle), HostOrderDeliveryPoll::Completed));
        std::fs::remove_dir_all(dir).unwrap();
    }
}
