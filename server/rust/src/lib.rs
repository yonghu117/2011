use std::{cell::RefCell, sync::Arc};

mod async_runtime;
mod config_table;
mod game_data;
mod game_lifecycle;
mod managed_queue;
mod player_data;
mod room_switch;
pub use room_switch::{RoomSwitchOperation, RoomSwitchOrigin, RoomSwitchRequest, RoomSwitchStatus};
pub use config_table::ConfigRead;
pub use player_data::*;
pub use async_runtime::{
    Completion, CompletionBatch, MIN_ASYNC_HOST_GENERATION, SOURCE_GAME_DATA, admit_async_runtime,
    discard_async_runtime_generation, is_async_runtime_supported, observe_generation, spawn_local,
};
pub use game_data::{
    BoundedIndex, BoundedIndexLimits, BoundedWrite, HostIndexOperation, HostIndexPoll, HostIndexValue,
    HostIndexWriteMode, IndexCleared, IndexKeep, IndexPeriod, IndexPolicy,
};
pub use game_data::{
    BatchItem, CallOptions, ReadOptions, Capabilities, Counters, GameData, GameDataError, GameDataFuture, GameDataHost,
    GameDataLimits, GameQueue, HostBatchItem, HostCounter, HostFailure, HostFound, HostOperation,
    HostPoll, HostProposal, HostProposeError, HostQueueMessage, HostStartError, HostValue,
    ObjectRead, ObjectRef, Objects, Operation, Page, Poll, QueueMessage, ReadResult, RecoveryError,
    RecoveryHandle, RemoveOptions, RemoveResult, ResultKind, SortedIndex, WriteOptions,
    WriteResult, discard_game_data_generation, drive_game_data, game_data_error_message,
};
#[doc(hidden)]
pub use game_lifecycle::log_game_lifecycle_sync_error;
pub use game_lifecycle::{
    GameLifecycleCatchUp, GameLifecycleEvent, GameLifecycleHandlerError, GameLifecycleKind,
    GameLifecyclePeriod, GameLifecycleRegistrar, GameLifecycleRegistration,
    GameLifecycleRegistrationError, GameLifecycleSyncError, SOURCE_GAME_LIFECYCLE,
    discard_game_lifecycle_generation, drive_game_lifecycle, key_byte_length,
    load_author_registrations,
};
#[doc(hidden)]
pub use managed_queue::log_sync_error as log_game_queue_sync_error;
pub use managed_queue::{
    GameQueueEvent, GameQueueHandlerError, GameQueueHandlerFuture, GameQueueRegistrar,
    GameQueueRegistration, GameQueueRegistrationError, GameQueueSyncError,
    discard_game_queues_generation, drive_game_queues,
};

use serde::{Serialize, de::DeserializeOwned};

const ORDER_DELIVERY_DEADLINE_MS: u32 = 10_000;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VerifiedOrder {
    pub order_id: String,
    pub pay_id: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DoOrderError {
    InvalidOrderId,
    NoAuthenticatedPlayer,
    DeadlineExceeded,
    Unavailable,
    BufferFull,
    CapabilityUnavailable,
}

/// Stable kebab-case error code for cloud variable failures; ABI/encoding errors are normalized to `guest-abi`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CloudStateError {
    pub code: &'static str,
}

impl CloudStateError {
    pub const SCHEMA_ERROR: &'static str = "schema-error";
    pub const NOT_READY: &'static str = "not-ready";
    pub const BUFFER_FULL: &'static str = "buffer-full";
    pub const VALUE_TOO_LARGE: &'static str = "value-too-large";
    pub const ROLE_FORBIDDEN: &'static str = "role-forbidden";
    pub const CAPABILITY_UNAVAILABLE: &'static str = "capability-unavailable";
    pub const GUEST_ABI: &'static str = "guest-abi";

    pub fn from_code(code: &str) -> Self {
        Self {
            code: match code.trim() {
                "schema-error" | "schema_error" | "Error: schema-error" => Self::SCHEMA_ERROR,
                "not-ready" | "not_ready" => Self::NOT_READY,
                "buffer-full" | "buffer_full" => Self::BUFFER_FULL,
                "value-too-large" | "value_too_large" => Self::VALUE_TOO_LARGE,
                "role-forbidden" | "role_forbidden" => Self::ROLE_FORBIDDEN,
                "capability-unavailable" | "capability_unavailable" => Self::CAPABILITY_UNAVAILABLE,
                _ => Self::GUEST_ABI,
            },
        }
    }

    pub fn from_enqueue_error(
        error: cloud_data_bindings::builda::cloud::types::EnqueueErrorV1,
    ) -> Self {
        use cloud_data_bindings::builda::cloud::types::EnqueueErrorV1;
        Self {
            code: match error {
                EnqueueErrorV1::BufferFull => Self::BUFFER_FULL,
                EnqueueErrorV1::NotReady => Self::NOT_READY,
                EnqueueErrorV1::SchemaError => Self::SCHEMA_ERROR,
                EnqueueErrorV1::ValueTooLarge => Self::VALUE_TOO_LARGE,
                EnqueueErrorV1::RoleForbidden => Self::ROLE_FORBIDDEN,
                EnqueueErrorV1::CapabilityUnavailable => Self::CAPABILITY_UNAVAILABLE,
            },
        }
    }
}

/// Terminal do_order state. `Allowed` only means the order may be fulfilled, not that it is Complete.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum OrderDeliveryResult {
    Allowed(VerifiedOrder),
    Rejected,
    AlreadyDelivered,
    ManualReview,
    Unavailable,
    Expired,
}

impl OrderDeliveryResult {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Allowed(_) => "allowed",
            Self::Rejected => "rejected",
            Self::AlreadyDelivered => "already_delivered",
            Self::ManualReview => "manual_review",
            Self::Unavailable => "unavailable",
            Self::Expired => "expired",
        }
    }
}

#[doc(hidden)]
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum HostOrderDeliveryPoll {
    Pending,
    Allowed(VerifiedOrder),
    Rejected,
    Completed,
    Unavailable,
    ManualReview,
    Failed,
    Expired,
}

struct PendingOrderCallback {
    handle: u64,
    callback: Option<Box<dyn FnOnce(OrderDeliveryResult)>>,
}

thread_local! {
    static CYSJ_ORDER_CALLBACKS: RefCell<Vec<PendingOrderCallback>> = const { RefCell::new(Vec::new()) };
    static CYSJ_VERIFIED_ORDER: RefCell<Option<VerifiedOrder>> = const { RefCell::new(None) };
}

struct VerifiedOrderGuard;

impl Drop for VerifiedOrderGuard {
    fn drop(&mut self) {
        CYSJ_VERIFIED_ORDER.with(|current| current.replace(None));
    }
}

/// Starts a read-only validation of an existing ext-pay order. The callback
/// runs at a later Room tick; `Allowed` is not a cross-Room reservation.
pub fn do_order(
    order_id: &str,
    callback: impl FnOnce(OrderDeliveryResult) + 'static,
) -> Result<(), DoOrderError> {
    let handle = with_room_host(|host| host.do_order_start(order_id, ORDER_DELIVERY_DEADLINE_MS))?;
    CYSJ_ORDER_CALLBACKS.with(|callbacks| {
        callbacks.borrow_mut().push(PendingOrderCallback {
            handle,
            callback: Some(Box::new(callback)),
        });
    });
    Ok(())
}

fn order_delivery_result(poll: &HostOrderDeliveryPoll) -> OrderDeliveryResult {
    match poll {
        HostOrderDeliveryPoll::Pending | HostOrderDeliveryPoll::Failed => {
            OrderDeliveryResult::Unavailable
        }
        HostOrderDeliveryPoll::Allowed(order) => OrderDeliveryResult::Allowed(order.clone()),
        HostOrderDeliveryPoll::Rejected => OrderDeliveryResult::Rejected,
        HostOrderDeliveryPoll::Completed => OrderDeliveryResult::AlreadyDelivered,
        HostOrderDeliveryPoll::Unavailable => OrderDeliveryResult::Unavailable,
        HostOrderDeliveryPoll::ManualReview => OrderDeliveryResult::ManualReview,
        HostOrderDeliveryPoll::Expired => OrderDeliveryResult::Expired,
    }
}

fn verified_order() -> Option<VerifiedOrder> {
    CYSJ_VERIFIED_ORDER.with(|order| order.borrow().clone())
}

/// Write goods within the payment window. Only call this inside the `Allowed` callback of `do_order`; do not add the `builda.` prefix, and do not also call
/// `cloud_enqueue_state` / flush.
pub fn fulfill(
    writes: &[cloud_data_bindings::builda::cloud::types::CloudWriteRequestV1],
) -> Result<(), CloudStateError> {
    if verified_order().is_none() {
        return Err(CloudStateError::from_code("not-ready"));
    }
    for write in writes {
        if write.key.starts_with("builda.") {
            return Err(CloudStateError::from_code("schema-error"));
        }
        with_room_host(|host| host.fulfill_enqueue(write))?;
    }
    Ok(())
}

fn map_do_order_error(
    error: cloud_data_bindings::builda::cloud::types::OrderDeliveryErrorV1,
) -> DoOrderError {
    use cloud_data_bindings::builda::cloud::types::OrderDeliveryErrorV1;
    match error {
        OrderDeliveryErrorV1::InvalidOrderId => DoOrderError::InvalidOrderId,
        OrderDeliveryErrorV1::NoAuthenticatedPlayer => DoOrderError::NoAuthenticatedPlayer,
        OrderDeliveryErrorV1::DeadlineExceeded => DoOrderError::DeadlineExceeded,
        OrderDeliveryErrorV1::Unavailable => DoOrderError::Unavailable,
        OrderDeliveryErrorV1::BufferFull => DoOrderError::BufferFull,
        OrderDeliveryErrorV1::CapabilityUnavailable => DoOrderError::CapabilityUnavailable,
    }
}

#[doc(hidden)]
pub fn drive_order_callbacks() {
    let handles = CYSJ_ORDER_CALLBACKS.with(|callbacks| {
        callbacks
            .borrow()
            .iter()
            .map(|pending| pending.handle)
            .collect::<Vec<_>>()
    });
    for id in handles {
        match with_room_host(|host| host.do_order_poll(id)) {
            HostOrderDeliveryPoll::Pending => {}
            HostOrderDeliveryPoll::Allowed(order) => {
                let callback = CYSJ_ORDER_CALLBACKS.with(|callbacks| {
                    callbacks
                        .borrow_mut()
                        .iter_mut()
                        .find(|pending| pending.handle == id)
                        .and_then(|pending| pending.callback.take())
                });
                let verified = VerifiedOrder {
                    order_id: order.order_id,
                    pay_id: order.pay_id,
                };
                CYSJ_VERIFIED_ORDER.with(|current| {
                    current.replace(Some(verified.clone()));
                });
                let verified_order_guard = VerifiedOrderGuard;
                if let Some(callback) = callback {
                    callback(OrderDeliveryResult::Allowed(verified));
                }
                drop(verified_order_guard);
                let _ = with_room_host(|host| host.do_order_finish(id, ORDER_DELIVERY_DEADLINE_MS));
                let _ = with_room_host(|host| host.fulfill_finish(id));
            }
            poll @ (HostOrderDeliveryPoll::Completed
            | HostOrderDeliveryPoll::Rejected
            | HostOrderDeliveryPoll::Unavailable
            | HostOrderDeliveryPoll::ManualReview
            | HostOrderDeliveryPoll::Failed
            | HostOrderDeliveryPoll::Expired) => {
                let result = order_delivery_result(&poll);
                if let Some(callback) = remove_order_callback(id).and_then(|entry| entry.callback) {
                    callback(result);
                }
            }
        }
    }
}

fn remove_order_callback(handle: u64) -> Option<PendingOrderCallback> {
    CYSJ_ORDER_CALLBACKS.with(|callbacks| {
        let mut callbacks = callbacks.borrow_mut();
        callbacks
            .iter()
            .position(|pending| pending.handle == handle)
            .map(|index| callbacks.swap_remove(index))
    })
}

#[doc(hidden)]
pub mod cloud_data_bindings {
    wit_bindgen::generate!({
        world: "cloud-state",
        path: "wit/deps/builda-cloud",
    });

    pub mod transaction {
        wit_bindgen::generate!({
            world: "cloud-tx",
            path: "wit/deps/builda-cloud",
            with: {
                "builda:cloud/types@1.0.0": super::builda::cloud::types,
            },
        });
    }

    pub mod order_delivery {
        wit_bindgen::generate!({
            world: "order-delivery",
            path: "wit/deps/builda-cloud",
            with: {
                "builda:cloud/types@1.0.0": super::builda::cloud::types,
            },
        });
    }
}

#[doc(hidden)]
pub mod game_data_bindings {
    wit_bindgen::generate!({
        world: "game-data",
        path: "wit/deps/builda-game-data",
    });
}

#[doc(hidden)]
pub mod bounded_index_bindings {
    wit_bindgen::generate!({
        world: "bounded-index",
        path: "wit/deps/builda-game-data",
        with: {
            "builda:game-data/game-data-api@2.0.0": crate::game_data_bindings::builda::game_data::game_data_api,
        },
    });
}

#[doc(hidden)]
pub mod game_config_bindings {
    wit_bindgen::generate!({
        world: "game-config",
        path: "wit/deps/builda-game-config",
    });
}

#[doc(hidden)]
pub mod game_lifecycle_bindings {
    wit_bindgen::generate!({
        world: "game-lifecycle",
        path: "wit/deps/builda-game-lifecycle",
    });
}

#[doc(hidden)]
pub mod async_runtime_bindings {
    wit_bindgen::generate!({
        world: "async-runtime",
        path: "wit/deps/builda-async-runtime",
    });
}

#[doc(hidden)]
pub mod managed_queue_bindings {
    wit_bindgen::generate!({
        world: "managed-queue",
        path: "wit/deps/builda-managed-queue",
    });
}

#[doc(hidden)]
pub mod player_data_bindings {
    wit_bindgen::generate!({
        world: "builda:player-data/player-data@1.0.0",
        path: "wit",
        with: {
            "builda:cloud/types@1.0.0": crate::cloud_data_bindings::builda::cloud::types,
            "builda:cloud/cloud-state-bits-api@1.0.0": generate,
        },
    });
}

#[doc(hidden)]
pub mod bindings {
    wit_bindgen::generate!({
        world: "room-switch-runtime",
        path: "wit",
        pub_export_macro: true,
        with: {
            "builda:cloud/types@1.0.0": crate::cloud_data_bindings::builda::cloud::types,
            "builda:cloud/cloud-state-api@1.0.0": crate::cloud_data_bindings::builda::cloud::cloud_state_api,
            // The bits write channel lets the TypeScript Guest avoid the negative s64 lowering defect; Rust uses cloud-state-api directly.
            "builda:cloud/cloud-state-bits-api@1.0.0": crate::player_data_bindings::builda::cloud::cloud_state_bits_api,
            "builda:player-data/player-data-api@1.0.0": crate::player_data_bindings::builda::player_data::player_data_api,
            "builda:cloud/cloud-tx-api@1.0.0": crate::cloud_data_bindings::transaction::builda::cloud::cloud_tx_api,
            "builda:cloud/order-delivery-api@1.0.0": crate::cloud_data_bindings::order_delivery::builda::cloud::order_delivery_api,
            "builda:game-data/game-data-api@2.0.0": crate::game_data_bindings::builda::game_data::game_data_api,
            "builda:game-data/bounded-index-api@2.0.0": crate::bounded_index_bindings::builda::game_data::bounded_index_api,
            "builda:game-config/game-config-api@1.0.0": crate::game_config_bindings::builda::game_config::game_config_api,
            "builda:game-lifecycle/game-lifecycle-api@1.0.0": crate::game_lifecycle_bindings::builda::game_lifecycle::game_lifecycle_api,
            "builda:async-runtime/async-waker@1.0.0": generate,
            "builda:async-runtime/async-runtime-api@1.0.0": crate::async_runtime_bindings::builda::async_runtime::async_runtime_api,
            "builda:managed-queue/managed-queue-api@1.0.0": crate::managed_queue_bindings::builda::managed_queue::managed_queue_api,
        },
    });
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RoomChannel {
    ControlReliable,
    GameReliable,
    StateUnreliable,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CheckpointReason {
    Transfer,
    Periodic,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ActivationReason {
    Transfer,
    Recovery,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DisposeReason {
    Completed,
    Migrated,
    Shutdown,
    RuntimeError,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RoomSnapshot {
    pub schema_version: u32,
    pub data: Vec<u8>,
}

#[doc(hidden)]
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HostQueueRegistration {
    pub namespace: String,
    pub handler_id: String,
    pub compat_version: u32,
}

#[doc(hidden)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct HostQueueDispatchHandle(pub u64);

#[doc(hidden)]
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HostDispatchedMessage {
    pub handle: HostQueueDispatchHandle,
    pub namespace: String,
    pub message_id: String,
    pub payload_json: Vec<u8>,
    pub visible_until_millis: i64,
}

#[doc(hidden)]
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum HostQueueSyncError {
    CapabilityUnavailable,
    DefinitionConflict,
    TooManyRegistrations,
    InvalidNamespace,
    InvalidHandlerId,
    InvalidCompatVersion,
    DuplicateRegistration,
}

#[doc(hidden)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HostQueueCompleteError {
    HandleUnknown,
    HandleExpired,
    AlreadyCompleted,
    CapabilityUnavailable,
}

#[doc(hidden)]
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum HostQueueReport {
    Success,
    Failed(String),
}

impl RoomSnapshot {
    /// Encode user-defined serializable state into a versioned migration snapshot.
    pub fn json<T: Serialize>(schema_version: u32, value: &T) -> Result<Self, serde_json::Error> {
        Ok(Self {
            schema_version,
            data: serde_json::to_vec(value)?,
        })
    }

    /// Parse a migration snapshot into the user-defined state type.
    pub fn decode_json<T: DeserializeOwned>(&self) -> Result<T, serde_json::Error> {
        serde_json::from_slice(&self.data)
    }
}

impl From<RoomChannel> for bindings::cysj::room::types::Channel {
    /// Convert the public channel type into the WIT-generated type.
    fn from(value: RoomChannel) -> Self {
        match value {
            RoomChannel::ControlReliable => Self::ControlReliable,
            RoomChannel::GameReliable => Self::GameReliable,
            RoomChannel::StateUnreliable => Self::StateUnreliable,
        }
    }
}

#[doc(hidden)]
pub trait RoomHost: Send + Sync {
    /// 旧的本地 Host 默认明确拒绝新增能力。
    fn room_switch_start(&self, _request_json: &str) -> Result<String, String> {
        Err("ROOM_SWITCH_CAPABILITY_UNAVAILABLE".into())
    }
    fn room_switch_poll(&self, _switch_id: &str) -> Result<String, String> {
        Err("ROOM_SWITCH_CAPABILITY_UNAVAILABLE".into())
    }
    /// Write one Room log entry bounded by the execution environment.
    fn log(&self, level: &str, message: &str);

    /// Broadcast an already-encoded Room message.
    fn broadcast(&self, channel: RoomChannel, message_type: &str, payload: &[u8]);

    /// Send an already-encoded Room message to the given client.
    fn send(&self, channel: RoomChannel, client_id: &str, message_type: &str, payload: &[u8]);

    /// Send an already-encoded Room message to the current connection of the given User ID.
    fn send_to_user(
        &self,
        _channel: RoomChannel,
        _user_id: &str,
        _message_type: &str,
        _payload: &[u8],
    ) {
    }

    /// Replace the full authoritative state.
    fn set_state(&self, payload: &[u8]);

    /// Submit an authoritative state patch.
    fn patch_state(&self, payload: &[u8]);

    /// Ask the current public Room to stop accepting new players.
    fn lock_room(&self);

    /// Ask the current public Room to accept new players again.
    fn release_room(&self);

    /// Ask to close the current Room.
    fn close_room(&self, reason: &str);

    /// Return the next deterministic random number maintained by the execution environment.
    fn random_u64(&self) -> u64;

    /// Return UTC Unix milliseconds sampled by the trusted host, never going backwards for the current Room.
    fn unix_time_millis(&self) -> i64;

    fn do_order_start(&self, _order_id: &str, _deadline_ms: u32) -> Result<u64, DoOrderError> {
        Err(DoOrderError::CapabilityUnavailable)
    }

    fn do_order_poll(&self, _handle: u64) -> HostOrderDeliveryPoll {
        HostOrderDeliveryPoll::Unavailable
    }

    fn do_order_finish(&self, _handle: u64, _deadline_ms: u32) -> Result<(), DoOrderError> {
        Err(DoOrderError::CapabilityUnavailable)
    }

    /// Local Mock / Host enqueue used by [`fulfill`]. Default is unavailable.
    fn fulfill_enqueue(
        &self,
        _write: &cloud_data_bindings::builda::cloud::types::CloudWriteRequestV1,
    ) -> Result<(), CloudStateError> {
        Err(CloudStateError::from_code("capability-unavailable"))
    }

    /// Apply buffered fulfill writes when an allowed order finishes.
    fn fulfill_finish(&self, _handle: u64) -> Result<(), CloudStateError> {
        Ok(())
    }

    fn player_data_host(&self) -> &dyn PlayerDataHost { &player_data::UNSUPPORTED_PLAYER_DATA }

    /// Game Data host. The default reports that the capability is unavailable.
    fn game_data_host(&self) -> &dyn game_data::GameDataHost {
        &game_data::UNSUPPORTED_GAME_DATA
    }

    /// Reads a dynamic config table. The default reports it as unavailable.
    fn config_read(&self, _table: &str) -> ConfigRead { ConfigRead::Unavailable }

    fn game_lifecycle_host(&self) -> &dyn game_lifecycle::GameLifecycleHost {
        &game_lifecycle::UNSUPPORTED_GAME_LIFECYCLE
    }

    /// Schedules an independent safe point; legacy native hosts keep tick behavior.
    fn request_drive(&self) {}

    /// Async completion notifications. Default is a no-op batch.
    fn async_runtime_poll(&self, limit: u32) -> async_runtime::CompletionBatch {
        async_runtime::UNSUPPORTED_ASYNC_RUNTIME.poll(limit)
    }

    fn managed_queue_sync_registrations(
        &self,
        registrations: &[HostQueueRegistration],
    ) -> Result<(), HostQueueSyncError> {
        if registrations.is_empty() {
            Ok(())
        } else {
            Err(HostQueueSyncError::CapabilityUnavailable)
        }
    }
    fn managed_queue_claim(&self, _limit: u32) -> Vec<HostDispatchedMessage> {
        Vec::new()
    }
    fn managed_queue_complete(
        &self,
        _handle: HostQueueDispatchHandle,
        _report: HostQueueReport,
    ) -> Result<(), HostQueueCompleteError> {
        Err(HostQueueCompleteError::CapabilityUnavailable)
    }
    fn managed_queue_release_dispatch(&self, _handle: HostQueueDispatchHandle) {}
}

struct WitRoomHost;

impl RoomHost for WitRoomHost {
    fn room_switch_start(&self, request_json: &str) -> Result<String, String> {
        bindings::cysj::room::room_switch::start(request_json)
    }
    fn room_switch_poll(&self, switch_id: &str) -> Result<String, String> {
        bindings::cysj::room::room_switch::poll(switch_id)
    }
    fn player_data_host(&self) -> &dyn PlayerDataHost { &player_data::WIT_PLAYER_DATA }
    /// Hands user logs to the quota-bound online Host; the local Mock injects an equivalent bounded implementation.
    fn log(&self, level: &str, message: &str) {
        bindings::cysj::room::host::log(level, message);
    }

    /// Forward the broadcast to the online WIT Host.
    fn broadcast(&self, channel: RoomChannel, message_type: &str, payload: &[u8]) {
        bindings::cysj::room::host::broadcast(channel.into(), message_type, payload);
    }

    /// Forward the targeted message to the online WIT Host.
    fn send(&self, channel: RoomChannel, client_id: &str, message_type: &str, payload: &[u8]) {
        bindings::cysj::room::host::send(channel.into(), client_id, message_type, payload);
    }

    fn send_to_user(
        &self,
        channel: RoomChannel,
        user_id: &str,
        message_type: &str,
        payload: &[u8],
    ) {
        bindings::cysj::room::user_messaging::send_to_user(
            channel.into(),
            user_id,
            message_type,
            payload,
        );
    }

    /// Forward the full state to the online WIT Host.
    fn set_state(&self, payload: &[u8]) {
        bindings::cysj::room::host::set_state(payload);
    }

    /// Forward the state patch to the online WIT Host.
    fn patch_state(&self, payload: &[u8]) {
        bindings::cysj::room::host::patch_state(payload);
    }

    /// Forward the Room lock request to the online WIT Host.
    fn lock_room(&self) {
        bindings::cysj::room::host::lock_room();
    }

    /// Forward the Room unlock request to the online WIT Host.
    fn release_room(&self) {
        bindings::cysj::room::host::release_room();
    }

    /// Forward the close request to the online WIT Host.
    fn close_room(&self, reason: &str) {
        bindings::cysj::room::host::close_room(reason);
    }

    /// Get a deterministic random number from the online WIT Host.
    fn random_u64(&self) -> u64 {
        bindings::cysj::room::host::random_u64()
    }

    fn unix_time_millis(&self) -> i64 {
        bindings::cysj::room::host::unix_time_millis()
    }

    fn do_order_start(&self, order_id: &str, deadline_ms: u32) -> Result<u64, DoOrderError> {
        use cloud_data_bindings::order_delivery::builda::cloud::order_delivery_api;
        order_delivery_api::do_order_start(order_id, deadline_ms)
            .map(|handle| handle.id)
            .map_err(map_do_order_error)
    }

    fn do_order_poll(&self, handle: u64) -> HostOrderDeliveryPoll {
        use cloud_data_bindings::{
            builda::cloud::types::OrderDeliveryHandleV1,
            order_delivery::builda::cloud::order_delivery_api::{self, OrderDeliveryPollResultV1},
        };
        match order_delivery_api::do_order_poll(OrderDeliveryHandleV1 { id: handle }) {
            OrderDeliveryPollResultV1::Pending => HostOrderDeliveryPoll::Pending,
            OrderDeliveryPollResultV1::Allowed(order) => {
                HostOrderDeliveryPoll::Allowed(VerifiedOrder {
                    order_id: order.order_id,
                    pay_id: order.pay_id,
                })
            }
            OrderDeliveryPollResultV1::Rejected => HostOrderDeliveryPoll::Rejected,
            OrderDeliveryPollResultV1::Completed => HostOrderDeliveryPoll::Completed,
            OrderDeliveryPollResultV1::Unavailable => HostOrderDeliveryPoll::Unavailable,
            OrderDeliveryPollResultV1::ManualReview => HostOrderDeliveryPoll::ManualReview,
            OrderDeliveryPollResultV1::Failed(_) => HostOrderDeliveryPoll::Failed,
            OrderDeliveryPollResultV1::Expired => HostOrderDeliveryPoll::Expired,
        }
    }

    fn do_order_finish(&self, handle: u64, deadline_ms: u32) -> Result<(), DoOrderError> {
        use cloud_data_bindings::{
            builda::cloud::types::OrderDeliveryHandleV1,
            order_delivery::builda::cloud::order_delivery_api,
        };
        order_delivery_api::do_order_finish(OrderDeliveryHandleV1 { id: handle }, deadline_ms)
            .map_err(map_do_order_error)
    }

    fn fulfill_enqueue(
        &self,
        write: &cloud_data_bindings::builda::cloud::types::CloudWriteRequestV1,
    ) -> Result<(), CloudStateError> {
        cloud_data_bindings::builda::cloud::cloud_state_api::cloud_enqueue_state(write)
            .map(|_| ())
            .map_err(CloudStateError::from_enqueue_error)
    }

    fn game_data_host(&self) -> &dyn game_data::GameDataHost {
        &game_data::WIT_GAME_DATA
    }

    fn config_read(&self, table: &str) -> ConfigRead {
        use game_config_bindings::builda::game_config::game_config_api as wit;
        thread_local! {
            // The last content per table; the Host only resends it when the hash changes.
            static KNOWN: std::cell::RefCell<std::collections::BTreeMap<String, (String, std::rc::Rc<str>)>> =
                std::cell::RefCell::new(std::collections::BTreeMap::new());
        }
        KNOWN.with(|known| {
            let mut known = known.borrow_mut();
            let hash = known.get(table).map(|(hash, _)| hash.as_str());
            match wit::config_read(table, hash) {
                wit::ConfigReadResult::Ready(found) => {
                    let content: std::rc::Rc<str> = found.content.into();
                    known.insert(table.to_owned(), (found.hash, std::rc::Rc::clone(&content)));
                    ConfigRead::Ready(content)
                }
                wit::ConfigReadResult::Unchanged => match known.get(table) {
                    Some((_, content)) => ConfigRead::Ready(std::rc::Rc::clone(content)),
                    None => ConfigRead::Unavailable,
                },
                other => {
                    known.remove(table);
                    match other {
                        wit::ConfigReadResult::Pending => ConfigRead::Pending,
                        wit::ConfigReadResult::NotFound => ConfigRead::NotFound,
                        _ => ConfigRead::Unavailable,
                    }
                }
            }
        })
    }

    fn game_lifecycle_host(&self) -> &dyn game_lifecycle::GameLifecycleHost {
        &game_lifecycle::WIT_GAME_LIFECYCLE
    }

    fn request_drive(&self) {
        bindings::builda::async_runtime::async_waker::request_drive();
    }

    fn async_runtime_poll(&self, limit: u32) -> async_runtime::CompletionBatch {
        async_runtime::WIT_ASYNC_RUNTIME.poll(limit)
    }

    fn managed_queue_sync_registrations(
        &self,
        registrations: &[HostQueueRegistration],
    ) -> Result<(), HostQueueSyncError> {
        use managed_queue_bindings::builda::managed_queue::managed_queue_api as api;
        let registrations = registrations
            .iter()
            .map(|registration| api::Registration {
                namespace: registration.namespace.clone(),
                handler_id: registration.handler_id.clone(),
                compat_version: registration.compat_version,
            })
            .collect::<Vec<_>>();
        api::managed_queue_sync_registrations(&registrations).map_err(|error| match error {
            api::SyncError::CapabilityUnavailable => HostQueueSyncError::CapabilityUnavailable,
            api::SyncError::DefinitionConflict => HostQueueSyncError::DefinitionConflict,
            api::SyncError::TooManyRegistrations => HostQueueSyncError::TooManyRegistrations,
            api::SyncError::InvalidNamespace => HostQueueSyncError::InvalidNamespace,
            api::SyncError::InvalidHandlerId => HostQueueSyncError::InvalidHandlerId,
            api::SyncError::InvalidCompatVersion => HostQueueSyncError::InvalidCompatVersion,
            api::SyncError::DuplicateRegistration => HostQueueSyncError::DuplicateRegistration,
        })
    }

    fn managed_queue_claim(&self, limit: u32) -> Vec<HostDispatchedMessage> {
        use managed_queue_bindings::builda::managed_queue::managed_queue_api as api;
        api::managed_queue_claim(limit.min(16))
            .messages
            .into_iter()
            .map(|message| HostDispatchedMessage {
                handle: HostQueueDispatchHandle(message.handle.id),
                namespace: message.namespace,
                message_id: message.message_id,
                payload_json: message.payload_json,
                visible_until_millis: message.visible_until_millis,
            })
            .collect()
    }

    fn managed_queue_complete(
        &self,
        handle: HostQueueDispatchHandle,
        report: HostQueueReport,
    ) -> Result<(), HostQueueCompleteError> {
        use managed_queue_bindings::builda::managed_queue::managed_queue_api as api;
        let report = match report {
            HostQueueReport::Success => api::HandlerReport::Success,
            HostQueueReport::Failed(code) => api::HandlerReport::Failed(code),
        };
        api::managed_queue_complete(api::DispatchHandle { id: handle.0 }, &report).map_err(
            |error| match error {
                api::CompleteError::HandleUnknown => HostQueueCompleteError::HandleUnknown,
                api::CompleteError::HandleExpired => HostQueueCompleteError::HandleExpired,
                api::CompleteError::AlreadyCompleted => HostQueueCompleteError::AlreadyCompleted,
                api::CompleteError::CapabilityUnavailable => {
                    HostQueueCompleteError::CapabilityUnavailable
                }
            },
        )
    }

    fn managed_queue_release_dispatch(&self, handle: HostQueueDispatchHandle) {
        use managed_queue_bindings::builda::managed_queue::managed_queue_api as api;
        api::managed_queue_release_dispatch(api::DispatchHandle { id: handle.0 });
    }
}

thread_local! {
    static CYSJ_ROOM_HOST: RefCell<Option<Arc<dyn RoomHost>>> = const { RefCell::new(None) };
}

#[doc(hidden)]
/// Inject the Room Host for the current thread; the local Mock uses it to drive the same public SDK as online.
pub fn install_room_host(host: Arc<dyn RoomHost>) {
    CYSJ_ROOM_HOST.with(|current| current.replace(Some(host)));
}

/// Call the Host of the current execution environment; online it defaults to the WIT import, locally the Mock injects it explicitly.
fn with_room_host<T>(operation: impl FnOnce(&dyn RoomHost) -> T) -> T {
    CYSJ_ROOM_HOST.with(|current| match current.borrow().as_ref() {
        Some(host) => operation(host.as_ref()),
        None => operation(&WitRoomHost),
    })
}

/// Run against an explicitly installed Host (the local Mock). `None` online, where the caller uses its WIT import
/// directly so the import is linked only when the calling code is.
fn with_installed_room_host<T>(operation: impl FnOnce(&dyn RoomHost) -> T) -> Option<T> {
    CYSJ_ROOM_HOST.with(|current| current.borrow().as_ref().map(|host| operation(host.as_ref())))
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RoomEntryKind {
    Matchmaking,
    Lobby,
    Direct,
    Private,
    Tournament,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RoomOccupantKind {
    Human,
    Bot,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RoomMatchMode {
    Room,
    Pool,
    RankPool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RoomRosterSeat {
    pub seat_id: String,
    pub team_id: String,
    pub occupant_kind: RoomOccupantKind,
    pub user_id: Option<String>,
    pub bot_id: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RoomContext {
    pub room_id: String,
    pub room_name: String,
    pub tick_rate: u16,
    pub max_players: u16,
    pub schema_version: u16,
    pub entry_kind: RoomEntryKind,
    pub game_id: String,
    pub server_release_id: String,
    pub activity_id: String,
    pub activity_revision: u64,
    pub match_id: String,
    pub lobby_id: Option<String>,
    pub lobby_version: Option<u64>,
    pub match_key: String,
    pub match_mode: RoomMatchMode,
    pub room_route: String,
    pub room_type: String,
    pub artifact_id: String,
    pub roster: Vec<RoomRosterSeat>,
    pub launch_context_json: String,
}

impl RoomContext {
    /// Game Data of the current Room. The handle is bound to this generation and cannot move to the next Room.
    pub fn player_data(&self) -> PlayerData { PlayerData }

    pub fn game_data(&mut self) -> game_data::GameData {
        game_data::GameData
    }

    /// Reads a dynamic config table. The first read on a Worker returns
    /// `ConfigRead::Pending`; read again on a later tick.
    pub fn read_config(&self, table: &str) -> ConfigRead {
        with_room_host(|host| host.config_read(table))
    }

    /// Broadcasts a reliable binary gameplay message to every client in the Room.
    pub fn broadcast(&mut self, message_type: &str, payload: &[u8]) {
        self.broadcast_on(RoomChannel::GameReliable, message_type, payload)
    }

    /// Broadcast a binary message to all clients in the Room over the given standard channel.
    pub fn broadcast_on(&mut self, channel: RoomChannel, message_type: &str, payload: &[u8]) {
        with_room_host(|host| host.broadcast(channel, message_type, payload));
    }

    /// Broadcast a reliable JSON convenience message to all clients in the Room.
    pub fn broadcast_json<T: Serialize>(
        &mut self,
        message_type: &str,
        payload: &T,
    ) -> Result<(), serde_json::Error> {
        let bytes = serde_json::to_vec(payload)?;
        self.broadcast(message_type, &bytes);
        Ok(())
    }

    /// Broadcast a JSON convenience message over the given standard channel.
    pub fn broadcast_json_on<T: Serialize>(
        &mut self,
        channel: RoomChannel,
        message_type: &str,
        payload: &T,
    ) -> Result<(), serde_json::Error> {
        let bytes = serde_json::to_vec(payload)?;
        self.broadcast_on(channel, message_type, &bytes);
        Ok(())
    }

    /// Send a reliable binary gameplay message to the current connection of the given User ID.
    pub fn send_to_user(&mut self, user_id: &str, message_type: &str, payload: &[u8]) {
        self.send_to_user_on(RoomChannel::GameReliable, user_id, message_type, payload)
    }

    /// Send a binary message to the current connection of the given User ID over the given standard channel.
    pub fn send_to_user_on(
        &mut self,
        channel: RoomChannel,
        user_id: &str,
        message_type: &str,
        payload: &[u8],
    ) {
        with_room_host(|host| host.send_to_user(channel, user_id, message_type, payload));
    }

    /// Send a reliable JSON convenience message to the current connection of the given User ID.
    pub fn send_to_user_json<T: Serialize>(
        &mut self,
        user_id: &str,
        message_type: &str,
        payload: &T,
    ) -> Result<(), serde_json::Error> {
        let bytes = serde_json::to_vec(payload)?;
        self.send_to_user(user_id, message_type, &bytes);
        Ok(())
    }

    /// Send a JSON convenience message to the current connection of the given User ID over the given standard channel.
    pub fn send_to_user_json_on<T: Serialize>(
        &mut self,
        channel: RoomChannel,
        user_id: &str,
        message_type: &str,
        payload: &T,
    ) -> Result<(), serde_json::Error> {
        let bytes = serde_json::to_vec(payload)?;
        self.send_to_user_on(channel, user_id, message_type, &bytes);
        Ok(())
    }

    /// Set the full authoritative state; the platform reliably broadcasts it to current clients.
    pub fn set_state<T: Serialize>(&mut self, state: &T) -> Result<(), serde_json::Error> {
        let bytes = serde_json::to_vec(state)?;
        with_room_host(|host| host.set_state(&bytes));
        Ok(())
    }

    /// Submit an authoritative state patch; clients merge it recursively by object field.
    pub fn patch_state<T: Serialize>(&mut self, patch: &T) -> Result<(), serde_json::Error> {
        let bytes = serde_json::to_vec(patch)?;
        with_room_host(|host| host.patch_state(&bytes));
        Ok(())
    }

    /// Ask the public Room to stop accepting new players from matchmaking and Room invites.
    pub fn lock_room(&mut self) {
        with_room_host(|host| host.lock_room());
    }

    /// Ask the public Room to accept matchmaking and Room invites again while it still has capacity.
    pub fn release_room(&mut self) {
        with_room_host(|host| host.release_room());
    }

    /// Write a bounded Room debug log that is visible locally and briefly queryable by the author online.
    pub fn log(&mut self, level: &str, message: &str) {
        with_room_host(|host| host.log(level, message));
    }

    /// Ask the platform to close the current Room.
    pub fn disconnect(&mut self, reason: &str) {
        with_room_host(|host| host.close_room(reason));
    }

    /// Get a controlled random number provided by the platform.
    pub fn random_u64(&mut self) -> u64 {
        with_room_host(|host| host.random_u64())
    }

    /// Get UTC Unix milliseconds sampled by the trusted host, never going backwards for the current Room.
    pub fn unix_time_millis(&mut self) -> i64 {
        with_room_host(|host| host.unix_time_millis())
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RoomClient {
    pub session_id: String,
    pub user_id: String,
    pub role_id: String,
    pub seat_id: String,
    pub presence_epoch: u64,
}

impl RoomClient {
    /// Send a reliable binary gameplay message to the current client.
    pub fn send(&self, message_type: &str, payload: &[u8]) {
        self.send_on(RoomChannel::GameReliable, message_type, payload)
    }

    /// Send a message to the current client over the given standard channel.
    pub fn send_on(&self, channel: RoomChannel, message_type: &str, payload: &[u8]) {
        with_room_host(|host| host.send(channel, &self.session_id, message_type, payload));
    }

    /// Send a reliable JSON convenience message to the current client.
    pub fn send_json<T: Serialize>(
        &self,
        message_type: &str,
        payload: &T,
    ) -> Result<(), serde_json::Error> {
        let bytes = serde_json::to_vec(payload)?;
        self.send(message_type, &bytes);
        Ok(())
    }

    /// Send a JSON convenience message over the given standard channel.
    pub fn send_json_on<T: Serialize>(
        &self,
        channel: RoomChannel,
        message_type: &str,
        payload: &T,
    ) -> Result<(), serde_json::Error> {
        let bytes = serde_json::to_vec(payload)?;
        self.send_on(channel, message_type, &bytes);
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RoomMessage {
    pub client: RoomClient,
    pub channel: RoomChannel,
    pub message_type: String,
    pub payload: Vec<u8>,
    pub sequence: u64,
}

impl RoomMessage {
    /// Return the unconverted message payload.
    pub fn bytes(&self) -> &[u8] {
        &self.payload
    }

    /// Parse the message payload into a user-defined JSON type.
    pub fn json<T: DeserializeOwned>(&self) -> Result<T, serde_json::Error> {
        serde_json::from_slice(&self.payload)
    }
}

pub trait Room: Default + Serialize + DeserializeOwned + 'static {
    /// Initialize authoritative state when the Room is created.
    fn on_create(&mut self, context: &mut RoomContext);

    /// Declares minute-level handlers; the SDK calls this from the load entry shared by create and restore, so do not write the registration twice.
    fn configure_game_lifecycle(
        &mut self,
        _registrar: &mut game_lifecycle::GameLifecycleRegistrar<'_>,
    ) {
    }

    /// Called by the SDK after on_create / on_restore to sync the registrations to the Host.
    fn load_game_lifecycle_registrations(
        &mut self,
    ) -> Result<(), game_lifecycle::GameLifecycleSyncError> {
        game_lifecycle::load_author_registrations(|registrar| {
            self.configure_game_lifecycle(registrar);
        })
    }

    /// Register handlers for platform-managed queues. Registration never opens a queue.
    fn configure_game_queues(&mut self, _registrar: &mut GameQueueRegistrar) {}

    /// Synchronize configured handlers with the current Host generation.
    fn load_game_queue_registrations(&mut self) -> Result<(), GameQueueSyncError> {
        managed_queue::load_registrations(|registrar| self.configure_game_queues(registrar))
    }

    /// Registers player state after a client passes platform authentication and joins.
    fn on_join(&mut self, context: &mut RoomContext, client: RoomClient);

    /// The client is temporarily disconnected; the Seat is kept, and game logic must not run final cleanup here.
    fn on_disconnect(
        &mut self,
        _context: &mut RoomContext,
        _client: RoomClient,
        _reason: &str,
        _reconnect_deadline_at_millis: i64,
    ) {
    }

    /// The client reconnected within the grace period with a higher Presence epoch.
    fn on_reconnect(&mut self, _context: &mut RoomContext, _client: RoomClient) {}

    /// Clean up player state when a client finally leaves the Room.
    fn on_leave(&mut self, context: &mut RoomContext, client: RoomClient, reason: &str);

    /// Handle a message the client sent to the Room.
    fn on_message(&mut self, context: &mut RoomContext, message: RoomMessage);

    /// Advance the authoritative simulation at the server-configured fixed time step.
    fn on_tick(&mut self, context: &mut RoomContext, delta_ms: u32);

    /// Produce the full Room state at a consistent tick boundary; implementations must not send messages or modify Host state.
    fn on_checkpoint(
        &mut self,
        _context: &mut RoomContext,
        _reason: CheckpointReason,
    ) -> Result<RoomSnapshot, String> {
        RoomSnapshot::json(1, self).map_err(|error| error.to_string())
    }

    /// Restore the full Room state on a new generation; the restore path does not call on_create.
    fn on_restore(
        &mut self,
        _context: &mut RoomContext,
        snapshot: RoomSnapshot,
        _reason: ActivationReason,
    ) -> Result<(), String> {
        if snapshot.schema_version != 1 {
            return Err(format!(
                "Unsupported Room checkpoint version: {}",
                snapshot.schema_version
            ));
        }
        *self = snapshot.decode_json().map_err(|error| error.to_string())?;
        Ok(())
    }

    /// Resume execution after the Directory commits the new generation as the primary Room.
    fn on_activated(&mut self, _context: &mut RoomContext, _reason: ActivationReason) {}

    /// Release state held by user logic before the Room is destroyed, with an explicit reason.
    fn on_dispose(&mut self, context: &mut RoomContext, reason: DisposeReason);
}

#[doc(hidden)]
pub fn convert_checkpoint_reason(
    value: bindings::cysj::room::types::CheckpointReason,
) -> CheckpointReason {
    match value {
        bindings::cysj::room::types::CheckpointReason::Transfer => CheckpointReason::Transfer,
        bindings::cysj::room::types::CheckpointReason::Periodic => CheckpointReason::Periodic,
    }
}

#[doc(hidden)]
pub fn convert_activation_reason(
    value: bindings::cysj::room::types::ActivationReason,
) -> ActivationReason {
    match value {
        bindings::cysj::room::types::ActivationReason::Transfer => ActivationReason::Transfer,
        bindings::cysj::room::types::ActivationReason::Recovery => ActivationReason::Recovery,
    }
}

#[doc(hidden)]
pub fn convert_dispose_reason(value: bindings::cysj::room::types::DisposeReason) -> DisposeReason {
    match value {
        bindings::cysj::room::types::DisposeReason::Completed => DisposeReason::Completed,
        bindings::cysj::room::types::DisposeReason::Migrated => DisposeReason::Migrated,
        bindings::cysj::room::types::DisposeReason::Shutdown => DisposeReason::Shutdown,
        bindings::cysj::room::types::DisposeReason::RuntimeError => DisposeReason::RuntimeError,
    }
}

#[doc(hidden)]
pub fn convert_context(value: bindings::cysj::room::types::RoomContext) -> RoomContext {
    RoomContext {
        room_id: value.room_id,
        room_name: value.room_name,
        tick_rate: value.tick_rate,
        max_players: value.max_players,
        schema_version: value.schema_version,
        entry_kind: match value.entry_kind {
            bindings::cysj::room::types::EntryKind::Matchmaking => RoomEntryKind::Matchmaking,
            bindings::cysj::room::types::EntryKind::Lobby => RoomEntryKind::Lobby,
            bindings::cysj::room::types::EntryKind::Direct => RoomEntryKind::Direct,
            bindings::cysj::room::types::EntryKind::Private => RoomEntryKind::Private,
            bindings::cysj::room::types::EntryKind::Tournament => RoomEntryKind::Tournament,
        },
        game_id: value.game_id,
        server_release_id: value.server_release_id,
        activity_id: value.activity_id,
        activity_revision: value.activity_revision,
        match_id: value.match_id,
        lobby_id: value.lobby_id,
        lobby_version: value.lobby_version,
        match_key: value.match_key,
        match_mode: match value.match_mode {
            bindings::cysj::room::types::MatchMode::Room => RoomMatchMode::Room,
            bindings::cysj::room::types::MatchMode::Pool => RoomMatchMode::Pool,
            bindings::cysj::room::types::MatchMode::RankPool => RoomMatchMode::RankPool,
        },
        room_route: value.room_route,
        room_type: value.room_type,
        artifact_id: value.artifact_id,
        roster: value
            .roster
            .into_iter()
            .map(|seat| RoomRosterSeat {
                seat_id: seat.seat_id,
                team_id: seat.team_id,
                occupant_kind: match seat.occupant_kind {
                    bindings::cysj::room::types::OccupantKind::Human => RoomOccupantKind::Human,
                    bindings::cysj::room::types::OccupantKind::Bot => RoomOccupantKind::Bot,
                },
                user_id: seat.user_id,
                bot_id: seat.bot_id,
            })
            .collect(),
        launch_context_json: value.launch_context_json,
    }
}

#[doc(hidden)]
pub fn convert_client(
    client_id: String,
    user_id: String,
    role_id: String,
    seat_id: String,
    presence_epoch: u64,
) -> RoomClient {
    RoomClient {
        session_id: client_id,
        user_id,
        role_id,
        seat_id,
        presence_epoch,
    }
}

#[doc(hidden)]
pub fn convert_message(value: bindings::cysj::room::types::ClientMessage) -> RoomMessage {
    RoomMessage {
        client: convert_client(
            value.client_id,
            value.user_id,
            value.role_id,
            value.seat_id,
            value.presence_epoch,
        ),
        channel: match value.channel {
            bindings::cysj::room::types::Channel::ControlReliable => RoomChannel::ControlReliable,
            bindings::cysj::room::types::Channel::GameReliable => RoomChannel::GameReliable,
            bindings::cysj::room::types::Channel::StateUnreliable => RoomChannel::StateUnreliable,
        },
        message_type: value.message_type,
        payload: value.payload,
        sequence: value.sequence,
    }
}

#[macro_export]
macro_rules! export_room {
    ($room:ident) => {
        // Component exports exist only in the WebAssembly build; native builds (cargo build/test,
        // local Mock binaries) compile the Room type without them, so no user cfg is needed.
        #[cfg(target_arch = "wasm32")]
        const _: () = {
        struct CysjRoomComponent;

        std::thread_local! {
            static CYSJ_ROOM_INSTANCE: std::cell::RefCell<$room> =
                std::cell::RefCell::new(<$room as Default>::default());
            static CYSJ_ROOM_CONTEXT: std::cell::RefCell<Option<$crate::RoomContext>> =
                const { std::cell::RefCell::new(None) };
        }

        impl $crate::bindings::exports::cysj::room::guest::Guest for CysjRoomComponent {
            fn on_create(context: $crate::bindings::cysj::room::types::RoomContext) {
                $crate::discard_game_data_generation();
                $crate::discard_game_lifecycle_generation();
                $crate::discard_game_queues_generation();
                let mut context = $crate::convert_context(context);
                CYSJ_ROOM_INSTANCE.with(|room| {
                    let mut room = room.borrow_mut();
                    <$room as $crate::Room>::on_create(&mut room, &mut context);
                    if let Err(error) = room.load_game_lifecycle_registrations() {
                        $crate::log_game_lifecycle_sync_error(error);
                    }
                    if let Err(error) = room.load_game_queue_registrations() {
                        $crate::log_game_queue_sync_error(error);
                    }
                });
                CYSJ_ROOM_CONTEXT.with(|stored| stored.replace(Some(context)));
            }

            fn on_join(event: $crate::bindings::cysj::room::types::ClientJoin) {
                let client = $crate::convert_client(
                    event.client_id,
                    event.user_id,
                    event.role_id,
                    event.seat_id,
                    event.presence_epoch,
                );
                CYSJ_ROOM_CONTEXT.with(|stored| {
                    let mut stored = stored.borrow_mut();
                    let context = stored.as_mut().expect("Room context is not initialized");
                    CYSJ_ROOM_INSTANCE.with(|room| {
                        <$room as $crate::Room>::on_join(
                            &mut room.borrow_mut(),
                            context,
                            client,
                        )
                    });
                });
            }

            fn on_disconnect(event: $crate::bindings::cysj::room::types::ClientDisconnect) {
                let client = $crate::convert_client(
                    event.client_id,
                    event.user_id,
                    event.role_id,
                    event.seat_id,
                    event.presence_epoch,
                );
                CYSJ_ROOM_CONTEXT.with(|stored| {
                    let mut stored = stored.borrow_mut();
                    let context = stored.as_mut().expect("Room context is not initialized");
                    CYSJ_ROOM_INSTANCE.with(|room| {
                        <$room as $crate::Room>::on_disconnect(
                            &mut room.borrow_mut(),
                            context,
                            client,
                            &event.reason,
                            event.reconnect_deadline_at_millis,
                        )
                    });
                });
            }

            fn on_reconnect(event: $crate::bindings::cysj::room::types::ClientReconnect) {
                let client = $crate::convert_client(
                    event.client_id,
                    event.user_id,
                    event.role_id,
                    event.seat_id,
                    event.presence_epoch,
                );
                CYSJ_ROOM_CONTEXT.with(|stored| {
                    let mut stored = stored.borrow_mut();
                    let context = stored.as_mut().expect("Room context is not initialized");
                    CYSJ_ROOM_INSTANCE.with(|room| {
                        <$room as $crate::Room>::on_reconnect(
                            &mut room.borrow_mut(),
                            context,
                            client,
                        )
                    });
                });
            }

            fn on_leave(event: $crate::bindings::cysj::room::types::ClientLeave) {
                let client = $crate::convert_client(
                    event.client_id,
                    event.user_id,
                    event.role_id,
                    event.seat_id,
                    event.presence_epoch,
                );
                CYSJ_ROOM_CONTEXT.with(|stored| {
                    let mut stored = stored.borrow_mut();
                    let context = stored.as_mut().expect("Room context is not initialized");
                    CYSJ_ROOM_INSTANCE.with(|room| {
                        <$room as $crate::Room>::on_leave(
                            &mut room.borrow_mut(),
                            context,
                            client,
                            &event.reason,
                        )
                    });
                });
            }

            fn on_message(message: $crate::bindings::cysj::room::types::ClientMessage) {
                let message = $crate::convert_message(message);
                CYSJ_ROOM_CONTEXT.with(|stored| {
                    let mut stored = stored.borrow_mut();
                    let context = stored.as_mut().expect("Room context is not initialized");
                    CYSJ_ROOM_INSTANCE.with(|room| {
                        <$room as $crate::Room>::on_message(
                            &mut room.borrow_mut(),
                            context,
                            message,
                        )
                    });
                });
            }

            fn on_tick(delta_ms: u32) {
                $crate::drive_order_callbacks();
                $crate::drive_game_data();
                $crate::drive_game_lifecycle();
                $crate::drive_game_queues();
                CYSJ_ROOM_CONTEXT.with(|stored| {
                    let mut stored = stored.borrow_mut();
                    let context = stored.as_mut().expect("Room context is not initialized");
                    CYSJ_ROOM_INSTANCE.with(|room| {
                        <$room as $crate::Room>::on_tick(
                            &mut room.borrow_mut(),
                            context,
                            delta_ms,
                        )
                    });
                });
            }

            fn on_checkpoint(
                reason: $crate::bindings::cysj::room::types::CheckpointReason,
            ) -> Result<$crate::bindings::cysj::room::types::RoomSnapshot, String> {
                CYSJ_ROOM_CONTEXT.with(|stored| {
                    let mut stored = stored.borrow_mut();
                    let context = stored.as_mut().expect("Room context is not initialized");
                    CYSJ_ROOM_INSTANCE.with(|room| {
                        <$room as $crate::Room>::on_checkpoint(
                            &mut room.borrow_mut(),
                            context,
                            $crate::convert_checkpoint_reason(reason),
                        )
                        .map(|snapshot| $crate::bindings::cysj::room::types::RoomSnapshot {
                            schema_version: snapshot.schema_version,
                            data: snapshot.data,
                        })
                    })
                })
            }

            fn on_restore(
                context: $crate::bindings::cysj::room::types::RoomContext,
                snapshot: $crate::bindings::cysj::room::types::RoomSnapshot,
                reason: $crate::bindings::cysj::room::types::ActivationReason,
            ) -> Result<(), String> {
                $crate::discard_game_data_generation();
                $crate::discard_game_lifecycle_generation();
                $crate::discard_game_queues_generation();
                let mut context = $crate::convert_context(context);
                let snapshot = $crate::RoomSnapshot {
                    schema_version: snapshot.schema_version,
                    data: snapshot.data,
                };
                let result = CYSJ_ROOM_INSTANCE.with(|room| {
                    let mut room = room.borrow_mut();
                    let restored = <$room as $crate::Room>::on_restore(
                        &mut room,
                        &mut context,
                        snapshot,
                        $crate::convert_activation_reason(reason),
                    );
                    if restored.is_ok() {
                        if let Err(error) = room.load_game_lifecycle_registrations() {
                            $crate::log_game_lifecycle_sync_error(error);
                        }
                        if let Err(error) = room.load_game_queue_registrations() {
                            $crate::log_game_queue_sync_error(error);
                        }
                    }
                    restored
                });
                if result.is_ok() {
                    CYSJ_ROOM_CONTEXT.with(|stored| stored.replace(Some(context)));
                }
                result
            }

            fn on_activated(reason: $crate::bindings::cysj::room::types::ActivationReason) {
                CYSJ_ROOM_CONTEXT.with(|stored| {
                    let mut stored = stored.borrow_mut();
                    let context = stored.as_mut().expect("Room context is not initialized");
                    CYSJ_ROOM_INSTANCE.with(|room| {
                        <$room as $crate::Room>::on_activated(
                            &mut room.borrow_mut(),
                            context,
                            $crate::convert_activation_reason(reason),
                        )
                    });
                });
            }

            fn on_dispose(reason: $crate::bindings::cysj::room::types::DisposeReason) {
                $crate::discard_game_data_generation();
                $crate::discard_game_lifecycle_generation();
                $crate::discard_game_queues_generation();
                CYSJ_ROOM_CONTEXT.with(|stored| {
                    let mut stored = stored.borrow_mut();
                    let context = stored.as_mut().expect("Room context is not initialized");
                    CYSJ_ROOM_INSTANCE.with(|room| {
                        <$room as $crate::Room>::on_dispose(
                            &mut room.borrow_mut(),
                            context,
                            $crate::convert_dispose_reason(reason),
                        )
                    });
                    stored.take();
                });
            }
        }

        impl $crate::bindings::exports::builda::async_runtime::async_driver::Guest for CysjRoomComponent {
            fn drive() -> bool { $crate::drive_async() }
        }

        $crate::bindings::export!(CysjRoomComponent with_types_in $crate::bindings);
        };
    };
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde::{Deserialize, Serialize};

    struct TimeHost(i64);

    impl RoomHost for TimeHost {
        fn log(&self, _level: &str, _message: &str) {}
        fn broadcast(&self, _channel: RoomChannel, _message_type: &str, _payload: &[u8]) {}
        fn send(
            &self,
            _channel: RoomChannel,
            _client_id: &str,
            _message_type: &str,
            _payload: &[u8],
        ) {
        }
        fn send_to_user(
            &self,
            _channel: RoomChannel,
            _user_id: &str,
            _message_type: &str,
            _payload: &[u8],
        ) {
        }
        fn set_state(&self, _payload: &[u8]) {}
        fn patch_state(&self, _payload: &[u8]) {}
        fn lock_room(&self) {}
        fn release_room(&self) {}
        fn close_room(&self, _reason: &str) {}
        fn random_u64(&self) -> u64 {
            0
        }
        fn unix_time_millis(&self) -> i64 {
            self.0
        }

        fn do_order_start(&self, _order_id: &str, _deadline_ms: u32) -> Result<u64, DoOrderError> {
            Ok(7)
        }

        fn do_order_poll(&self, _handle: u64) -> HostOrderDeliveryPoll {
            HostOrderDeliveryPoll::Allowed(VerifiedOrder {
                order_id: "order-1".into(),
                pay_id: "diamonds-100".into(),
            })
        }

        fn do_order_finish(&self, _handle: u64, _deadline_ms: u32) -> Result<(), DoOrderError> {
            Ok(())
        }
    }

    #[derive(Debug, Default, Deserialize, PartialEq, Serialize)]
    struct StatefulRoom {
        scores: Vec<u32>,
        phase: String,
        timer_millis: u64,
        settlement_id: String,
    }

    impl Room for StatefulRoom {
        /// The test Room needs no Host behavior during creation.
        fn on_create(&mut self, _context: &mut RoomContext) {}

        /// The test Room does not handle player joins.
        fn on_join(&mut self, _context: &mut RoomContext, _client: RoomClient) {}

        /// The test Room does not handle player leaves.
        fn on_leave(&mut self, _context: &mut RoomContext, _client: RoomClient, _reason: &str) {}

        /// The test Room does not handle messages.
        fn on_message(&mut self, _context: &mut RoomContext, _message: RoomMessage) {}

        /// The test Room does not advance ticks.
        fn on_tick(&mut self, _context: &mut RoomContext, _delta_ms: u32) {}

        /// The test Room has no extra destroy behavior.
        fn on_dispose(&mut self, _context: &mut RoomContext, _reason: DisposeReason) {}
    }

    /// Build a minimal Room context that does not call the Host.
    fn context() -> RoomContext {
        RoomContext {
            room_id: "room-1".to_string(),
            room_name: "stateful".to_string(),
            tick_rate: 20,
            max_players: 2,
            schema_version: 1,
            entry_kind: RoomEntryKind::Matchmaking,
            game_id: "game-1".to_string(),
            server_release_id: "release-1".to_string(),
            activity_id: "activity-1".to_string(),
            activity_revision: 1,
            match_id: "match-1".to_string(),
            lobby_id: None,
            lobby_version: None,
            match_key: "ranked".to_string(),
            match_mode: RoomMatchMode::Pool,
            room_route: "ranked".to_string(),
            room_type: "match".to_string(),
            artifact_id: "artifact-1".to_string(),
            roster: Vec::new(),
            launch_context_json: "{}".to_string(),
        }
    }

    /// The default lifecycle must save and restore the full Room instead of calling on_create again.
    #[test]
    fn default_checkpoint_restores_complete_room_state() {
        let expected = StatefulRoom {
            scores: vec![7, 11],
            phase: "playing".to_string(),
            timer_millis: 12_345,
            settlement_id: "settlement-1".to_string(),
        };
        let mut source = expected;
        let mut room_context = context();
        let snapshot = source
            .on_checkpoint(&mut room_context, CheckpointReason::Periodic)
            .expect("generate default checkpoint");
        source.scores[0] = 99;
        source.phase = "finished".to_string();

        source
            .on_restore(&mut room_context, snapshot, ActivationReason::Recovery)
            .expect("restore default checkpoint");

        assert_eq!(source.scores, vec![7, 11]);
        assert_eq!(source.phase, "playing");
        assert_eq!(source.timer_millis, 12_345);
        assert_eq!(source.settlement_id, "settlement-1");
    }

    #[test]
    fn trusted_order_context_is_cleared_when_callback_panics() {
        install_room_host(Arc::new(TimeHost(0)));
        do_order("order-1", |result| {
            let OrderDeliveryResult::Allowed(order) = result else {
                panic!("expected allowed");
            };
            assert_eq!(order.pay_id, "diamonds-100");
            assert_eq!(verified_order().unwrap().pay_id, "diamonds-100");
            panic!("grant failed");
        })
        .unwrap();
        assert!(std::panic::catch_unwind(drive_order_callbacks).is_err());
        assert_eq!(verified_order(), None);
    }

    #[test]
    fn fulfill_is_only_allowed_inside_true_callback() {
        install_room_host(Arc::new(TimeHost(0)));
        assert_eq!(fulfill(&[]).unwrap_err().code, "not-ready");
        do_order("order-1", |result| {
            assert!(matches!(result, OrderDeliveryResult::Allowed(_)));
            assert!(fulfill(&[]).is_ok());
            assert_eq!(
                fulfill(&[
                    cloud_data_bindings::builda::cloud::types::CloudWriteRequestV1 {
                        role_id: "role-1".into(),
                        key: "builda.order.order-1".into(),
                        operation: cloud_data_bindings::builda::cloud::types::CloudOperation::Set,
                        value: None,
                        delta: None,
                        schema_id: String::new(),
                        schema_version: 0,
                    }
                ])
                .unwrap_err()
                .code,
                "schema-error"
            );
        })
        .unwrap();
        drive_order_callbacks();
        assert_eq!(fulfill(&[]).unwrap_err().code, "not-ready");
    }

    /// The public RoomContext time API must delegate to the Host injected by the current execution environment.
    #[test]
    fn unix_time_millis_delegates_to_room_host() {
        install_room_host(Arc::new(TimeHost(1_700_000_000_123)));
        assert_eq!(context().unix_time_millis(), 1_700_000_000_123);
    }

    #[test]
    fn cloud_state_error_maps_wit_and_legacy_codes() {
        assert_eq!(
            CloudStateError::from_code("schema-error").code,
            "schema-error"
        );
        assert_eq!(
            CloudStateError::from_code("Error: schema-error").code,
            "schema-error"
        );
        assert_eq!(
            CloudStateError::from_code("capability_unavailable").code,
            "capability-unavailable"
        );
        assert_eq!(
            CloudStateError::from_code("invalid variant tag for int64Value").code,
            "guest-abi"
        );
        assert_eq!(
            CloudStateError::from_enqueue_error(
                cloud_data_bindings::builda::cloud::types::EnqueueErrorV1::SchemaError
            )
            .code,
            "schema-error"
        );
    }

    struct OutcomeHost(HostOrderDeliveryPoll);

    impl RoomHost for OutcomeHost {
        fn log(&self, _level: &str, _message: &str) {}
        fn broadcast(&self, _channel: RoomChannel, _message_type: &str, _payload: &[u8]) {}
        fn send(
            &self,
            _channel: RoomChannel,
            _client_id: &str,
            _message_type: &str,
            _payload: &[u8],
        ) {
        }
        fn set_state(&self, _payload: &[u8]) {}
        fn patch_state(&self, _payload: &[u8]) {}
        fn lock_room(&self) {}
        fn release_room(&self) {}
        fn close_room(&self, _reason: &str) {}
        fn random_u64(&self) -> u64 {
            0
        }
        fn unix_time_millis(&self) -> i64 {
            0
        }
        fn do_order_start(&self, _order_id: &str, _deadline_ms: u32) -> Result<u64, DoOrderError> {
            Ok(8)
        }
        fn do_order_poll(&self, _handle: u64) -> HostOrderDeliveryPoll {
            self.0.clone()
        }
        fn do_order_finish(&self, _handle: u64, _deadline_ms: u32) -> Result<(), DoOrderError> {
            Ok(())
        }
    }

    #[test]
    fn do_order_reports_manual_review() {
        install_room_host(Arc::new(OutcomeHost(HostOrderDeliveryPoll::ManualReview)));
        let received = std::rc::Rc::new(std::cell::RefCell::new(None));
        let captured = received.clone();
        do_order("order-1", move |result| {
            *captured.borrow_mut() = Some(result);
        })
        .unwrap();
        drive_order_callbacks();
        assert_eq!(*received.borrow(), Some(OrderDeliveryResult::ManualReview));
    }

    #[test]
    fn do_order_maps_completed_to_already_delivered() {
        install_room_host(Arc::new(OutcomeHost(HostOrderDeliveryPoll::Completed)));
        let received = std::rc::Rc::new(std::cell::RefCell::new(None));
        let captured = received.clone();
        do_order("order-1", move |result| {
            *captured.borrow_mut() = Some(result);
        })
        .unwrap();
        drive_order_callbacks();
        assert_eq!(
            *received.borrow(),
            Some(OrderDeliveryResult::AlreadyDelivered)
        );
    }
}

/// Independent event safe point. It does not invoke Room lifecycle callbacks.
pub fn drive_async() -> bool { async_runtime::drive_async() }

fn capture_async_waker() -> Arc<dyn Fn() + Send + Sync> {
    let host = CYSJ_ROOM_HOST.with(|current| current.borrow().as_ref().map(Arc::downgrade));
    let owner = std::thread::current().id();
    Arc::new(move || {
        if let Some(host) = &host { if let Some(host) = host.upgrade() { host.request_drive(); } }
        else if std::thread::current().id() == owner { WitRoomHost.request_drive(); }
    })
}
