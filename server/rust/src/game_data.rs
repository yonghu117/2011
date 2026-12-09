//! Replay uses the published ID window and recent decisions per resource.
//! Explicit mutation IDs retry known requests; expiry does not prove the original
//! write failed. An already unknown operation remains unknown after eviction.
//! Recover with the original handle, never another ID. See README.md for
//! recovery and time-based recipes. No first-send flag is exposed to authors.
//! Game Data author API. Network, credentials, and CAS retries stay on the Host.

use std::{
    cell::RefCell,
    collections::{BTreeMap, BTreeSet, VecDeque},
    future::Future,
    marker::PhantomData,
    panic::{AssertUnwindSafe, catch_unwind},
    pin::Pin,
    rc::Rc,
    task::{Context, Poll as TaskPoll},
};

use serde_json::{Number, Value};

use crate::with_room_host;

const I64_MIN: i128 = i64::MIN as i128;
const I64_MAX: i128 = i64::MAX as i128;
const SCORE_ABS_MAX: i128 = 9_007_199_254_740_991;
pub(crate) const MAX_TRANSITIONS: usize = 16;
pub(crate) const MAX_CALLBACKS: usize = 4;
const GAME_DATA_MESSAGE_QUEUE_ENABLED: bool = false;

#[cfg(test)]
thread_local! {
    static MESSAGE_QUEUE_TEST_ENABLED: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

pub(crate) fn message_queue_enabled() -> bool {
    #[cfg(test)]
    if MESSAGE_QUEUE_TEST_ENABLED.with(std::cell::Cell::get) {
        return true;
    }
    GAME_DATA_MESSAGE_QUEUE_ENABLED
}

#[cfg(test)]
pub(crate) struct MessageQueueTestGuard(bool);

#[cfg(test)]
pub(crate) fn enable_message_queue_for_test() -> MessageQueueTestGuard {
    let previous = MESSAGE_QUEUE_TEST_ENABLED.with(|enabled| enabled.replace(true));
    MessageQueueTestGuard(previous)
}

#[cfg(test)]
impl Drop for MessageQueueTestGuard {
    fn drop(&mut self) {
        MESSAGE_QUEUE_TEST_ENABLED.with(|enabled| enabled.set(self.0));
    }
}

fn disabled_message_queue_operation<T: Decode>(kind: ResultKind, mutation_id: Option<String>) -> Operation<T> {
    let mut operation = immediate(
        kind,
        "unsupported-capability",
        Some("game_data_message_queue_disabled"),
    );
    if let Some(error) = operation.immediate.as_mut() {
        error.mutation_id = mutation_id;
    }
    operation
}

fn disabled_message_queue_future<T: Decode>(kind: ResultKind, mutation_id: Option<String>) -> GameDataFuture<T> {
    let operation = disabled_message_queue_operation(kind, mutation_id);
    operation_to_future(kind, operation)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ResultKind {
    ObjectRead,
    ObjectBatch,
    ObjectWrite,
    ObjectRemove,
    ObjectListKeys,
    SortedWrite,
    SortedScore,
    SortedPage,
    SortedRank,
    SortedCount,
    SortedRemove,
    QueueEnqueue,
    QueueReceive,
    QueueAck,
    CounterRead,
    CounterWrite,
    CounterRemove,
    Capabilities,
}

impl ResultKind {
    fn is_message_queue(self) -> bool {
        matches!(self, Self::QueueEnqueue | Self::QueueReceive | Self::QueueAck)
    }

    fn is_write(self) -> bool {
        matches!(
            self,
            Self::ObjectWrite
                | Self::ObjectRemove
                | Self::SortedWrite
                | Self::SortedRemove
                | Self::QueueEnqueue
                | Self::QueueReceive
                | Self::QueueAck
                | Self::CounterWrite
                | Self::CounterRemove
        )
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RecoveryError {
    pub code: String,
    pub reason: Option<String>,
}

#[derive(Debug, Clone)]
pub struct GameDataError<T> {
    pub code: String,
    pub request_id: String,
    pub reason: Option<String>,
    pub mutation_id: Option<String>,
    pub retry_after_ms: Option<u32>,
    pub recovery_handle: Option<RecoveryHandle<T>>,
    pub recovery_error: Option<RecoveryError>,
    _marker: PhantomData<fn(T) -> T>,
}

impl<T> GameDataError<T> {
    /// Human-readable local explanation. Use `code` and `reason` for program logic.
    pub fn message(&self) -> &'static str {
        game_data_error_message(&self.code, self.reason.as_deref())
    }
}

impl<T> std::fmt::Display for GameDataError<T> {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(self.message())
    }
}

/// Explain an error without interpreting an unknown write as a failed write.
pub fn game_data_error_message(code: &str, reason: Option<&str>) -> &'static str {
    match (code, reason) {
        ("outcome_unknown", _) => "The write result is unknown. Keep any original recovery handle and do not submit a new write.",
        ("rate_limited", Some("game_write_limit")) => "This game's writes exceeded the per-game limit. The request was not executed; retry after the indicated delay if provided, or write less often.",
        ("rate_limited", Some("key_write_limit")) => "Writes to this key exceeded the per-key limit. The request was not executed; retry after the indicated delay if provided, or spread or batch writes.",
        ("rate_limited", Some("circuit_open")) => "Game Data is temporarily paused after repeated service failures. The request was not executed; retry after the indicated delay if provided.",
        ("rate_limited", Some("replica_busy")) => "Game Data is temporarily busy. The request was not executed; retry after the indicated delay if provided.",
        ("rate_limited", Some("quota_wait_too_long")) => "This game is using more Game Data traffic than its current allowance. The request was not executed; retry after the indicated delay if provided, or read and write less data.",
        ("rate_limited", Some("quota_queue_full")) => "Too many of this game's Game Data requests are waiting for traffic allowance. The request was not executed; retry after the indicated delay if provided, and limit concurrent calls.",
        ("rate_limited", Some("quota_deadline_short")) => "This call did not have enough time left to wait for traffic allowance. The request was not executed; use a longer timeout or reduce Game Data traffic.",
        ("rate_limited", Some("quota_replica_memory")) => "Game Data is temporarily busy. The request was not executed; retry after the indicated delay if provided.",
        ("rate_limited", Some("quota_shutdown")) => "Game Data is temporarily unable to accept this request. The request was not executed; retry after the indicated delay if provided.",
        ("rate_limited", Some("attempt_budget_exhausted")) => "The Game Data request stayed rate limited until its retry budget ran out. Retry later with a bounded backoff, or reduce Game Data traffic.",
        ("rate_limited", _) => "The Game Data request was rate limited. Check the reason and retry after the indicated delay if provided.",
        ("capacity_exceeded", Some("index_members")) => "This sorted index is full, so new members are refused. Remove members that no longer apply. If the index may lose members at one end (the oldest or the worst scores, not a waiting list), open it with bounded_index; its first write permanently deletes every member beyond max_entries.",
        ("conflict", Some("index_declaration_mismatch")) => "This index was declared with a different keep or period. Use the original declaration, a new namespace, or clear the index first. No data was changed.",
        ("invalid_argument", Some("index_max_entries_exceeds_limit")) => "max_entries is above the platform limit. Lower it to the limit reported by bounded_index_limits.",
        ("invalid_argument", Some("invalid_index_policy")) => "The bounded index policy is invalid. max_entries must be at least 1.",
        ("forbidden", Some("game_data_blocked")) => "Game Data for this game was stopped by the platform. Contact the platform for help.",
        _ => "The Game Data request failed. Check the error code and reason.",
    }
}

#[derive(Debug)]
pub struct RecoveryHandle<T> {
    id: u64,
    kind: ResultKind,
    /// Invariant in T so a handle for one result cannot be passed as another.
    _marker: PhantomData<fn(T) -> T>,
}

impl<T> RecoveryHandle<T> {
    pub(crate) fn new(id: u64, kind: ResultKind) -> Self {
        Self { id, kind, _marker: PhantomData }
    }

    pub fn id(&self) -> u64 {
        self.id
    }

    pub fn kind(&self) -> ResultKind {
        self.kind
    }
}

impl<T> Clone for RecoveryHandle<T> {
    fn clone(&self) -> Self {
        Self::new(self.id, self.kind)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CallOptions {
    pub timeout_ms: Option<u32>,
}

impl Default for CallOptions {
    fn default() -> Self {
        Self { timeout_ms: None }
    }
}

/// Object read options. `fresh` is kept for compatibility, has no guaranteed effect and should not be set.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ReadOptions {
    pub timeout_ms: Option<u32>,
    pub fresh: bool,
}

impl From<CallOptions> for ReadOptions {
    fn from(options: CallOptions) -> Self {
        Self { timeout_ms: options.timeout_ms, fresh: false }
    }
}

impl ReadOptions {
    fn call(self) -> CallOptions {
        CallOptions { timeout_ms: self.timeout_ms }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WriteOptions {
    pub timeout_ms: Option<u32>,
    pub mutation_id: Option<String>,
}

impl Default for WriteOptions {
    fn default() -> Self {
        Self { timeout_ms: None, mutation_id: None }
    }
}

impl WriteOptions {
    fn call(&self) -> CallOptions {
        CallOptions { timeout_ms: self.timeout_ms }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RemoveOptions {
    pub timeout_ms: Option<u32>,
    pub mutation_id: Option<String>,
    pub expected_revision: Option<String>,
}

impl Default for RemoveOptions {
    fn default() -> Self {
        Self { timeout_ms: None, mutation_id: None, expected_revision: None }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub enum ReadResult<T> {
    Found { value: T, revision: String, state_token: String },
    Missing { state_token: String },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WriteResult {
    pub revision: String,
    pub changed: bool,
    pub replayed: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RemoveResult {
    pub revision: String,
    pub changed: bool,
    pub replayed: bool,
    pub removed: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ObjectRef {
    pub kind: &'static str,
    pub ns: String,
    pub key: String,
}

#[derive(Debug, Clone, PartialEq)]
pub struct Page<T> {
    pub items: Vec<T>,
    pub next_cursor: Option<String>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct QueueMessage {
    pub message_id: String,
    pub payload: Value,
    pub receipt: String,
    pub visible_until: u64,
    pub expires_at: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GameDataLimits {
    pub ns_max_bytes: u32,
    pub key_max_bytes: u32,
    pub member_max_bytes: u32,
    pub object_json_max_bytes: u32,
    pub object_max_depth: u32,
    pub batch_read_max: u32,
    pub batch_response_max_bytes: u32,
    pub page_default: u32,
    pub page_max: u32,
    pub queue_message_json_max_bytes: u32,
    pub receive_max: u32,
    pub message_ttl_default_ms: u64,
    pub message_ttl_max_ms: u64,
    pub visibility_default_ms: u64,
    pub visibility_max_ms: u64,
    pub wait_timeout_max_ms: u32,
    pub cursor_ttl_ms: u64,
    pub idempotency_window_ms: u64,
    pub transport_max_bytes: u32,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Capabilities {
    pub api_major: u16,
    pub capability_ids: Vec<String>,
    pub limits: GameDataLimits,
}

/// Which end a bounded index keeps when it is full.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IndexKeep {
    /// Keep the highest scores (high-score boards, most recent timestamps).
    Highest,
    /// Keep the lowest scores (speed runs, fewest moves).
    Lowest,
}

/// Calendar period of a bounded index in the fixed UTC+8 zone. A new period starts from an empty index.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IndexPeriod {
    Forever,
    /// Resets every day at 00:00 UTC+8.
    Day,
    /// Resets every Monday at 00:00 UTC+8.
    Week,
    /// Resets on the 1st of every month at 00:00 UTC+8.
    Month,
}

/// Declaration of a bounded index. `keep` and `period` are fixed for a namespace until it is cleared;
/// `max_entries` may change between versions.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct IndexPolicy {
    pub keep: IndexKeep,
    pub max_entries: u32,
    pub period: IndexPeriod,
}

/// Result of a bounded index write. `retained == false` is not an error: the score was not good enough to enter.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct BoundedWrite {
    /// The stored score of this member changed.
    pub changed: bool,
    pub replayed: bool,
    /// The member is in the index after this write.
    pub retained: bool,
    /// Stored score of the member; 0 when not retained.
    pub score: i64,
    /// 1-based rank counted from the kept end; 0 when not retained.
    pub rank: u64,
    pub count: u64,
    pub max_entries: u32,
    /// Members removed from the other end by this write (full count).
    pub trimmed: u32,
    /// This write started a new period and the index was emptied first.
    pub period_reset: bool,
    /// Member ids this write pushed out of the other end, worst first, at most 100 (`trimmed` is the full
    /// count). Members dropped by a period reset are not listed. Use it to clean up objects linked to them.
    pub evicted: Vec<String>,
    /// Score of the worst member still kept after this write; for a timestamp list, the oldest entry still
    /// listed. `None` when the index is empty.
    pub cutoff: Option<i64>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct IndexCleared {
    pub removed: u64,
    pub replayed: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct BoundedIndexLimits {
    /// Largest `max_entries` the platform accepts.
    pub max_entries_limit: u32,
}

#[derive(Debug, Clone, PartialEq)]
pub enum ObjectRead {
    Found { value: Value, revision: String, state_token: String },
    Missing { state_token: String },
}

#[derive(Debug, Clone, PartialEq)]
pub(crate) enum Success {
    ObjectRead(ObjectRead),
    ObjectBatch(Vec<BatchItem>),
    Write(WriteResult),
    Remove(RemoveResult),
    ListKeys { keys: Vec<String>, next_cursor: Option<String> },
    SortedWrite { changed: bool, replayed: bool },
    SortedScore(Option<i64>),
    SortedRemove { removed: bool, replayed: bool },
    SortedPage(Page<(String, i64)>),
    SortedRank(Option<u64>),
    SortedCount(u64),
    QueueEnqueue { message_id: String, expires_at: u64, replayed: bool },
    QueueReceive { messages: Vec<QueueMessage>, replayed: bool },
    QueueAck { replayed: bool },
    CounterRead(ReadResult<i64>),
    CounterWrite { result: WriteResult, value: i64 },
    Capabilities(Capabilities),
    BoundedWrite(BoundedWrite),
    IndexCleared(IndexCleared),
    IndexLimits(BoundedIndexLimits),
}

#[derive(Debug, Clone, PartialEq)]
pub enum BatchItem {
    Ok { key: String, result: ObjectRead },
    Error { key: String, code: String, reason: Option<String>, request_id: String },
}

mod sealed {
    pub trait Sealed {}
}

pub trait GameDataValue: sealed::Sealed {}

pub(crate) trait Decode: GameDataValue + Sized {
    fn from_success(value: &Success) -> Option<Self>;
    fn accepts(kind: ResultKind) -> bool;
    /// Poll function of a result that belongs to the bounded index interface.
    ///
    /// The driver reaches the bounded index import only through this pointer, so a Room that never
    /// names a bounded index result does not link the import and keeps running on a Host without it.
    fn index_poll() -> Option<fn(u64) -> HostIndexPoll> {
        None
    }
}

macro_rules! seal {
    ($ty:ty, $kind:expr, $arm:pat => $body:expr) => {
        impl sealed::Sealed for $ty {}
        impl GameDataValue for $ty {}
        impl Decode for $ty {
            fn accepts(kind: ResultKind) -> bool {
                kind == $kind
            }
            fn from_success(value: &Success) -> Option<Self> {
                match value {
                    $arm => Some($body),
                    _ => None,
                }
            }
        }
    };
}

seal!(ObjectRead, ResultKind::ObjectRead, Success::ObjectRead(value) => value.clone());
seal!(Vec<BatchItem>, ResultKind::ObjectBatch, Success::ObjectBatch(value) => value.clone());
seal!(WriteResult, ResultKind::ObjectWrite, Success::Write(value) => value.clone());
impl sealed::Sealed for RemoveResult {}
impl GameDataValue for RemoveResult {}
impl Decode for RemoveResult {
    fn accepts(kind: ResultKind) -> bool {
        matches!(kind, ResultKind::ObjectRemove | ResultKind::CounterRemove)
    }
    fn from_success(value: &Success) -> Option<Self> {
        match value {
            Success::Remove(value) => Some(value.clone()),
            _ => None,
        }
    }
}
seal!(
    (Vec<String>, Option<String>),
    ResultKind::ObjectListKeys,
    Success::ListKeys { keys, next_cursor } => (keys.clone(), next_cursor.clone())
);
seal!(
    (bool, bool),
    ResultKind::SortedWrite,
    Success::SortedWrite { changed, replayed } => (*changed, *replayed)
);
seal!(Option<i64>, ResultKind::SortedScore, Success::SortedScore(value) => *value);
seal!(
    (bool, bool, ()),
    ResultKind::SortedRemove,
    Success::SortedRemove { removed, replayed } => (*removed, *replayed, ())
);
seal!(Page<(String, i64)>, ResultKind::SortedPage, Success::SortedPage(value) => value.clone());
seal!(Option<u64>, ResultKind::SortedRank, Success::SortedRank(value) => *value);
seal!(u64, ResultKind::SortedCount, Success::SortedCount(value) => *value);
seal!(
    (String, u64, bool),
    ResultKind::QueueEnqueue,
    Success::QueueEnqueue { message_id, expires_at, replayed } => (message_id.clone(), *expires_at, *replayed)
);
seal!(
    (Vec<QueueMessage>, bool),
    ResultKind::QueueReceive,
    Success::QueueReceive { messages, replayed } => (messages.clone(), *replayed)
);
seal!((bool,), ResultKind::QueueAck, Success::QueueAck { replayed } => (*replayed,));
seal!(ReadResult<i64>, ResultKind::CounterRead, Success::CounterRead(value) => value.clone());
seal!(
    (WriteResult, i64),
    ResultKind::CounterWrite,
    Success::CounterWrite { result, value } => (result.clone(), *value)
);
seal!(Capabilities, ResultKind::Capabilities, Success::Capabilities(value) => value.clone());

// Bounded index results reuse the closest existing `ResultKind` so the public enum keeps its variants:
// a put is a sorted write, a clear is a sorted removal and limits are capabilities.
macro_rules! seal_index {
    ($ty:ty, $kind:expr, $arm:pat => $body:expr) => {
        impl sealed::Sealed for $ty {}
        impl GameDataValue for $ty {}
        impl Decode for $ty {
            fn accepts(kind: ResultKind) -> bool {
                kind == $kind
            }
            fn index_poll() -> Option<fn(u64) -> HostIndexPoll> {
                Some(index_poll_host)
            }
            fn from_success(value: &Success) -> Option<Self> {
                match value {
                    $arm => Some($body),
                    _ => None,
                }
            }
        }
    };
}

seal_index!(BoundedWrite, ResultKind::SortedWrite, Success::BoundedWrite(value) => value.clone());
seal_index!(IndexCleared, ResultKind::SortedRemove, Success::IndexCleared(value) => value.clone());
seal_index!(BoundedIndexLimits, ResultKind::Capabilities, Success::IndexLimits(value) => value.clone());

#[derive(Debug)]
pub enum Poll<T> {
    Pending,
    Done(std::result::Result<T, GameDataError<T>>),
    Expired,
}

enum Outcome {
    Pending,
    Done(std::result::Result<Success, RawError>),
    Expired,
}

struct RawError {
    code: String,
    request_id: String,
    reason: Option<String>,
    mutation_id: Option<String>,
    retry_after_ms: Option<u32>,
    recovery_id: Option<u64>,
    result_kind: ResultKind,
    recovery_error: Option<RecoveryError>,
}

enum UpdateAbort {
    Invalid,
}

struct Slot {
    driver_epoch: u64,
    kind: ResultKind,
    outcome: Outcome,
    proposed_generation: Option<u64>,
    recovery_of: Option<u64>,
    update: Option<Box<dyn FnMut(&ObjectRead) -> std::result::Result<Vec<u8>, UpdateAbort>>>,
    async_interest: bool,
    waker: Option<std::task::Waker>,
    /// Set for a handle started or resumed for a bounded index operation.
    index_poll: Option<fn(u64) -> HostIndexPoll>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum HostFound {
    Present { value_json: Vec<u8>, revision: String, state_token: String },
    Absent { state_token: String },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum HostOperation {
    ObjectsGet { ns: String, key: String, fresh: bool },
    ObjectsGetMany { ns: String, keys: Vec<String>, fresh: bool },
    ObjectsCreate { ns: String, key: String, value_json: Vec<u8>, mutation_id: Option<String> },
    ObjectsSet { ns: String, key: String, value_json: Vec<u8>, mutation_id: Option<String> },
    ObjectsCompareExchange { ns: String, key: String, state_token: String, value_json: Vec<u8>, mutation_id: Option<String> },
    ObjectsUpdate { ns: String, key: String, max_attempts: u8 },
    ObjectsRemove { ns: String, key: String, mutation_id: Option<String>, expected_revision: Option<String> },
    ObjectsListKeys { ns: String, prefix: Option<String>, limit: Option<u32>, cursor: Option<String> },
    SortedSetScore { ns: String, member_id: String, score: String, mutation_id: Option<String> },
    SortedGetScore { ns: String, member_id: String },
    SortedRemove { ns: String, member_id: String, mutation_id: Option<String> },
    SortedRange { ns: String, order_descending: Option<bool>, min_score: Option<String>, max_score: Option<String>, limit: Option<u32>, cursor: Option<String> },
    SortedRank { ns: String, member_id: String, order_descending: Option<bool> },
    SortedCount { ns: String },
    QueueEnqueue { ns: String, payload_json: Vec<u8>, mutation_id: Option<String>, message_ttl_ms: Option<u64> },
    QueueReceive { ns: String, mutation_id: Option<String>, limit: Option<u32>, visibility_timeout_ms: Option<u64>, wait_timeout_ms: Option<u32> },
    QueueAck { ns: String, receipt: String, mutation_id: Option<String> },
    CountersGet { ns: String, key: String },
    CountersAdd { ns: String, key: String, delta: String, mutation_id: Option<String>, min: Option<String>, max: Option<String> },
    CountersCompareExchange { ns: String, key: String, state_token: String, value: String, mutation_id: Option<String> },
    CountersRemove { ns: String, key: String, mutation_id: Option<String>, expected_revision: Option<String> },
    Capabilities,
}

#[derive(Debug, Clone, PartialEq)]
pub enum HostValue {
    ObjectRead(HostFound),
    ObjectBatch(Vec<HostBatchItem>),
    ObjectWrite(WriteResult),
    ObjectRemove(RemoveResult),
    ObjectListKeys { keys: Vec<String>, next_cursor: Option<String> },
    SortedWrite { changed: bool, replayed: bool },
    SortedScore(Option<String>),
    SortedRemove { removed: bool, replayed: bool },
    SortedPage { items: Vec<(String, String)>, next_cursor: Option<String> },
    SortedRank(Option<u64>),
    SortedCount(u64),
    QueueEnqueue { message_id: String, expires_at: u64, replayed: bool },
    QueueReceive { messages: Vec<HostQueueMessage>, replayed: bool },
    QueueAck { replayed: bool },
    CounterRead(HostCounter),
    CounterWrite { result: WriteResult, value: String },
    CounterRemove(RemoveResult),
    Capabilities(Capabilities),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum HostBatchItem {
    Ok { key: String, found: HostFound },
    Error { key: String, code: String, reason: Option<String>, request_id: String },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HostQueueMessage {
    pub message_id: String,
    pub payload_json: Vec<u8>,
    pub receipt: String,
    pub visible_until: u64,
    pub expires_at: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum HostCounter {
    Present { value: String, revision: String, state_token: String },
    Absent { state_token: String },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HostFailure {
    pub code: String,
    pub request_id: String,
    pub reason: Option<String>,
    pub mutation_id: Option<String>,
    pub retry_after_ms: Option<u32>,
    pub recovery_id: Option<u64>,
    pub result_kind: ResultKind,
    pub recovery_error: Option<RecoveryError>,
}

#[derive(Debug, Clone, PartialEq)]
pub enum HostPoll {
    Pending,
    NeedsTransform { read_generation: u64, read: HostFound },
    Completed(HostValue),
    Failed(HostFailure),
    Expired,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum HostProposal {
    Object(Vec<u8>),
    CallbackAbort,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HostStartError {
    NotReady,
    TooManyHandles,
    InvalidDeadline,
    InvalidArgument,
    CapacityExceeded,
    UnsupportedCapability,
    Busy,
    CallbackReentrancy,
    RecoveryExpired,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HostProposeError {
    StaleGeneration,
    DuplicateGeneration,
    InvalidProposal,
    NotUpdate,
    HandleExpired,
    DeadlineExceeded,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HostIndexWriteMode {
    Replace,
    Best,
}

#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum HostIndexOperation {
    Put { ns: String, member_id: String, score: String, mutation_id: Option<String>, policy: IndexPolicy, mode: HostIndexWriteMode },
    Clear { ns: String, mutation_id: Option<String> },
    Limits,
}

#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum HostIndexValue {
    /// `evicted` lists at most 100 member ids worst first; `cutoff` is a canonical decimal score.
    Put {
        changed: bool,
        replayed: bool,
        retained: bool,
        score: String,
        rank: u64,
        count: u64,
        max_entries: u32,
        trimmed: u32,
        period_reset: bool,
        evicted: Vec<String>,
        cutoff: Option<String>,
    },
    Clear { removed: u64, replayed: bool },
    Limits { max_entries_limit: u32 },
}

/// Poll result of a bounded index handle. `HostFailure::result_kind` is ignored for these handles.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum HostIndexPoll {
    Pending,
    Completed(HostIndexValue),
    Failed(HostFailure),
    Expired,
}

pub trait GameDataHost: Send + Sync {
    fn start(&self, request: &HostOperation, timeout_ms: u32) -> std::result::Result<u64, HostStartError>;
    fn poll(&self, id: u64) -> HostPoll;
    fn release(&self, id: u64);
    fn resume(&self, recovery_id: u64, timeout_ms: u32) -> std::result::Result<u64, HostStartError>;
    fn release_recovery(&self, recovery_id: u64);
    fn propose(&self, id: u64, read_generation: u64, proposal: HostProposal) -> std::result::Result<(), HostProposeError>;
    /// Start a bounded index operation. Handles share the table of `start`; `release`, `resume` and
    /// `release_recovery` apply to them. A Host without the capability keeps this default.
    fn index_start(&self, _request: &HostIndexOperation, _timeout_ms: u32) -> std::result::Result<u64, HostStartError> {
        Err(HostStartError::UnsupportedCapability)
    }
    /// Poll a handle returned by `index_start`, or by `resume` of a bounded index recovery.
    fn index_poll(&self, _id: u64) -> HostIndexPoll {
        HostIndexPoll::Expired
    }
}

/// One poll, already routed to the interface that owns the handle.
enum Polled {
    Pending,
    NeedsTransform { read_generation: u64, read: HostFound },
    Completed(Completed),
    Failed(HostFailure),
    Expired,
}

enum Completed {
    Data(HostValue),
    Index(HostIndexValue),
}

/// Poll a handle through the interface that started it. May unwind when the Host does.
fn poll_host(id: u64) -> Polled {
    let index_poll = with_driver(|driver| driver.slots.get(&id).and_then(|slot| slot.index_poll));
    if let Some(index_poll) = index_poll {
        return match index_poll(id) {
            HostIndexPoll::Pending => Polled::Pending,
            HostIndexPoll::Completed(value) => Polled::Completed(Completed::Index(value)),
            HostIndexPoll::Failed(error) => Polled::Failed(error),
            HostIndexPoll::Expired => Polled::Expired,
        };
    }
    match with_room_host(|host| host.game_data_host().poll(id)) {
        HostPoll::Pending => Polled::Pending,
        HostPoll::NeedsTransform { read_generation, read } => Polled::NeedsTransform { read_generation, read },
        HostPoll::Completed(value) => Polled::Completed(Completed::Data(value)),
        HostPoll::Failed(error) => Polled::Failed(error),
        HostPoll::Expired => Polled::Expired,
    }
}

/// An installed Host (the local Mock) answers through its trait; online the WIT import is called directly.
/// `WitGameData` deliberately does not implement the two index methods: its vtable is always linked, and
/// would pull the bounded index import into every Room.
fn index_start_host(request: &HostIndexOperation, timeout_ms: u32) -> std::result::Result<u64, HostStartError> {
    crate::with_installed_room_host(|host| host.game_data_host().index_start(request, timeout_ms))
        .unwrap_or_else(|| wit_host::index_start(request, timeout_ms))
}

fn index_poll_host(id: u64) -> HostIndexPoll {
    crate::with_installed_room_host(|host| host.game_data_host().index_poll(id)).unwrap_or_else(|| wit_host::index_poll(id))
}

pub(crate) struct UnsupportedGameData;

pub(crate) static UNSUPPORTED_GAME_DATA: UnsupportedGameData = UnsupportedGameData;

impl GameDataHost for UnsupportedGameData {
    fn start(&self, _: &HostOperation, _: u32) -> std::result::Result<u64, HostStartError> {
        Err(HostStartError::UnsupportedCapability)
    }
    fn poll(&self, _: u64) -> HostPoll {
        HostPoll::Failed(HostFailure {
            code: "unsupported-capability".into(),
            request_id: String::new(),
            reason: None,
            mutation_id: None,
            retry_after_ms: None,
            recovery_id: None,
            result_kind: ResultKind::Capabilities,
            recovery_error: None,
        })
    }
    fn release(&self, _: u64) {}
    fn resume(&self, _: u64, _: u32) -> std::result::Result<u64, HostStartError> {
        Err(HostStartError::UnsupportedCapability)
    }
    fn release_recovery(&self, _: u64) {}
    fn propose(&self, _: u64, _: u64, _: HostProposal) -> std::result::Result<(), HostProposeError> {
        Err(HostProposeError::NotUpdate)
    }
}

const MAX_DEFERRED_TRANSFORMS: usize = 64;

struct Driver {
    slots: BTreeMap<u64, Slot>,
    queue: VecDeque<u64>,
    transform_queue: VecDeque<u64>,
    recoveries: BTreeSet<u64>,
    transforming: bool,
    async_ids: Vec<u64>,
    retained_cursor: usize,
}

impl Driver {
    fn new() -> Self {
        Self {
            slots: BTreeMap::new(),
            queue: VecDeque::new(),
            transform_queue: VecDeque::new(),
            recoveries: BTreeSet::new(),
            transforming: false,
            async_ids: Vec::new(),
            retained_cursor: 0,
        }
    }
}

pub fn has_async_interest() -> bool {
    with_driver(|driver| !driver.async_ids.is_empty())
}

pub fn has_slot(id: u64) -> bool {
    with_driver(|driver| driver.slots.contains_key(&id))
}

pub fn async_interest_ids() -> Vec<u64> {
    with_driver(|driver| driver.async_ids.clone())
}

pub fn detach_async_waiters() {
    with_driver(|driver| {
        for id in &driver.async_ids {
            if let Some(slot) = driver.slots.get_mut(id) {
                slot.waker = None;
            }
        }
        driver.async_ids.clear();
    });
}

pub(crate) fn take_async_driver_transforms() -> Vec<u64> {
    with_driver(|driver| driver.transform_queue.drain(..).collect())
}

pub(crate) fn async_driver_ids() -> Vec<u64> {
    { let epoch = crate::async_runtime::current_task_epoch();
    with_driver(|driver| { let mut ids = driver.slots.iter().filter(|(_, s)| s.driver_epoch == epoch).map(|(id, _)| *id).collect::<Vec<_>>(); ids.sort_unstable(); ids }) }
}

/// Reuses the original slot. Retained results are only removed on Host expiry.
pub(crate) fn drive_async_operation(id: u64, callbacks: usize) -> usize {
    let epoch = crate::async_runtime::current_task_epoch();
    let done = with_driver(|driver| driver.slots.get(&id).filter(|s| s.driver_epoch == epoch).map(|s| matches!(s.outcome, Outcome::Done(_))));
    match done {
        None => callbacks,
        Some(false) => {
            // Keep external Wakers from observing the intermediate legacy Expired
            // outcome before the independent path normalizes write uncertainty.
            let (waker, owned_recovery) = with_driver(|driver| {
                let slot = driver.slots.get_mut(&id).expect("live slot");
                let waker = slot.waker.take();
                let recovery = slot.recovery_of.filter(|recovery| driver.recoveries.contains(recovery));
                (waker, recovery)
            });
            let remaining = step(id, callbacks);
            with_driver(|driver| {
                if let Some(slot) = driver.slots.get_mut(&id) {
                    if matches!(slot.outcome, Outcome::Expired) && slot.kind.is_write() {
                        slot.outcome = Outcome::Done(Err(RawError {
                            code: "outcome-unknown".into(), request_id: String::new(),
                            reason: None, mutation_id: None, retry_after_ms: None,
                            recovery_id: owned_recovery, result_kind: slot.kind,
                            recovery_error: Some(RecoveryError { code: "operation_expired".into(), reason: None }),
                        }));
                        if let Some(recovery) = owned_recovery { driver.recoveries.insert(recovery); }
                    }
                    slot.waker = waker;
                }
                // Pending/proposed work waits for a fresh completion notification.
                driver.transform_queue.retain(|queued| *queued != id);
            });
            maybe_wake_async(id);
            remaining
        },
        Some(true) => {
            if matches!(catch_unwind(AssertUnwindSafe(|| poll_host(id))), Ok(Polled::Expired)) {
                with_driver(|driver| { driver.slots.remove(&id); });
            }
            callbacks
        }
    }
}

pub fn drive_notified(id: u64, callbacks: usize) -> usize {
    mark_async_interest(id);
    step(id, callbacks)
}

pub fn mark_async_interest(id: u64) {
    with_driver(|driver| {
        if let Some(slot) = driver.slots.get_mut(&id) {
            slot.async_interest = true;
            if !driver.async_ids.contains(&id) {
                driver.async_ids.push(id);
            }
        }
    });
}

pub(crate) fn wake_async_waiter(id: u64) {
    let waker = with_driver(|driver| {
        driver
            .slots
            .get_mut(&id)
            .and_then(|slot| slot.waker.take())
    });
    if let Some(waker) = waker {
        waker.wake();
    }
}

fn maybe_wake_async(id: u64) {
    let wake = with_driver(|driver| {
        driver
            .slots
            .get(&id)
            .is_some_and(|slot| matches!(slot.outcome, Outcome::Done(_) | Outcome::Expired))
    });
    if wake {
        wake_async_waiter(id);
    }
}

/// Gate for `*_async` starts: reject before Host `game-data-start` when async-runtime is unavailable.
pub fn block_async_start<T: Decode>(kind: ResultKind) -> Option<Operation<T>> {
    if crate::async_runtime::admit_async_runtime() {
        None
    } else {
        Some(immediate(kind, "unsupported-capability", None))
    }
}

pub fn fail_open_async_interest_host_poll() {
    let ids = async_interest_ids();
    for id in ids {
        fail_slot_host_threw(id);
    }
}

fn fail_slot_host_threw(id: u64) {
    let kind = with_driver(|driver| driver.slots.get(&id).map(|slot| slot.kind));
    let Some(kind) = kind else { return };
    let code = if kind.is_write() { "outcome-unknown" } else { "unavailable" };
    with_driver(|driver| {
        if let Some(slot) = driver.slots.get_mut(&id) {
            if matches!(slot.outcome, Outcome::Pending) {
                slot.outcome = Outcome::Done(Err(RawError {
                    code: code.into(),
                    request_id: String::new(),
                    reason: Some("host_threw".into()),
                    mutation_id: None,
                    retry_after_ms: None,
                    recovery_id: None,
                    result_kind: slot.kind,
                    recovery_error: None,
                }));
            }
        }
    });
    settle_recovery(id);
    maybe_wake_async(id);
}

thread_local! {
    static DRIVER: RefCell<Driver> = RefCell::new(Driver::new());
}

fn with_driver<T>(operation: impl FnOnce(&mut Driver) -> T) -> T {
    DRIVER.with(|driver| operation(&mut driver.borrow_mut()))
}

/// Advance Game Data with shared legacy/async/rescan poll and callback budgets.
pub fn drive_game_data() {
    crate::async_runtime::drive_game_data_tick();
}

pub fn legacy_queue_nonempty() -> bool {
    with_driver(|driver| !driver.queue.is_empty())
}

pub fn drive_one_legacy(callbacks: usize) -> (usize, bool) {
    let id = with_driver(|driver| driver.transform_queue.pop_front().or_else(|| driver.queue.pop_front()));
    let Some(id) = id else { return (callbacks, false) };
    (step(id, callbacks), true)
}

pub fn begin_retained_drive_snapshot() {}

/// One retained Host poll; counts toward the shared per-tick typed poll budget.
pub fn drive_one_retained(callbacks: usize) -> (usize, bool) {
    let id = with_driver(|driver| {
        let mut done_ids: Vec<u64> = driver
            .slots
            .iter()
            .filter(|(_, slot)| matches!(slot.outcome, Outcome::Done(_)))
            .map(|(id, _)| *id)
            .collect();
        if done_ids.is_empty() {
            driver.retained_cursor = 0;
            return None;
        }
        done_ids.sort_unstable();
        let index = driver.retained_cursor % done_ids.len();
        driver.retained_cursor = driver.retained_cursor.saturating_add(1);
        Some(done_ids[index])
    });
    let Some(id) = id else { return (callbacks, false) };
    let polled = catch_unwind(AssertUnwindSafe(|| poll_host(id)));
    match polled {
        Ok(Polled::Expired) => with_driver(|driver| {
            if matches!(driver.slots.get(&id).map(|slot| &slot.outcome), Some(Outcome::Done(_))) {
                driver.slots.remove(&id);
            }
        }),
        Ok(_) | Err(_) => {}
    }
    (callbacks, true)
}

/// Drop local handles at a Room generation boundary. New calls on this thread remain valid.
pub fn discard_game_data_generation() {
    crate::player_data::discard_player_data_generation();
    let (operations, recoveries, dropped_slots) = with_driver(|driver| {
        driver.transforming = false;
        driver.queue.clear();
        driver.transform_queue.clear();
        driver.async_ids.clear();
        let drained: Vec<(u64, Slot)> = std::mem::take(&mut driver.slots).into_iter().collect();
        let operations = drained.iter().map(|(id, _)| *id).collect::<Vec<_>>();
        let dropped_slots: Vec<Slot> = drained.into_iter().map(|(_, slot)| slot).collect();
        (operations, std::mem::take(&mut driver.recoveries).into_iter().collect::<Vec<_>>(), dropped_slots)
    });
    drop(dropped_slots);
    with_room_host(|host| {
        let game = host.game_data_host();
        for id in operations {
            game.release(id);
        }
        for id in recoveries {
            game.release_recovery(id);
        }
    });
    crate::async_runtime::discard_async_runtime_generation();
}

#[derive(Clone, Copy)]
pub struct GameData;

impl GameData {
    pub fn objects(&self, ns: &str) -> Objects {
        Objects { ns: ns.to_string() }
    }
    /// Legacy unbounded handle, kept for existing code. It refuses new members once the index is full;
    /// new code should use [`GameData::bounded_index`].
    pub fn sorted_index(&self, ns: &str) -> SortedIndex {
        SortedIndex { ns: ns.to_string() }
    }
    /// Sorted index that keeps at most `policy.max_entries` members and trims the other end.
    /// `rank` and `range` default to counting from the kept end.
    pub fn bounded_index(&self, ns: &str, policy: IndexPolicy) -> BoundedIndex {
        BoundedIndex { ns: ns.to_string(), policy }
    }
    /// Platform limit for `IndexPolicy::max_entries`. Fails with `unsupported_capability` when the
    /// platform has no bounded index support.
    pub fn bounded_index_limits(&self, options: CallOptions) -> Operation<BoundedIndexLimits> {
        start_index(ResultKind::Capabilities, HostIndexOperation::Limits, options)
    }
    pub fn bounded_index_limits_async(&self, options: CallOptions) -> GameDataFuture<BoundedIndexLimits> {
        start_index_async(ResultKind::Capabilities, HostIndexOperation::Limits, options)
    }
    pub fn queue(&self, ns: &str) -> GameQueue {
        GameQueue { ns: ns.to_string() }
    }
    pub fn counters(&self, ns: &str) -> Counters {
        Counters { ns: ns.to_string() }
    }
    pub fn capabilities(&self, options: CallOptions) -> Operation<Capabilities> {
        start(ResultKind::Capabilities, HostOperation::Capabilities, options, None, 0)
    }
    pub fn capabilities_async(&self, options: CallOptions) -> GameDataFuture<Capabilities> {
        start_async(ResultKind::Capabilities, HostOperation::Capabilities, options, None, 0)
    }
    #[allow(private_bounds)]
    pub fn resume<T: Decode>(&self, handle: &RecoveryHandle<T>, options: CallOptions) -> Operation<T> {
        if !message_queue_enabled() && handle.kind.is_message_queue() {
            return disabled_message_queue_operation(handle.kind, None);
        }
        let open = with_driver(|driver| driver.recoveries.contains(&handle.id));
        if !open {
            return unknown_resume(handle.kind, "recovery-expired", None, None);
        }
        if with_driver(|driver| driver.transforming) {
            return unknown_resume(handle.kind, "busy", Some("callback_reentrancy"), Some(handle));
        }
        let Some(timeout) = resolve_timeout(options.timeout_ms, 0) else {
            return unknown_resume(handle.kind, "invalid-argument", Some("invalid_deadline"), Some(handle));
        };
        let started = catch_unwind(AssertUnwindSafe(|| with_room_host(|host| host.game_data_host().resume(handle.id, timeout))));
        match started {
            Err(_) => unknown_resume(handle.kind, "unavailable", Some("host_threw"), Some(handle)),
            Ok(Ok(id)) => {
                let operation = track(id, handle.kind, None);
                with_driver(|driver| {
                    if let Some(slot) = driver.slots.get_mut(&id) {
                        slot.recovery_of = Some(handle.id);
                    }
                });
                operation
            }
            Ok(Err(HostStartError::RecoveryExpired)) => {
                with_driver(|driver| {
                    driver.recoveries.remove(&handle.id);
                });
                unknown_resume(handle.kind, "recovery-expired", None, None)
            }
            Ok(Err(error)) => unknown_resume(handle.kind, start_code(error), start_reason(error), Some(handle)),
        }
    }
    #[allow(private_bounds)]
    pub fn resume_async<T: Decode>(
        &self,
        handle: &RecoveryHandle<T>,
        options: CallOptions,
    ) -> GameDataFuture<T> {
        if !message_queue_enabled() && handle.kind.is_message_queue() {
            return disabled_message_queue_future(handle.kind, None);
        }
        if !crate::async_runtime::admit_async_runtime() {
            return unknown_resume_async(handle.kind, "unsupported-capability", None, Some(handle));
        }
        let open = with_driver(|driver| driver.recoveries.contains(&handle.id));
        if !open {
            return unknown_resume_async(handle.kind, "recovery-expired", None, None);
        }
        if with_driver(|driver| driver.transforming) {
            return unknown_resume_async(handle.kind, "busy", Some("callback_reentrancy"), Some(handle));
        }
        let Some(timeout) = resolve_timeout(options.timeout_ms, 0) else {
            return unknown_resume_async(handle.kind, "invalid-argument", Some("invalid_deadline"), Some(handle));
        };
        let started = catch_unwind(AssertUnwindSafe(|| with_room_host(|host| host.game_data_host().resume(handle.id, timeout))));
        match started {
            Err(_) => unknown_resume_async(handle.kind, "unavailable", Some("host_threw"), Some(handle)),
            Ok(Ok(id)) => {
                let future = track_async(id, handle.kind, None);
                with_driver(|driver| {
                    if let Some(slot) = driver.slots.get_mut(&id) {
                        slot.recovery_of = Some(handle.id);
                    }
                });
                future
            }
            Ok(Err(HostStartError::RecoveryExpired)) => {
                with_driver(|driver| {
                    driver.recoveries.remove(&handle.id);
                });
                unknown_resume_async(handle.kind, "recovery-expired", None, None)
            }
            Ok(Err(error)) => unknown_resume_async(handle.kind, start_code(error), start_reason(error), Some(handle)),
        }
    }
    pub fn release_recovery<T>(&self, handle: &RecoveryHandle<T>) {
        with_driver(|driver| {
            driver.recoveries.remove(&handle.id);
        });
        with_room_host(|host| host.game_data_host().release_recovery(handle.id));
    }
}

pub struct Objects { ns: String }
pub struct SortedIndex { ns: String }
pub struct BoundedIndex { ns: String, policy: IndexPolicy }
pub struct GameQueue { ns: String }
pub struct Counters { ns: String }

pub struct Operation<T: GameDataValue> {
    id: Option<u64>,
    immediate: Option<GameDataError<T>>,
}

#[allow(private_bounds)]
impl<T: Decode> Operation<T> {
    pub fn poll(&self) -> Poll<T> {
        if let Some(immediate) = &self.immediate {
            return Poll::Done(Err(clone_error(immediate)));
        }
        let Some(id) = self.id else { return Poll::Expired };
        with_driver(|driver| {
            let Some(slot) = driver.slots.get(&id) else { return Poll::Expired };
            match &slot.outcome {
                Outcome::Pending => Poll::Pending,
                Outcome::Expired => Poll::Expired,
                Outcome::Done(Ok(success)) => match T::from_success(success) {
                    Some(value) => Poll::Done(Ok(value)),
                    None => Poll::Done(Err(raw_error(slot.kind, "outcome_unknown", Some("invalid_response"), None))),
                },
                Outcome::Done(Err(error)) => Poll::Done(Err(map_error(slot.kind, error))),
            }
        })
    }

    pub fn release(&self) {
        let Some(id) = self.id else { return };
        release_id(id);
    }
}

pub struct GameDataFuture<T: GameDataValue> {
    id: Option<u64>,
    immediate: Option<GameDataError<T>>,
    kind: ResultKind,
    /// Room Game Data driver is thread-local; futures must stay on the spawning thread.
    _thread_local: PhantomData<Rc<()>>,
}

#[allow(private_bounds)]
impl<T: Decode> Future for GameDataFuture<T> {
    type Output = Result<T, GameDataError<T>>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> TaskPoll<Self::Output> {
        let this = self.get_mut();
        if let Some(immediate) = this.immediate.take() {
            return TaskPoll::Ready(Err(immediate));
        }
        let Some(id) = this.id.take() else {
            return TaskPoll::Ready(Err(raw_error(this.kind, "operation-expired", None, None)));
        };
        enum Action<T: Decode> {
            Pending,
            Ready(Result<T, GameDataError<T>>),
        }
        let action = with_driver(|driver| {
            let Some(slot) = driver.slots.get_mut(&id) else {
                return Action::Ready(Err(raw_error(this.kind, "operation-expired", None, None)));
            };
            match &slot.outcome {
                Outcome::Pending => {
                    slot.waker = Some(cx.waker().clone());
                    Action::Pending
                }
                Outcome::Expired => Action::Ready(Err(raw_error(this.kind, "operation-expired", None, None))),
                Outcome::Done(Ok(success)) => match T::from_success(success) {
                    Some(value) => Action::Ready(Ok(value)),
                    None => Action::Ready(Err(raw_error(
                        slot.kind,
                        "outcome_unknown",
                        Some("invalid_response"),
                        None,
                    ))),
                },
                Outcome::Done(Err(error)) => Action::Ready(Err(map_error(slot.kind, error))),
            }
        });
        match action {
            Action::Pending => {
                this.id = Some(id);
                TaskPoll::Pending
            }
            Action::Ready(result) => {
                release_id(id);
                TaskPoll::Ready(result)
            }
        }
    }
}

impl<T: GameDataValue> Drop for GameDataFuture<T> {
    fn drop(&mut self) {
        if let Some(id) = self.id.take() {
            release_id(id);
        }
    }
}

impl<T: GameDataValue> GameDataFuture<T> {
    pub fn release(&self) {
        let Some(id) = self.id else { return };
        release_id(id);
    }
}

fn release_id(id: u64) {
    let removed = with_driver(|driver| {
        driver.queue.retain(|queued| *queued != id);
        driver.transform_queue.retain(|queued| *queued != id);
        driver.async_ids.retain(|existing| *existing != id);
        driver.slots.remove(&id)
    });
    let present = removed.is_some();
    drop(removed);
    if present {
        with_room_host(|host| host.game_data_host().release(id));
    }
}

fn clone_error<T: Decode>(error: &GameDataError<T>) -> GameDataError<T> {
    GameDataError {
        code: error.code.clone(),
        request_id: error.request_id.clone(),
        reason: error.reason.clone(),
        mutation_id: error.mutation_id.clone(),
        retry_after_ms: error.retry_after_ms,
        recovery_handle: error.recovery_handle.clone(),
        recovery_error: error.recovery_error.clone(),
        _marker: PhantomData,
    }
}

fn map_error<T: Decode>(kind: ResultKind, error: &RawError) -> GameDataError<T> {
    let recovery_handle = error.recovery_id.filter(|_| T::accepts(error.result_kind) && error.result_kind == kind).map(|id| RecoveryHandle::new(id, kind));
    GameDataError {
        code: public_code(&error.code),
        request_id: error.request_id.clone(),
        reason: error.reason.clone().filter(|reason| valid_reason(reason)),
        mutation_id: error.mutation_id.clone(),
        retry_after_ms: error.retry_after_ms,
        recovery_handle,
        recovery_error: error.recovery_error.clone().map(|mut failure| {
            failure.code = public_code(&failure.code);
            failure.reason = failure.reason.filter(|reason| valid_reason(reason));
            failure
        }),
        _marker: PhantomData,
    }
}

fn raw_error<T>(kind: ResultKind, code: &str, reason: Option<&str>, recovery: Option<u64>) -> GameDataError<T> {
    GameDataError {
        code: public_code(code),
        request_id: String::new(),
        reason: reason.map(str::to_string).filter(|reason| valid_reason(reason)),
        mutation_id: None,
        retry_after_ms: None,
        recovery_handle: recovery.map(|id| RecoveryHandle::new(id, kind)),
        recovery_error: None,
        _marker: PhantomData,
    }
}

fn unknown_resume_async<T: Decode>(
    kind: ResultKind,
    recovery_code: &str,
    reason: Option<&str>,
    handle: Option<&RecoveryHandle<T>>,
) -> GameDataFuture<T> {
    let _ = kind;
    GameDataFuture {
        id: None,
        immediate: Some(GameDataError {
            code: public_code("outcome-unknown"),
            request_id: String::new(),
            reason: None,
            mutation_id: None,
            retry_after_ms: None,
            recovery_handle: handle.cloned(),
            recovery_error: Some(RecoveryError {
                code: public_code(recovery_code),
                reason: reason.map(str::to_string).filter(|value| valid_reason(value)),
            }),
            _marker: PhantomData,
        }),
        kind,
        _thread_local: PhantomData,
    }
}

fn unknown_resume<T: Decode>(kind: ResultKind, recovery_code: &str, reason: Option<&str>, handle: Option<&RecoveryHandle<T>>) -> Operation<T> {
    let _ = kind;
    Operation {
        id: None,
        immediate: Some(GameDataError {
            code: public_code("outcome-unknown"),
            request_id: String::new(),
            reason: None,
            mutation_id: None,
            retry_after_ms: None,
            recovery_handle: handle.cloned(),
            recovery_error: Some(RecoveryError {
                code: public_code(recovery_code),
                reason: reason.map(str::to_string).filter(|value| valid_reason(value)),
            }),
            _marker: PhantomData,
        }),
    }
}

fn settle_recovery(id: u64) {
    with_driver(|driver| {
        let Some(slot) = driver.slots.get(&id) else { return };
        let Some(recovery) = slot.recovery_of else { return };
        if matches!(slot.outcome, Outcome::Pending) { return }
        let keep = matches!(&slot.outcome, Outcome::Done(Err(error)) if error.recovery_id == Some(recovery));
        if !keep {
            driver.recoveries.remove(&recovery);
        }
    });
}

fn immediate<T: Decode>(kind: ResultKind, code: &str, reason: Option<&str>) -> Operation<T> {
    let _ = kind;
    Operation { id: None, immediate: Some(raw_error(kind, code, reason, None)) }
}

fn immediate_future<T: Decode>(kind: ResultKind, code: &str, reason: Option<&str>) -> GameDataFuture<T> {
    GameDataFuture {
        id: None,
        immediate: Some(raw_error(kind, code, reason, None)),
        kind,
        _thread_local: PhantomData,
    }
}

fn operation_to_future<T: Decode>(kind: ResultKind, operation: Operation<T>) -> GameDataFuture<T> {
    GameDataFuture {
        id: operation.id,
        immediate: operation.immediate,
        kind,
        _thread_local: PhantomData,
    }
}

fn track<T: Decode>(id: u64, kind: ResultKind, update: Option<Box<dyn FnMut(&ObjectRead) -> std::result::Result<Vec<u8>, UpdateAbort>>>) -> Operation<T> {
    with_driver(|driver| {
        driver.slots.insert(id, Slot {
            driver_epoch: crate::async_runtime::current_task_epoch(),
            kind,
            outcome: Outcome::Pending,
            proposed_generation: None,
            recovery_of: None,
            update,
            async_interest: false,
            waker: None,
            index_poll: T::index_poll(),
        });
        driver.queue.push_back(id);
    });
    Operation { id: Some(id), immediate: None }
}

fn defer_async_transform_in_driver(driver: &mut Driver, id: u64) -> bool {
    let Some(slot) = driver.slots.get(&id) else { return false };
    if !slot.async_interest || slot.update.is_none() {
        return false;
    }
    if driver.transform_queue.iter().any(|queued| *queued == id) {
        return false;
    }
    if driver.transform_queue.len() >= MAX_DEFERRED_TRANSFORMS {
        return true;
    }
    driver.transform_queue.push_back(id);
    false
}

fn track_async<T: Decode>(
    id: u64,
    kind: ResultKind,
    update: Option<Box<dyn FnMut(&ObjectRead) -> std::result::Result<Vec<u8>, UpdateAbort>>>,
) -> GameDataFuture<T> {
    with_driver(|driver| {
        driver.slots.insert(
            id,
            Slot {
                driver_epoch: crate::async_runtime::current_task_epoch(),
                kind,
                outcome: Outcome::Pending,
                proposed_generation: None,
                recovery_of: None,
                update,
                async_interest: true,
                waker: None,
                index_poll: T::index_poll(),
            },
        );
    });
    mark_async_interest(id);
    GameDataFuture {
        id: Some(id),
        immediate: None,
        kind,
        _thread_local: PhantomData,
    }
}

fn start<T: Decode>(
    kind: ResultKind,
    request: HostOperation,
    options: CallOptions,
    update: Option<Box<dyn FnMut(&ObjectRead) -> std::result::Result<Vec<u8>, UpdateAbort>>>,
    wait_timeout_ms: u32,
) -> Operation<T> {
    if with_driver(|driver| driver.transforming) {
        return immediate(kind, "busy", Some("callback_reentrancy"));
    }
    let Some(timeout) = resolve_timeout(options.timeout_ms, wait_timeout_ms) else {
        return immediate(kind, "invalid-argument", Some("invalid_deadline"));
    };
    let started = with_room_host(|host| host.game_data_host().start(&request, timeout));
    match started {
        Ok(id) => track(id, kind, update),
        Err(error) => immediate(kind, start_code(error), start_reason(error)),
    }
}

fn start_async<T: Decode>(
    kind: ResultKind,
    request: HostOperation,
    options: CallOptions,
    update: Option<Box<dyn FnMut(&ObjectRead) -> std::result::Result<Vec<u8>, UpdateAbort>>>,
    wait_timeout_ms: u32,
) -> GameDataFuture<T> {
    if let Some(blocked) = block_async_start(kind) {
        return operation_to_future(kind, blocked);
    }
    if with_driver(|driver| driver.transforming) {
        return immediate_future(kind, "busy", Some("callback_reentrancy"));
    }
    let Some(timeout) = resolve_timeout(options.timeout_ms, wait_timeout_ms) else {
        return immediate_future(kind, "invalid-argument", Some("invalid_deadline"));
    };
    let started = with_room_host(|host| host.game_data_host().start(&request, timeout));
    match started {
        Ok(id) => track_async(id, kind, update),
        Err(error) => immediate_future(kind, start_code(error), start_reason(error)),
    }
}

fn start_index<T: Decode>(kind: ResultKind, request: HostIndexOperation, options: CallOptions) -> Operation<T> {
    if with_driver(|driver| driver.transforming) {
        return immediate(kind, "busy", Some("callback_reentrancy"));
    }
    let Some(timeout) = resolve_timeout(options.timeout_ms, 0) else {
        return immediate(kind, "invalid-argument", Some("invalid_deadline"));
    };
    let started = index_start_host(&request, timeout);
    match started {
        Ok(id) => track(id, kind, None),
        Err(error) => immediate(kind, start_code(error), start_reason(error)),
    }
}

fn start_index_async<T: Decode>(kind: ResultKind, request: HostIndexOperation, options: CallOptions) -> GameDataFuture<T> {
    if let Some(blocked) = block_async_start(kind) {
        return operation_to_future(kind, blocked);
    }
    if with_driver(|driver| driver.transforming) {
        return immediate_future(kind, "busy", Some("callback_reentrancy"));
    }
    let Some(timeout) = resolve_timeout(options.timeout_ms, 0) else {
        return immediate_future(kind, "invalid-argument", Some("invalid_deadline"));
    };
    let started = index_start_host(&request, timeout);
    match started {
        Ok(id) => track_async(id, kind, None),
        Err(error) => immediate_future(kind, start_code(error), start_reason(error)),
    }
}

fn step(id: u64, mut callbacks: usize) -> usize {
    let polled = catch_unwind(AssertUnwindSafe(|| poll_host(id)));
    let polled = match polled {
        Ok(value) => value,
        Err(_) => {
            let kind = with_driver(|driver| driver.slots.get(&id).map(|slot| slot.kind));
            let Some(kind) = kind else { return callbacks };
            let code = if kind.is_write() { "outcome-unknown" } else { "unavailable" };
            with_driver(|driver| {
                if let Some(slot) = driver.slots.get_mut(&id) {
                    if matches!(slot.outcome, Outcome::Pending) {
                        slot.outcome = Outcome::Done(Err(RawError {
                            code: code.into(),
                            request_id: String::new(),
                            reason: Some("host_threw".into()),
                            mutation_id: None,
                            retry_after_ms: None,
                            recovery_id: None,
                            result_kind: slot.kind,
                            recovery_error: None,
                        }));
                    }
                }
            });
            settle_recovery(id);
            maybe_wake_async(id);
            return callbacks;
        }
    };
    let action = with_driver(|driver| {
        let Some(slot) = driver.slots.get_mut(&id) else { return Step::Ignore };
        if !matches!(slot.outcome, Outcome::Pending) { return Step::Ignore }
        match polled {
            Polled::Pending => Step::Requeue,
            Polled::Expired => {
                slot.outcome = Outcome::Expired;
                Step::Drop
            }
            Polled::Failed(error) => {
                if let Some(recovery) = error.recovery_id {
                    driver.recoveries.insert(recovery);
                }
                slot.outcome = Outcome::Done(Err(RawError {
                    code: error.code,
                    request_id: error.request_id,
                    reason: error.reason,
                    mutation_id: error.mutation_id,
                    retry_after_ms: error.retry_after_ms,
                    recovery_id: error.recovery_id,
                    // The bounded index error carries no result kind; the slot knows it.
                    result_kind: if slot.index_poll.is_some() { slot.kind } else { error.result_kind },
                    recovery_error: error.recovery_error,
                }));
                Step::Drop
            }
            Polled::Completed(value) => match decode_completed(slot.kind, slot.index_poll.is_some(), value) {
                Ok(success) => {
                    slot.outcome = Outcome::Done(Ok(success));
                    Step::Drop
                }
                Err(reason) => {
                    let code = if slot.kind.is_write() { "outcome-unknown" } else { "unavailable" };
                    slot.outcome = Outcome::Done(Err(RawError {
                        code: code.into(),
                        request_id: String::new(),
                        reason: Some(reason.into()),
                        mutation_id: None,
                        retry_after_ms: None,
                        recovery_id: None,
                        result_kind: slot.kind,
                        recovery_error: None,
                    }));
                    Step::Drop
                }
            },
            Polled::NeedsTransform { read_generation, read } => {
                if slot.update.is_none() {
                    slot.outcome = Outcome::Done(Err(RawError {
                        code: "outcome-unknown".into(),
                        request_id: String::new(),
                        reason: Some("invalid_response".into()),
                        mutation_id: None,
                        retry_after_ms: None,
                        recovery_id: None,
                        result_kind: slot.kind,
                        recovery_error: None,
                    }));
                    return Step::Drop;
                }
                if slot.proposed_generation == Some(read_generation) || callbacks == 0 {
                    return Step::Requeue;
                }
                slot.proposed_generation = Some(read_generation);
                Step::Callback { read_generation, read }
            }
        }
    });
    let callbacks = match action {
        Step::Ignore | Step::Drop => callbacks,
        Step::Requeue => {
            let rescan = with_driver(|driver| {
                let Some(slot) = driver.slots.get(&id) else { return false };
                if slot.async_interest {
                    return defer_async_transform_in_driver(driver, id);
                }
                if !driver.queue.iter().any(|queued| *queued == id) {
                    driver.queue.push_back(id);
                }
                false
            });
            if rescan {
                crate::async_runtime::request_game_data_rescan();
            }
            callbacks
        }
        Step::Callback { read_generation, read } => {
            callbacks = callbacks.saturating_sub(1);
            let proposal = invoke_update(id, &read);
            let propose_error = with_room_host(|host| host.game_data_host().propose(id, read_generation, proposal.clone()));
            if let Err(error) = propose_error {
                if matches!(proposal, HostProposal::Object(_)) {
                    with_driver(|driver| {
                        if let Some(slot) = driver.slots.get_mut(&id) {
                            if matches!(slot.outcome, Outcome::Pending) {
                                slot.outcome = Outcome::Done(Err(RawError {
                                    code: "unavailable".into(),
                                    request_id: String::new(),
                                    reason: Some(propose_reason(error).into()),
                                    mutation_id: None,
                                    retry_after_ms: None,
                                    recovery_id: None,
                                    result_kind: slot.kind,
                                    recovery_error: None,
                                }));
                            }
                        }
                    });
                }
            }
            let pending = with_driver(|driver| {
                driver.slots.get(&id).is_some_and(|slot| matches!(slot.outcome, Outcome::Pending))
            });
            if pending {
                let rescan = with_driver(|driver| {
                    let Some(slot) = driver.slots.get(&id) else { return false };
                    if slot.async_interest {
                        return defer_async_transform_in_driver(driver, id);
                    }
                    if !driver.queue.iter().any(|queued| *queued == id) {
                        driver.queue.push_back(id);
                    }
                    false
                });
                if rescan {
                    crate::async_runtime::request_game_data_rescan();
                }
            }
            callbacks
        }
    };
    settle_recovery(id);
    maybe_wake_async(id);
    callbacks
}

enum Step {
    Ignore,
    Requeue,
    Drop,
    Callback { read_generation: u64, read: HostFound },
}

fn invoke_update(id: u64, read: &HostFound) -> HostProposal {
    let current = match object_read(read) {
        Ok(value) => value,
        Err(_) => {
            finish_local(id, "outcome-unknown", Some("invalid_response"));
            return HostProposal::CallbackAbort;
        }
    };
    let mut update = with_driver(|driver| driver.slots.get_mut(&id).and_then(|slot| slot.update.take()));
    let Some(callback) = update.as_mut() else { return HostProposal::CallbackAbort };
    with_driver(|driver| driver.transforming = true);
    let returned = catch_unwind(AssertUnwindSafe(|| callback(&current)));
    with_driver(|driver| {
        driver.transforming = false;
        if let Some(slot) = driver.slots.get_mut(&id) {
            slot.update = update;
        }
    });
    match returned {
        Err(_) => {
            finish_local(id, "callback-failed", None);
            HostProposal::CallbackAbort
        }
        Ok(Err(UpdateAbort::Invalid)) => {
            finish_local(id, "invalid-argument", Some("invalid_callback_result"));
            HostProposal::CallbackAbort
        }
        Ok(Ok(bytes)) => HostProposal::Object(bytes),
    }
}

fn finish_local(id: u64, code: &str, reason: Option<&str>) {
    with_driver(|driver| {
        if let Some(slot) = driver.slots.get_mut(&id) {
            if matches!(slot.outcome, Outcome::Pending) {
                slot.outcome = Outcome::Done(Err(RawError {
                    code: code.into(),
                    request_id: String::new(),
                    reason: reason.map(str::to_string),
                    mutation_id: None,
                    retry_after_ms: None,
                    recovery_id: None,
                    result_kind: slot.kind,
                    recovery_error: None,
                }));
            }
        }
    });
    settle_recovery(id);
    maybe_wake_async(id);
}

fn object_read(read: &HostFound) -> std::result::Result<ObjectRead, ()> {
    match read {
        HostFound::Absent { state_token } => Ok(ObjectRead::Missing { state_token: state_token.clone() }),
        HostFound::Present { value_json, revision, state_token } => {
            let value = decode_object(value_json)?;
            Ok(ObjectRead::Found { value, revision: revision.clone(), state_token: state_token.clone() })
        }
    }
}

fn decode_object(bytes: &[u8]) -> std::result::Result<Value, ()> {
    let value: Value = serde_json::from_slice(bytes).map_err(|_| ())?;
    if !value.is_object() { return Err(()) }
    Ok(value)
}

fn decode_completed(kind: ResultKind, index: bool, value: Completed) -> std::result::Result<Success, &'static str> {
    match value {
        Completed::Data(value) if !index => decode_success(kind, value),
        Completed::Index(value) if index => decode_index(kind, value),
        _ => Err("invalid_response"),
    }
}

/// The Host lists at most this many evicted member ids per write.
const EVICTED_MAX: usize = 100;

fn decode_index(kind: ResultKind, value: HostIndexValue) -> std::result::Result<Success, &'static str> {
    Ok(match (kind, value) {
        (ResultKind::SortedWrite, HostIndexValue::Put { changed, replayed, retained, score, rank, count, max_entries, trimmed, period_reset, evicted, cutoff }) => {
            if evicted.len() > EVICTED_MAX || evicted.iter().any(String::is_empty) {
                return Err("invalid_response");
            }
            // A member that is not kept has no rank, and no rank exceeds the member count.
            if (!retained && rank != 0) || rank > count {
                return Err("invalid_response");
            }
            let cutoff = match cutoff {
                Some(text) => Some(parse_score(&text).ok_or("integer_overflow")?),
                None => None,
            };
            Success::BoundedWrite(BoundedWrite {
                changed,
                replayed,
                retained,
                score: parse_score(&score).ok_or("integer_overflow")?,
                rank,
                count,
                max_entries,
                trimmed,
                period_reset,
                evicted,
                cutoff,
            })
        }
        (ResultKind::SortedRemove, HostIndexValue::Clear { removed, replayed }) => Success::IndexCleared(IndexCleared { removed, replayed }),
        (ResultKind::Capabilities, HostIndexValue::Limits { max_entries_limit }) => Success::IndexLimits(BoundedIndexLimits { max_entries_limit }),
        _ => return Err("invalid_response"),
    })
}

fn decode_success(kind: ResultKind, value: HostValue) -> std::result::Result<Success, &'static str> {
    let success = match (kind, value) {
        (ResultKind::ObjectRead, HostValue::ObjectRead(found)) => Success::ObjectRead(object_read(&found).map_err(|_| "invalid_response")?),
        (ResultKind::ObjectBatch, HostValue::ObjectBatch(items)) => Success::ObjectBatch(items.into_iter().map(decode_batch).collect::<std::result::Result<Vec<_>, _>>()?),
        (ResultKind::ObjectWrite, HostValue::ObjectWrite(result)) => Success::Write(result),
        (ResultKind::ObjectRemove | ResultKind::CounterRemove, HostValue::ObjectRemove(result) | HostValue::CounterRemove(result)) => Success::Remove(result),
        (ResultKind::ObjectListKeys, HostValue::ObjectListKeys { keys, next_cursor }) => Success::ListKeys { keys, next_cursor },
        (ResultKind::SortedWrite, HostValue::SortedWrite { changed, replayed }) => Success::SortedWrite { changed, replayed },
        (ResultKind::SortedScore, HostValue::SortedScore(None)) => Success::SortedScore(None),
        (ResultKind::SortedScore, HostValue::SortedScore(Some(score))) => Success::SortedScore(Some(parse_score(&score).ok_or("integer_overflow")?)),
        (ResultKind::SortedRemove, HostValue::SortedRemove { removed, replayed }) => Success::SortedRemove { removed, replayed },
        (ResultKind::SortedPage, HostValue::SortedPage { items, next_cursor }) => {
            let mut decoded = Vec::with_capacity(items.len());
            for (member, score) in items {
                decoded.push((member, parse_score(&score).ok_or("integer_overflow")?));
            }
            Success::SortedPage(Page { items: decoded, next_cursor })
        }
        (ResultKind::SortedRank, HostValue::SortedRank(value)) => Success::SortedRank(value),
        (ResultKind::SortedCount, HostValue::SortedCount(value)) => Success::SortedCount(value),
        (ResultKind::QueueEnqueue, HostValue::QueueEnqueue { message_id, expires_at, replayed }) => Success::QueueEnqueue { message_id, expires_at, replayed },
        (ResultKind::QueueReceive, HostValue::QueueReceive { messages, replayed }) => {
            let mut decoded = Vec::with_capacity(messages.len());
            for message in messages {
                decoded.push(QueueMessage {
                    message_id: message.message_id,
                    payload: decode_object(&message.payload_json).map_err(|_| "invalid_response")?,
                    receipt: message.receipt,
                    visible_until: message.visible_until,
                    expires_at: message.expires_at,
                });
            }
            Success::QueueReceive { messages: decoded, replayed }
        }
        (ResultKind::QueueAck, HostValue::QueueAck { replayed }) => Success::QueueAck { replayed },
        (ResultKind::CounterRead, HostValue::CounterRead(HostCounter::Absent { state_token })) => {
            Success::CounterRead(ReadResult::Missing { state_token })
        }
        (ResultKind::CounterRead, HostValue::CounterRead(HostCounter::Present { value, revision, state_token })) => {
            Success::CounterRead(ReadResult::Found {
                value: parse_i64(&value).ok_or("invalid_response")?,
                revision,
                state_token,
            })
        }
        (ResultKind::CounterWrite, HostValue::CounterWrite { result, value }) => Success::CounterWrite {
            result,
            value: parse_i64(&value).ok_or("invalid_response")?,
        },
        (ResultKind::Capabilities, HostValue::Capabilities(mut value)) => {
            if !message_queue_enabled() {
                value.capability_ids.retain(|capability| capability != "queue_v1");
            }
            Success::Capabilities(value)
        }
        _ => return Err("invalid_response"),
    };
    Ok(success)
}

fn decode_batch(item: HostBatchItem) -> std::result::Result<BatchItem, &'static str> {
    match item {
        HostBatchItem::Error { key, code, reason, request_id } => Ok(BatchItem::Error {
            key,
            code: public_code(&code),
            reason: reason.filter(|reason| valid_reason(reason)),
            request_id,
        }),
        HostBatchItem::Ok { key, found } => Ok(BatchItem::Ok { key, result: object_read(&found).map_err(|_| "invalid_response")? }),
    }
}

fn valid_name(value: &str) -> bool {
    !value.is_empty() && !value.contains('\u{0000}')
}

fn mutation(value: &Option<String>) -> std::result::Result<Option<String>, ()> {
    match value {
        None => Ok(None),
        Some(id) if valid_mutation_id(id) => Ok(Some(id.clone())),
        Some(_) => Err(()),
    }
}

fn resolve_timeout(explicit: Option<u32>, wait_timeout_ms: u32) -> Option<u32> {
    match explicit {
        Some(value) if (1..=30_000).contains(&value) && value > wait_timeout_ms => Some(value),
        None => {
            let derived = wait_timeout_ms.saturating_add(5_000).min(30_000);
            if (1..=30_000).contains(&derived) && derived > wait_timeout_ms { Some(derived) } else { None }
        }
        _ => None,
    }
}

pub fn parse_canonical_integer(text: &str, min: i128, max: i128) -> Option<i128> {
    if text == "-0" { return None }
    let bytes = text.as_bytes();
    if bytes.is_empty() { return None }
    let (negative, digits) = if bytes[0] == b'-' { (true, &bytes[1..]) } else { (false, bytes) };
    if digits.is_empty() || (digits.len() > 1 && digits[0] == b'0') || digits.iter().any(|byte| !byte.is_ascii_digit()) {
        return None;
    }
    let mut value: i128 = 0;
    for byte in digits {
        value = value.checked_mul(10)?.checked_add(i128::from(byte - b'0'))?;
    }
    if negative { value = -value; }
    if value < min || value > max { return None }
    Some(value)
}

pub fn parse_i64(text: &str) -> Option<i64> {
    parse_canonical_integer(text, I64_MIN, I64_MAX).and_then(|value| i64::try_from(value).ok())
}

fn parse_score(text: &str) -> Option<i64> {
    parse_canonical_integer(text, -SCORE_ABS_MAX, SCORE_ABS_MAX).and_then(|value| i64::try_from(value).ok())
}

fn format_i64(value: i64) -> String {
    value.to_string()
}

pub fn valid_mutation_id(value: &str) -> bool {
    let mut parts = value.split('.');
    let Some("m1") = parts.next() else { return false };
    let Some(millis) = parts.next() else { return false };
    let Some(random) = parts.next() else { return false };
    if parts.next().is_some() || millis.is_empty() || !millis.bytes().all(|byte| byte.is_ascii_digit()) {
        return false;
    }
    random.len() == 32 && random.bytes().all(|byte| byte.is_ascii_hexdigit() && !byte.is_ascii_uppercase())
}

fn valid_reason(value: &str) -> bool {
    (1..=64).contains(&value.len()) && value.bytes().all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'_')
}

fn public_code(raw: &str) -> String {
    match raw {
        "invalid-argument" | "invalid_argument" => "invalid_argument",
        "rate-limited" | "rate_limited" => "rate_limited",
        "capacity-exceeded" | "capacity_exceeded" => "capacity_exceeded",
        "stale-receipt" | "stale_receipt" => "stale_receipt",
        "invalid-cursor" | "invalid_cursor" => "invalid_cursor",
        "unsupported-capability" | "unsupported_capability" => "unsupported_capability",
        "outcome-unknown" | "outcome_unknown" => "outcome_unknown",
        "idempotency-mismatch" | "idempotency_mismatch" => "idempotency_mismatch",
        "idempotency-expired" | "idempotency_expired" => "idempotency_expired",
        "operation-expired" | "operation_expired" => "operation_expired",
        "recovery-expired" | "recovery_expired" => "recovery_expired",
        "callback-failed" | "callback_failed" => "callback_failed",
        "not-ready" => "unavailable",
        "too-many-handles" => "capacity_exceeded",
        "invalid-deadline" => "invalid_argument",
        "callback-reentrancy" => "busy",
        "unauthorized" => "unauthorized",
        "forbidden" => "forbidden",
        "conflict" => "conflict",
        "unavailable" => "unavailable",
        "timeout" => "timeout",
        "cancelled" => "cancelled",
        "busy" => "busy",
        other => return other.replace('-', "_"),
    }
    .to_string()
}

fn start_code(error: HostStartError) -> &'static str {
    match error {
        HostStartError::NotReady => "not-ready",
        HostStartError::TooManyHandles => "too-many-handles",
        HostStartError::InvalidDeadline => "invalid-deadline",
        HostStartError::InvalidArgument => "invalid-argument",
        HostStartError::CapacityExceeded => "capacity-exceeded",
        HostStartError::UnsupportedCapability => "unsupported-capability",
        HostStartError::Busy => "busy",
        HostStartError::CallbackReentrancy => "callback-reentrancy",
        HostStartError::RecoveryExpired => "recovery-expired",
    }
}

fn start_reason(error: HostStartError) -> Option<&'static str> {
    match error {
        HostStartError::NotReady => Some("not_ready"),
        HostStartError::TooManyHandles => Some("too_many_handles"),
        HostStartError::InvalidDeadline => Some("invalid_deadline"),
        HostStartError::CallbackReentrancy => Some("callback_reentrancy"),
        _ => None,
    }
}

fn propose_reason(error: HostProposeError) -> &'static str {
    match error {
        HostProposeError::StaleGeneration => "stale_generation",
        HostProposeError::DuplicateGeneration => "duplicate_generation",
        HostProposeError::InvalidProposal => "invalid_proposal",
        HostProposeError::NotUpdate => "not_update",
        HostProposeError::HandleExpired => "handle_expired",
        HostProposeError::DeadlineExceeded => "deadline_exceeded",
    }
}

pub fn canonical_json_object(value: &Value) -> std::result::Result<Vec<u8>, ()> {
    if !value.is_object() { return Err(()) }
    let mut out = String::new();
    write_canonical(value, &mut out, 0)?;
    Ok(out.into_bytes())
}

fn write_canonical(value: &Value, out: &mut String, depth: usize) -> std::result::Result<(), ()> {
    if depth > 64 { return Err(()) }
    match value {
        Value::Null => out.push_str("null"),
        Value::Bool(value) => out.push_str(if *value { "true" } else { "false" }),
        Value::Number(number) => write_number(number, out)?,
        Value::String(value) => out.push_str(&serde_json::to_string(value).map_err(|_| ())?),
        Value::Array(items) => {
            out.push('[');
            for (index, item) in items.iter().enumerate() {
                if index > 0 { out.push(','); }
                write_canonical(item, out, depth + 1)?;
            }
            out.push(']');
        }
        Value::Object(object) => {
            out.push('{');
            let mut keys: Vec<&String> = object.keys().collect();
            keys.sort();
            for (index, key) in keys.iter().enumerate() {
                if key.contains('\u{0000}') { return Err(()) }
                if index > 0 { out.push(','); }
                out.push_str(&serde_json::to_string(key).map_err(|_| ())?);
                out.push(':');
                write_canonical(&object[*key], out, depth + 1)?;
            }
            out.push('}');
        }
    }
    Ok(())
}

fn write_number(number: &Number, out: &mut String) -> std::result::Result<(), ()> {
    if let Some(value) = number.as_i64() {
        if i128::from(value).abs() > SCORE_ABS_MAX { return Err(()) }
        out.push_str(&value.to_string());
        return Ok(());
    }
    if let Some(value) = number.as_u64() {
        if i128::from(value) > SCORE_ABS_MAX { return Err(()) }
        out.push_str(&value.to_string());
        return Ok(());
    }
    let Some(value) = number.as_f64() else { return Err(()) };
    if !value.is_finite() { return Err(()) }
    if value == 0.0 { out.push('0'); return Ok(()) }
    out.push_str(&serde_json::to_string(&value).map_err(|_| ())?);
    Ok(())
}

fn encode_callback(value: Value) -> std::result::Result<Vec<u8>, UpdateAbort> {
    if value.is_null() || !value.is_object() { return Err(UpdateAbort::Invalid) }
    canonical_json_object(&value).map_err(|_| UpdateAbort::Invalid)
}

impl Objects {
    pub fn get(&self, key: &str, options: CallOptions) -> Operation<ObjectRead> {
        self.get_with_options(key, options.into())
    }

    pub fn get_with_options(&self, key: &str, options: ReadOptions) -> Operation<ObjectRead> {
        if !valid_name(&self.ns) || !valid_name(key) { return immediate(ResultKind::ObjectRead, "invalid-argument", Some("key")) }
        start(ResultKind::ObjectRead, HostOperation::ObjectsGet { ns: self.ns.clone(), key: key.into(), fresh: options.fresh }, options.call(), None, 0)
    }

    pub fn reference(&self, key: &str) -> ObjectRef {
        ObjectRef { kind: "object", ns: self.ns.clone(), key: key.to_string() }
    }

    pub fn create(&self, key: &str, value: &Value, options: WriteOptions) -> Operation<WriteResult> {
        self.write(true, key, value, options)
    }

    pub fn set(&self, key: &str, value: &Value, options: WriteOptions) -> Operation<WriteResult> {
        self.write(false, key, value, options)
    }

    fn write(&self, create: bool, key: &str, value: &Value, options: WriteOptions) -> Operation<WriteResult> {
        if !valid_name(&self.ns) || !valid_name(key) { return immediate(ResultKind::ObjectWrite, "invalid-argument", Some("key")) }
        let Ok(bytes) = canonical_json_object(value) else { return immediate(ResultKind::ObjectWrite, "invalid-argument", Some("value")) };
        let Ok(mutation_id) = mutation(&options.mutation_id) else { return immediate(ResultKind::ObjectWrite, "invalid-argument", Some("mutation_id")) };
        let request = if create {
            HostOperation::ObjectsCreate { ns: self.ns.clone(), key: key.into(), value_json: bytes, mutation_id }
        } else {
            HostOperation::ObjectsSet { ns: self.ns.clone(), key: key.into(), value_json: bytes, mutation_id }
        };
        start(ResultKind::ObjectWrite, request, options.call(), None, 0)
    }

    pub fn compare_exchange(&self, key: &str, state_token: &str, value: &Value, options: WriteOptions) -> Operation<WriteResult> {
        if !valid_name(&self.ns) || !valid_name(key) || !valid_name(state_token) {
            return immediate(ResultKind::ObjectWrite, "invalid-argument", Some("key"));
        }
        let Ok(bytes) = canonical_json_object(value) else { return immediate(ResultKind::ObjectWrite, "invalid-argument", Some("value")) };
        let Ok(mutation_id) = mutation(&options.mutation_id) else { return immediate(ResultKind::ObjectWrite, "invalid-argument", Some("mutation_id")) };
        start(ResultKind::ObjectWrite, HostOperation::ObjectsCompareExchange {
            ns: self.ns.clone(), key: key.into(), state_token: state_token.into(), value_json: bytes, mutation_id,
        }, options.call(), None, 0)
    }

    pub fn update<F>(&self, key: &str, max_attempts: u8, options: CallOptions, callback: F) -> Operation<WriteResult>
    where
        F: FnMut(&ObjectRead) -> Value + 'static,
    {
        if !valid_name(&self.ns) || !valid_name(key) { return immediate(ResultKind::ObjectWrite, "invalid-argument", Some("key")) }
        if !(1..=8).contains(&max_attempts) { return immediate(ResultKind::ObjectWrite, "invalid-argument", Some("max_attempts")) }
        let mut callback = callback;
        let update: Box<dyn FnMut(&ObjectRead) -> std::result::Result<Vec<u8>, UpdateAbort>> = Box::new(move |current| {
            let value = callback(current);
            encode_callback(value)
        });
        start(ResultKind::ObjectWrite, HostOperation::ObjectsUpdate {
            ns: self.ns.clone(), key: key.into(), max_attempts,
        }, options, Some(update), 0)
    }

    pub fn remove(&self, key: &str, options: RemoveOptions) -> Operation<RemoveResult> {
        if !valid_name(&self.ns) || !valid_name(key) { return immediate(ResultKind::ObjectRemove, "invalid-argument", Some("key")) }
        let Ok(mutation_id) = mutation(&options.mutation_id) else { return immediate(ResultKind::ObjectRemove, "invalid-argument", Some("mutation_id")) };
        start(ResultKind::ObjectRemove, HostOperation::ObjectsRemove {
            ns: self.ns.clone(), key: key.into(), mutation_id, expected_revision: options.expected_revision,
        }, CallOptions { timeout_ms: options.timeout_ms }, None, 0)
    }

    pub fn list_keys(&self, prefix: Option<&str>, limit: Option<u32>, cursor: Option<&str>, options: CallOptions) -> Operation<(Vec<String>, Option<String>)> {
        if !valid_name(&self.ns) { return immediate(ResultKind::ObjectListKeys, "invalid-argument", Some("ns")) }
        start(ResultKind::ObjectListKeys, HostOperation::ObjectsListKeys {
            ns: self.ns.clone(), prefix: prefix.map(str::to_string), limit, cursor: cursor.map(str::to_string),
        }, options, None, 0)
    }

    pub fn get_many(&self, keys: &[String], options: CallOptions) -> Operation<Vec<BatchItem>> {
        self.get_many_with_options(keys, options.into())
    }

    pub fn get_many_with_options(&self, keys: &[String], options: ReadOptions) -> Operation<Vec<BatchItem>> {
        if !valid_name(&self.ns) || keys.iter().any(|key| !valid_name(key)) {
            return immediate(ResultKind::ObjectBatch, "invalid-argument", Some("key"));
        }
        start(ResultKind::ObjectBatch, HostOperation::ObjectsGetMany { ns: self.ns.clone(), keys: keys.to_vec(), fresh: options.fresh }, options.call(), None, 0)
    }

    pub fn get_async(&self, key: &str, options: CallOptions) -> GameDataFuture<ObjectRead> {
        self.get_async_with_options(key, options.into())
    }

    pub fn get_async_with_options(&self, key: &str, options: ReadOptions) -> GameDataFuture<ObjectRead> {
        if !valid_name(&self.ns) || !valid_name(key) {
            return immediate_future(ResultKind::ObjectRead, "invalid-argument", Some("key"));
        }
        start_async(
            ResultKind::ObjectRead,
            HostOperation::ObjectsGet {
                ns: self.ns.clone(),
                key: key.into(),
                fresh: options.fresh,
            },
            options.call(),
            None,
            0,
        )
    }

    pub fn create_async(&self, key: &str, value: &Value, options: WriteOptions) -> GameDataFuture<WriteResult> {
        self.write_async(true, key, value, options)
    }

    pub fn set_async(&self, key: &str, value: &Value, options: WriteOptions) -> GameDataFuture<WriteResult> {
        self.write_async(false, key, value, options)
    }

    fn write_async(
        &self,
        create: bool,
        key: &str,
        value: &Value,
        options: WriteOptions,
    ) -> GameDataFuture<WriteResult> {
        if !valid_name(&self.ns) || !valid_name(key) {
            return immediate_future(ResultKind::ObjectWrite, "invalid-argument", Some("key"));
        }
        let Ok(bytes) = canonical_json_object(value) else {
            return immediate_future(ResultKind::ObjectWrite, "invalid-argument", Some("value"));
        };
        let Ok(mutation_id) = mutation(&options.mutation_id) else {
            return immediate_future(ResultKind::ObjectWrite, "invalid-argument", Some("mutation_id"));
        };
        let request = if create {
            HostOperation::ObjectsCreate {
                ns: self.ns.clone(),
                key: key.into(),
                value_json: bytes,
                mutation_id,
            }
        } else {
            HostOperation::ObjectsSet {
                ns: self.ns.clone(),
                key: key.into(),
                value_json: bytes,
                mutation_id,
            }
        };
        start_async(ResultKind::ObjectWrite, request, options.call(), None, 0)
    }

    pub fn compare_exchange_async(
        &self,
        key: &str,
        state_token: &str,
        value: &Value,
        options: WriteOptions,
    ) -> GameDataFuture<WriteResult> {
        if !valid_name(&self.ns) || !valid_name(key) || !valid_name(state_token) {
            return immediate_future(ResultKind::ObjectWrite, "invalid-argument", Some("key"));
        }
        let Ok(bytes) = canonical_json_object(value) else {
            return immediate_future(ResultKind::ObjectWrite, "invalid-argument", Some("value"));
        };
        let Ok(mutation_id) = mutation(&options.mutation_id) else {
            return immediate_future(ResultKind::ObjectWrite, "invalid-argument", Some("mutation_id"));
        };
        start_async(
            ResultKind::ObjectWrite,
            HostOperation::ObjectsCompareExchange {
                ns: self.ns.clone(),
                key: key.into(),
                state_token: state_token.into(),
                value_json: bytes,
                mutation_id,
            },
            options.call(),
            None,
            0,
        )
    }

    pub fn update_async<F>(
        &self,
        key: &str,
        max_attempts: u8,
        options: CallOptions,
        callback: F,
    ) -> GameDataFuture<WriteResult>
    where
        F: FnMut(&ObjectRead) -> Value + 'static,
    {
        if !valid_name(&self.ns) || !valid_name(key) {
            return immediate_future(ResultKind::ObjectWrite, "invalid-argument", Some("key"));
        }
        if !(1..=8).contains(&max_attempts) {
            return immediate_future(ResultKind::ObjectWrite, "invalid-argument", Some("max_attempts"));
        }
        let mut callback = callback;
        let update: Box<dyn FnMut(&ObjectRead) -> std::result::Result<Vec<u8>, UpdateAbort>> =
            Box::new(move |current| {
                let value = callback(current);
                encode_callback(value)
            });
        start_async(
            ResultKind::ObjectWrite,
            HostOperation::ObjectsUpdate {
                ns: self.ns.clone(),
                key: key.into(),
                max_attempts,
            },
            options,
            Some(update),
            0,
        )
    }

    pub fn remove_async(&self, key: &str, options: RemoveOptions) -> GameDataFuture<RemoveResult> {
        if !valid_name(&self.ns) || !valid_name(key) {
            return immediate_future(ResultKind::ObjectRemove, "invalid-argument", Some("key"));
        }
        let Ok(mutation_id) = mutation(&options.mutation_id) else {
            return immediate_future(ResultKind::ObjectRemove, "invalid-argument", Some("mutation_id"));
        };
        start_async(
            ResultKind::ObjectRemove,
            HostOperation::ObjectsRemove {
                ns: self.ns.clone(),
                key: key.into(),
                mutation_id,
                expected_revision: options.expected_revision,
            },
            CallOptions {
                timeout_ms: options.timeout_ms,
            },
            None,
            0,
        )
    }

    pub fn list_keys_async(
        &self,
        prefix: Option<&str>,
        limit: Option<u32>,
        cursor: Option<&str>,
        options: CallOptions,
    ) -> GameDataFuture<(Vec<String>, Option<String>)> {
        if !valid_name(&self.ns) {
            return immediate_future(ResultKind::ObjectListKeys, "invalid-argument", Some("ns"));
        }
        start_async(
            ResultKind::ObjectListKeys,
            HostOperation::ObjectsListKeys {
                ns: self.ns.clone(),
                prefix: prefix.map(str::to_string),
                limit,
                cursor: cursor.map(str::to_string),
            },
            options,
            None,
            0,
        )
    }

    pub fn get_many_async(&self, keys: &[String], options: CallOptions) -> GameDataFuture<Vec<BatchItem>> {
        self.get_many_async_with_options(keys, options.into())
    }

    pub fn get_many_async_with_options(&self, keys: &[String], options: ReadOptions) -> GameDataFuture<Vec<BatchItem>> {
        if !valid_name(&self.ns) || keys.iter().any(|key| !valid_name(key)) {
            return immediate_future(ResultKind::ObjectBatch, "invalid-argument", Some("key"));
        }
        start_async(
            ResultKind::ObjectBatch,
            HostOperation::ObjectsGetMany {
                ns: self.ns.clone(),
                keys: keys.to_vec(),
                fresh: options.fresh,
            },
            options.call(),
            None,
            0,
        )
    }
}

impl SortedIndex {
    pub fn set_score(&self, member_id: &str, score: i64, options: WriteOptions) -> Operation<(bool, bool)> {
        if !valid_name(&self.ns) || !valid_name(member_id) { return immediate(ResultKind::SortedWrite, "invalid-argument", Some("member_id")) }
        if i128::from(score).abs() > SCORE_ABS_MAX { return immediate(ResultKind::SortedWrite, "invalid-argument", Some("integer_overflow")) }
        let Ok(mutation_id) = mutation(&options.mutation_id) else { return immediate(ResultKind::SortedWrite, "invalid-argument", Some("mutation_id")) };
        start(ResultKind::SortedWrite, HostOperation::SortedSetScore {
            ns: self.ns.clone(), member_id: member_id.into(), score: score.to_string(), mutation_id,
        }, options.call(), None, 0)
    }

    pub fn get_score(&self, member_id: &str, options: CallOptions) -> Operation<Option<i64>> {
        if !valid_name(&self.ns) || !valid_name(member_id) { return immediate(ResultKind::SortedScore, "invalid-argument", Some("member_id")) }
        start(ResultKind::SortedScore, HostOperation::SortedGetScore { ns: self.ns.clone(), member_id: member_id.into() }, options, None, 0)
    }

    pub fn remove(&self, member_id: &str, options: WriteOptions) -> Operation<(bool, bool, ())> {
        if !valid_name(&self.ns) || !valid_name(member_id) { return immediate(ResultKind::SortedRemove, "invalid-argument", Some("member_id")) }
        let Ok(mutation_id) = mutation(&options.mutation_id) else { return immediate(ResultKind::SortedRemove, "invalid-argument", Some("mutation_id")) };
        start(ResultKind::SortedRemove, HostOperation::SortedRemove {
            ns: self.ns.clone(), member_id: member_id.into(), mutation_id,
        }, options.call(), None, 0)
    }

    pub fn range(&self, order_descending: Option<bool>, min_score: Option<i64>, max_score: Option<i64>, limit: Option<u32>, cursor: Option<&str>, options: CallOptions) -> Operation<Page<(String, i64)>> {
        if !valid_name(&self.ns) { return immediate(ResultKind::SortedPage, "invalid-argument", Some("ns")) }
        if min_score.is_some_and(|score| i128::from(score).abs() > SCORE_ABS_MAX) || max_score.is_some_and(|score| i128::from(score).abs() > SCORE_ABS_MAX) {
            return immediate(ResultKind::SortedPage, "invalid-argument", Some("integer_overflow"));
        }
        start(ResultKind::SortedPage, HostOperation::SortedRange {
            ns: self.ns.clone(),
            order_descending,
            min_score: min_score.map(|score| score.to_string()),
            max_score: max_score.map(|score| score.to_string()),
            limit,
            cursor: cursor.map(str::to_string),
        }, options, None, 0)
    }

    pub fn rank(&self, member_id: &str, order_descending: Option<bool>, options: CallOptions) -> Operation<Option<u64>> {
        if !valid_name(&self.ns) || !valid_name(member_id) { return immediate(ResultKind::SortedRank, "invalid-argument", Some("member_id")) }
        start(ResultKind::SortedRank, HostOperation::SortedRank {
            ns: self.ns.clone(), member_id: member_id.into(), order_descending,
        }, options, None, 0)
    }

    pub fn count(&self, options: CallOptions) -> Operation<u64> {
        if !valid_name(&self.ns) { return immediate(ResultKind::SortedCount, "invalid-argument", Some("ns")) }
        start(ResultKind::SortedCount, HostOperation::SortedCount { ns: self.ns.clone() }, options, None, 0)
    }

    pub fn set_score_async(&self, member_id: &str, score: i64, options: WriteOptions) -> GameDataFuture<(bool, bool)> {
        if !valid_name(&self.ns) || !valid_name(member_id) {
            return immediate_future(ResultKind::SortedWrite, "invalid-argument", Some("member_id"));
        }
        if i128::from(score).abs() > SCORE_ABS_MAX {
            return immediate_future(ResultKind::SortedWrite, "invalid-argument", Some("integer_overflow"));
        }
        let Ok(mutation_id) = mutation(&options.mutation_id) else {
            return immediate_future(ResultKind::SortedWrite, "invalid-argument", Some("mutation_id"));
        };
        start_async(
            ResultKind::SortedWrite,
            HostOperation::SortedSetScore {
                ns: self.ns.clone(),
                member_id: member_id.into(),
                score: score.to_string(),
                mutation_id,
            },
            options.call(),
            None,
            0,
        )
    }

    pub fn get_score_async(&self, member_id: &str, options: CallOptions) -> GameDataFuture<Option<i64>> {
        if !valid_name(&self.ns) || !valid_name(member_id) {
            return immediate_future(ResultKind::SortedScore, "invalid-argument", Some("member_id"));
        }
        start_async(
            ResultKind::SortedScore,
            HostOperation::SortedGetScore {
                ns: self.ns.clone(),
                member_id: member_id.into(),
            },
            options,
            None,
            0,
        )
    }

    pub fn remove_async(&self, member_id: &str, options: WriteOptions) -> GameDataFuture<(bool, bool, ())> {
        if !valid_name(&self.ns) || !valid_name(member_id) {
            return immediate_future(ResultKind::SortedRemove, "invalid-argument", Some("member_id"));
        }
        let Ok(mutation_id) = mutation(&options.mutation_id) else {
            return immediate_future(ResultKind::SortedRemove, "invalid-argument", Some("mutation_id"));
        };
        start_async(
            ResultKind::SortedRemove,
            HostOperation::SortedRemove {
                ns: self.ns.clone(),
                member_id: member_id.into(),
                mutation_id,
            },
            options.call(),
            None,
            0,
        )
    }

    pub fn range_async(
        &self,
        order_descending: Option<bool>,
        min_score: Option<i64>,
        max_score: Option<i64>,
        limit: Option<u32>,
        cursor: Option<&str>,
        options: CallOptions,
    ) -> GameDataFuture<Page<(String, i64)>> {
        if !valid_name(&self.ns) {
            return immediate_future(ResultKind::SortedPage, "invalid-argument", Some("ns"));
        }
        if min_score.is_some_and(|score| i128::from(score).abs() > SCORE_ABS_MAX)
            || max_score.is_some_and(|score| i128::from(score).abs() > SCORE_ABS_MAX)
        {
            return immediate_future(ResultKind::SortedPage, "invalid-argument", Some("integer_overflow"));
        }
        start_async(
            ResultKind::SortedPage,
            HostOperation::SortedRange {
                ns: self.ns.clone(),
                order_descending,
                min_score: min_score.map(|score| score.to_string()),
                max_score: max_score.map(|score| score.to_string()),
                limit,
                cursor: cursor.map(str::to_string),
            },
            options,
            None,
            0,
        )
    }

    pub fn rank_async(
        &self,
        member_id: &str,
        order_descending: Option<bool>,
        options: CallOptions,
    ) -> GameDataFuture<Option<u64>> {
        if !valid_name(&self.ns) || !valid_name(member_id) {
            return immediate_future(ResultKind::SortedRank, "invalid-argument", Some("member_id"));
        }
        start_async(
            ResultKind::SortedRank,
            HostOperation::SortedRank {
                ns: self.ns.clone(),
                member_id: member_id.into(),
                order_descending,
            },
            options,
            None,
            0,
        )
    }

    pub fn count_async(&self, options: CallOptions) -> GameDataFuture<u64> {
        if !valid_name(&self.ns) {
            return immediate_future(ResultKind::SortedCount, "invalid-argument", Some("ns"));
        }
        start_async(
            ResultKind::SortedCount,
            HostOperation::SortedCount { ns: self.ns.clone() },
            options,
            None,
            0,
        )
    }
}

impl BoundedIndex {
    fn put(&self, member_id: &str, score: i64, options: &WriteOptions, mode: HostIndexWriteMode) -> std::result::Result<HostIndexOperation, &'static str> {
        if !valid_name(&self.ns) || !valid_name(member_id) { return Err("member_id") }
        if i128::from(score).abs() > SCORE_ABS_MAX { return Err("integer_overflow") }
        if self.policy.max_entries == 0 { return Err("invalid_index_policy") }
        let Ok(mutation_id) = mutation(&options.mutation_id) else { return Err("mutation_id") };
        Ok(HostIndexOperation::Put {
            ns: self.ns.clone(), member_id: member_id.into(), score: score.to_string(), mutation_id, policy: self.policy, mode,
        })
    }

    fn clear_request(&self, options: &WriteOptions) -> std::result::Result<HostIndexOperation, &'static str> {
        if !valid_name(&self.ns) { return Err("ns") }
        let Ok(mutation_id) = mutation(&options.mutation_id) else { return Err("mutation_id") };
        Ok(HostIndexOperation::Clear { ns: self.ns.clone(), mutation_id })
    }

    fn legacy(&self) -> SortedIndex {
        SortedIndex { ns: self.ns.clone() }
    }

    /// Default order counts from the kept end: descending for `Highest`, ascending for `Lowest`.
    fn order(&self, order_descending: Option<bool>) -> Option<bool> {
        Some(order_descending.unwrap_or(self.policy.keep == IndexKeep::Highest))
    }

    /// Leaderboard write: stores the score only when it is strictly better than the member's current one.
    pub fn submit(&self, member_id: &str, score: i64, options: WriteOptions) -> Operation<BoundedWrite> {
        match self.put(member_id, score, &options, HostIndexWriteMode::Best) {
            Ok(request) => start_index(ResultKind::SortedWrite, request, options.call()),
            Err(reason) => immediate(ResultKind::SortedWrite, "invalid-argument", Some(reason)),
        }
    }

    pub fn submit_async(&self, member_id: &str, score: i64, options: WriteOptions) -> GameDataFuture<BoundedWrite> {
        match self.put(member_id, score, &options, HostIndexWriteMode::Best) {
            Ok(request) => start_index_async(ResultKind::SortedWrite, request, options.call()),
            Err(reason) => immediate_future(ResultKind::SortedWrite, "invalid-argument", Some(reason)),
        }
    }

    /// List write: always updates an existing member; once full, a new member gets in only if it beats the last kept score,
    /// so use an increasing score such as a timestamp.
    pub fn set_score(&self, member_id: &str, score: i64, options: WriteOptions) -> Operation<BoundedWrite> {
        match self.put(member_id, score, &options, HostIndexWriteMode::Replace) {
            Ok(request) => start_index(ResultKind::SortedWrite, request, options.call()),
            Err(reason) => immediate(ResultKind::SortedWrite, "invalid-argument", Some(reason)),
        }
    }

    pub fn set_score_async(&self, member_id: &str, score: i64, options: WriteOptions) -> GameDataFuture<BoundedWrite> {
        match self.put(member_id, score, &options, HostIndexWriteMode::Replace) {
            Ok(request) => start_index_async(ResultKind::SortedWrite, request, options.call()),
            Err(reason) => immediate_future(ResultKind::SortedWrite, "invalid-argument", Some(reason)),
        }
    }

    /// Remove every member and forget the declaration, so `keep` or `period` can change.
    pub fn clear(&self, options: WriteOptions) -> Operation<IndexCleared> {
        match self.clear_request(&options) {
            Ok(request) => start_index(ResultKind::SortedRemove, request, options.call()),
            Err(reason) => immediate(ResultKind::SortedRemove, "invalid-argument", Some(reason)),
        }
    }

    pub fn clear_async(&self, options: WriteOptions) -> GameDataFuture<IndexCleared> {
        match self.clear_request(&options) {
            Ok(request) => start_index_async(ResultKind::SortedRemove, request, options.call()),
            Err(reason) => immediate_future(ResultKind::SortedRemove, "invalid-argument", Some(reason)),
        }
    }

    pub fn get_score(&self, member_id: &str, options: CallOptions) -> Operation<Option<i64>> {
        self.legacy().get_score(member_id, options)
    }

    pub fn get_score_async(&self, member_id: &str, options: CallOptions) -> GameDataFuture<Option<i64>> {
        self.legacy().get_score_async(member_id, options)
    }

    pub fn remove(&self, member_id: &str, options: WriteOptions) -> Operation<(bool, bool, ())> {
        self.legacy().remove(member_id, options)
    }

    pub fn remove_async(&self, member_id: &str, options: WriteOptions) -> GameDataFuture<(bool, bool, ())> {
        self.legacy().remove_async(member_id, options)
    }

    /// `order_descending: None` lists from the kept end.
    pub fn range(&self, order_descending: Option<bool>, min_score: Option<i64>, max_score: Option<i64>, limit: Option<u32>, cursor: Option<&str>, options: CallOptions) -> Operation<Page<(String, i64)>> {
        self.legacy().range(self.order(order_descending), min_score, max_score, limit, cursor, options)
    }

    pub fn range_async(&self, order_descending: Option<bool>, min_score: Option<i64>, max_score: Option<i64>, limit: Option<u32>, cursor: Option<&str>, options: CallOptions) -> GameDataFuture<Page<(String, i64)>> {
        self.legacy().range_async(self.order(order_descending), min_score, max_score, limit, cursor, options)
    }

    /// `order_descending: None` ranks from the kept end, so rank 1 is the best kept member.
    pub fn rank(&self, member_id: &str, order_descending: Option<bool>, options: CallOptions) -> Operation<Option<u64>> {
        self.legacy().rank(member_id, self.order(order_descending), options)
    }

    pub fn rank_async(&self, member_id: &str, order_descending: Option<bool>, options: CallOptions) -> GameDataFuture<Option<u64>> {
        self.legacy().rank_async(member_id, self.order(order_descending), options)
    }

    pub fn count(&self, options: CallOptions) -> Operation<u64> {
        self.legacy().count(options)
    }

    pub fn count_async(&self, options: CallOptions) -> GameDataFuture<u64> {
        self.legacy().count_async(options)
    }
}

impl GameQueue {
    pub fn enqueue(&self, payload: &Value, message_ttl_ms: Option<u64>, options: WriteOptions) -> Operation<(String, u64, bool)> {
        if !message_queue_enabled() {
            return disabled_message_queue_operation(ResultKind::QueueEnqueue, options.mutation_id.clone());
        }
        if !valid_name(&self.ns) { return immediate(ResultKind::QueueEnqueue, "invalid-argument", Some("ns")) }
        let Ok(bytes) = canonical_json_object(payload) else { return immediate(ResultKind::QueueEnqueue, "invalid-argument", Some("value")) };
        let Ok(mutation_id) = mutation(&options.mutation_id) else { return immediate(ResultKind::QueueEnqueue, "invalid-argument", Some("mutation_id")) };
        start(ResultKind::QueueEnqueue, HostOperation::QueueEnqueue {
            ns: self.ns.clone(), payload_json: bytes, mutation_id, message_ttl_ms,
        }, options.call(), None, 0)
    }

    pub fn receive(&self, limit: Option<u32>, visibility_timeout_ms: Option<u64>, wait_timeout_ms: Option<u32>, options: WriteOptions) -> Operation<(Vec<QueueMessage>, bool)> {
        if !message_queue_enabled() {
            return disabled_message_queue_operation(ResultKind::QueueReceive, options.mutation_id.clone());
        }
        if !valid_name(&self.ns) { return immediate(ResultKind::QueueReceive, "invalid-argument", Some("ns")) }
        let wait = wait_timeout_ms.unwrap_or(0);
        if wait > 25_000 { return immediate(ResultKind::QueueReceive, "invalid-argument", Some("wait_timeout")) }
        let Ok(mutation_id) = mutation(&options.mutation_id) else { return immediate(ResultKind::QueueReceive, "invalid-argument", Some("mutation_id")) };
        start(ResultKind::QueueReceive, HostOperation::QueueReceive {
            ns: self.ns.clone(), mutation_id, limit, visibility_timeout_ms, wait_timeout_ms,
        }, options.call(), None, wait)
    }

    pub fn ack(&self, receipt: &str, options: WriteOptions) -> Operation<(bool,)> {
        if !message_queue_enabled() {
            return disabled_message_queue_operation(ResultKind::QueueAck, options.mutation_id.clone());
        }
        if !valid_name(&self.ns) || !valid_name(receipt) { return immediate(ResultKind::QueueAck, "invalid-argument", Some("receipt")) }
        let Ok(mutation_id) = mutation(&options.mutation_id) else { return immediate(ResultKind::QueueAck, "invalid-argument", Some("mutation_id")) };
        start(ResultKind::QueueAck, HostOperation::QueueAck {
            ns: self.ns.clone(), receipt: receipt.into(), mutation_id,
        }, options.call(), None, 0)
    }

    pub fn enqueue_async(
        &self,
        payload: &Value,
        message_ttl_ms: Option<u64>,
        options: WriteOptions,
    ) -> GameDataFuture<(String, u64, bool)> {
        if !message_queue_enabled() {
            return disabled_message_queue_future(ResultKind::QueueEnqueue, options.mutation_id.clone());
        }
        if !valid_name(&self.ns) {
            return immediate_future(ResultKind::QueueEnqueue, "invalid-argument", Some("ns"));
        }
        let Ok(bytes) = canonical_json_object(payload) else {
            return immediate_future(ResultKind::QueueEnqueue, "invalid-argument", Some("value"));
        };
        let Ok(mutation_id) = mutation(&options.mutation_id) else {
            return immediate_future(ResultKind::QueueEnqueue, "invalid-argument", Some("mutation_id"));
        };
        start_async(
            ResultKind::QueueEnqueue,
            HostOperation::QueueEnqueue {
                ns: self.ns.clone(),
                payload_json: bytes,
                mutation_id,
                message_ttl_ms,
            },
            options.call(),
            None,
            0,
        )
    }

    pub fn receive_async(
        &self,
        limit: Option<u32>,
        visibility_timeout_ms: Option<u64>,
        wait_timeout_ms: Option<u32>,
        options: WriteOptions,
    ) -> GameDataFuture<(Vec<QueueMessage>, bool)> {
        if !message_queue_enabled() {
            return disabled_message_queue_future(ResultKind::QueueReceive, options.mutation_id.clone());
        }
        if !valid_name(&self.ns) {
            return immediate_future(ResultKind::QueueReceive, "invalid-argument", Some("ns"));
        }
        let wait = wait_timeout_ms.unwrap_or(0);
        if wait > 25_000 {
            return immediate_future(ResultKind::QueueReceive, "invalid-argument", Some("wait_timeout"));
        }
        let Ok(mutation_id) = mutation(&options.mutation_id) else {
            return immediate_future(ResultKind::QueueReceive, "invalid-argument", Some("mutation_id"));
        };
        start_async(
            ResultKind::QueueReceive,
            HostOperation::QueueReceive {
                ns: self.ns.clone(),
                mutation_id,
                limit,
                visibility_timeout_ms,
                wait_timeout_ms,
            },
            options.call(),
            None,
            wait,
        )
    }

    pub fn ack_async(&self, receipt: &str, options: WriteOptions) -> GameDataFuture<(bool,)> {
        if !message_queue_enabled() {
            return disabled_message_queue_future(ResultKind::QueueAck, options.mutation_id.clone());
        }
        if !valid_name(&self.ns) || !valid_name(receipt) {
            return immediate_future(ResultKind::QueueAck, "invalid-argument", Some("receipt"));
        }
        let Ok(mutation_id) = mutation(&options.mutation_id) else {
            return immediate_future(ResultKind::QueueAck, "invalid-argument", Some("mutation_id"));
        };
        start_async(
            ResultKind::QueueAck,
            HostOperation::QueueAck {
                ns: self.ns.clone(),
                receipt: receipt.into(),
                mutation_id,
            },
            options.call(),
            None,
            0,
        )
    }
}

impl Counters {
    pub fn get(&self, key: &str, options: CallOptions) -> Operation<ReadResult<i64>> {
        if !valid_name(&self.ns) || !valid_name(key) { return immediate(ResultKind::CounterRead, "invalid-argument", Some("key")) }
        start(ResultKind::CounterRead, HostOperation::CountersGet { ns: self.ns.clone(), key: key.into() }, options, None, 0)
    }

    pub fn add(&self, key: &str, delta: i64, min: Option<i64>, max: Option<i64>, options: WriteOptions) -> Operation<(WriteResult, i64)> {
        if !valid_name(&self.ns) || !valid_name(key) { return immediate(ResultKind::CounterWrite, "invalid-argument", Some("key")) }
        let Ok(mutation_id) = mutation(&options.mutation_id) else { return immediate(ResultKind::CounterWrite, "invalid-argument", Some("mutation_id")) };
        start(ResultKind::CounterWrite, HostOperation::CountersAdd {
            ns: self.ns.clone(),
            key: key.into(),
            delta: format_i64(delta),
            mutation_id,
            min: min.map(format_i64),
            max: max.map(format_i64),
        }, options.call(), None, 0)
    }

    pub fn compare_exchange(&self, key: &str, state_token: &str, value: i64, options: WriteOptions) -> Operation<(WriteResult, i64)> {
        if !valid_name(&self.ns) || !valid_name(key) || !valid_name(state_token) {
            return immediate(ResultKind::CounterWrite, "invalid-argument", Some("key"));
        }
        let Ok(mutation_id) = mutation(&options.mutation_id) else { return immediate(ResultKind::CounterWrite, "invalid-argument", Some("mutation_id")) };
        start(ResultKind::CounterWrite, HostOperation::CountersCompareExchange {
            ns: self.ns.clone(), key: key.into(), state_token: state_token.into(), value: format_i64(value), mutation_id,
        }, options.call(), None, 0)
    }

    pub fn remove(&self, key: &str, options: RemoveOptions) -> Operation<RemoveResult> {
        if !valid_name(&self.ns) || !valid_name(key) { return immediate(ResultKind::CounterRemove, "invalid-argument", Some("key")) }
        let Ok(mutation_id) = mutation(&options.mutation_id) else { return immediate(ResultKind::CounterRemove, "invalid-argument", Some("mutation_id")) };
        start(ResultKind::CounterRemove, HostOperation::CountersRemove {
            ns: self.ns.clone(), key: key.into(), mutation_id, expected_revision: options.expected_revision.clone(),
        }, CallOptions { timeout_ms: options.timeout_ms }, None, 0)
    }

    pub fn get_async(&self, key: &str, options: CallOptions) -> GameDataFuture<ReadResult<i64>> {
        if !valid_name(&self.ns) || !valid_name(key) {
            return immediate_future(ResultKind::CounterRead, "invalid-argument", Some("key"));
        }
        start_async(
            ResultKind::CounterRead,
            HostOperation::CountersGet {
                ns: self.ns.clone(),
                key: key.into(),
            },
            options,
            None,
            0,
        )
    }

    pub fn add_async(
        &self,
        key: &str,
        delta: i64,
        min: Option<i64>,
        max: Option<i64>,
        options: WriteOptions,
    ) -> GameDataFuture<(WriteResult, i64)> {
        if !valid_name(&self.ns) || !valid_name(key) {
            return immediate_future(ResultKind::CounterWrite, "invalid-argument", Some("key"));
        }
        let Ok(mutation_id) = mutation(&options.mutation_id) else {
            return immediate_future(ResultKind::CounterWrite, "invalid-argument", Some("mutation_id"));
        };
        start_async(
            ResultKind::CounterWrite,
            HostOperation::CountersAdd {
                ns: self.ns.clone(),
                key: key.into(),
                delta: format_i64(delta),
                mutation_id,
                min: min.map(format_i64),
                max: max.map(format_i64),
            },
            options.call(),
            None,
            0,
        )
    }

    pub fn compare_exchange_async(
        &self,
        key: &str,
        state_token: &str,
        value: i64,
        options: WriteOptions,
    ) -> GameDataFuture<(WriteResult, i64)> {
        if !valid_name(&self.ns) || !valid_name(key) || !valid_name(state_token) {
            return immediate_future(ResultKind::CounterWrite, "invalid-argument", Some("key"));
        }
        let Ok(mutation_id) = mutation(&options.mutation_id) else {
            return immediate_future(ResultKind::CounterWrite, "invalid-argument", Some("mutation_id"));
        };
        start_async(
            ResultKind::CounterWrite,
            HostOperation::CountersCompareExchange {
                ns: self.ns.clone(),
                key: key.into(),
                state_token: state_token.into(),
                value: format_i64(value),
                mutation_id,
            },
            options.call(),
            None,
            0,
        )
    }

    pub fn remove_async(&self, key: &str, options: RemoveOptions) -> GameDataFuture<RemoveResult> {
        if !valid_name(&self.ns) || !valid_name(key) {
            return immediate_future(ResultKind::CounterRemove, "invalid-argument", Some("key"));
        }
        let Ok(mutation_id) = mutation(&options.mutation_id) else {
            return immediate_future(ResultKind::CounterRemove, "invalid-argument", Some("mutation_id"));
        };
        start_async(
            ResultKind::CounterRemove,
            HostOperation::CountersRemove {
                ns: self.ns.clone(),
                key: key.into(),
                mutation_id,
                expected_revision: options.expected_revision.clone(),
            },
            CallOptions {
                timeout_ms: options.timeout_ms,
            },
            None,
            0,
        )
    }
}

/// Online WIT adapter. Mock installs its own [`GameDataHost`].
pub(crate) struct WitGameData;

pub(crate) static WIT_GAME_DATA: WitGameData = WitGameData;

impl GameDataHost for WitGameData {
    fn start(&self, request: &HostOperation, timeout_ms: u32) -> std::result::Result<u64, HostStartError> {
        let typed = wit_host::to_operation(request).map_err(|_| HostStartError::InvalidArgument)?;
        wit_host::start(typed, timeout_ms)
    }
    fn poll(&self, id: u64) -> HostPoll {
        wit_host::poll(id)
    }
    fn release(&self, id: u64) {
        wit_host::release(id);
    }
    fn resume(&self, recovery_id: u64, timeout_ms: u32) -> std::result::Result<u64, HostStartError> {
        wit_host::resume(recovery_id, timeout_ms)
    }
    fn release_recovery(&self, recovery_id: u64) {
        wit_host::release_recovery(recovery_id);
    }
    fn propose(&self, id: u64, read_generation: u64, proposal: HostProposal) -> std::result::Result<(), HostProposeError> {
        wit_host::propose(id, read_generation, proposal)
    }
}

mod wit_host {
    use super::*;
    use crate::game_data_bindings::builda::game_data::game_data_api::{
        self, CapabilitiesResult, CounterAdd, CounterCompareExchange, CounterGet, CounterPresent,
        CounterRead, CounterRemove, GameDataError as WitError, GameDataErrorCode, ObjectBatchItem,
        ObjectFound, ObjectGet, ObjectGetMany, ObjectListKeys,
        ObjectRemove, ObjectUpdate, ObjectWrite, PollResult, ProposeError, QueueAck, QueueEnqueue,
        QueueReceive, RecoveryFailure, RecoveryHandle as WitRecovery, RemoveResult as WitRemove,
        ResultKind as WitKind, SortOrder, SortedCount, SortedGetScore, SortedRange, SortedRank,
        SortedRemoveMember, SortedSetScore, StartError, TypedOperation, TypedResult, UpdateProposal,
        WriteResult as WitWrite,
    };

    pub fn start(request: TypedOperation, timeout_ms: u32) -> std::result::Result<u64, HostStartError> {
        game_data_api::game_data_start(&request, timeout_ms).map(|handle| handle.id).map_err(map_start)
    }

    pub fn poll(id: u64) -> HostPoll {
        match game_data_api::game_data_poll(game_data_api::OperationHandle { id }) {
            PollResult::Pending => HostPoll::Pending,
            PollResult::Expired => HostPoll::Expired,
            PollResult::NeedsTransform(value) => HostPoll::NeedsTransform {
                read_generation: value.read_generation,
                read: from_found(value.read),
            },
            PollResult::Completed(value) => HostPoll::Completed(from_result(value)),
            PollResult::Failed(error) => HostPoll::Failed(from_error(error)),
        }
    }

    pub fn release(id: u64) {
        game_data_api::game_data_release(game_data_api::OperationHandle { id });
    }

    pub fn resume(id: u64, timeout_ms: u32) -> std::result::Result<u64, HostStartError> {
        game_data_api::game_data_resume(WitRecovery { id }, timeout_ms).map(|handle| handle.id).map_err(map_start)
    }

    pub fn release_recovery(id: u64) {
        game_data_api::game_data_release_recovery(WitRecovery { id });
    }

    pub fn propose(id: u64, generation: u64, proposal: HostProposal) -> std::result::Result<(), HostProposeError> {
        let proposal = match proposal {
            HostProposal::Object(bytes) => UpdateProposal::Object(bytes),
            HostProposal::CallbackAbort => UpdateProposal::CallbackAbort,
        };
        game_data_api::game_data_update_propose(game_data_api::OperationHandle { id }, generation, &proposal).map_err(map_propose)
    }

    pub fn index_start(request: &HostIndexOperation, timeout_ms: u32) -> std::result::Result<u64, HostStartError> {
        use crate::bounded_index_bindings::builda::game_data::bounded_index_api as index;
        let operation = match request {
            HostIndexOperation::Put { ns, member_id, score, mutation_id, policy, mode } => index::IndexOperation::Put(index::IndexPut {
                ns: ns.clone(),
                member_id: member_id.clone(),
                score: score.clone(),
                mutation_id: mutation_id.clone(),
                policy: index::IndexPolicy {
                    keep: match policy.keep {
                        IndexKeep::Highest => index::IndexKeep::Highest,
                        IndexKeep::Lowest => index::IndexKeep::Lowest,
                    },
                    max_entries: policy.max_entries,
                    period: match policy.period {
                        IndexPeriod::Forever => index::IndexPeriod::Forever,
                        IndexPeriod::Day => index::IndexPeriod::Day,
                        IndexPeriod::Week => index::IndexPeriod::Week,
                        IndexPeriod::Month => index::IndexPeriod::Month,
                    },
                },
                mode: match mode {
                    HostIndexWriteMode::Replace => index::IndexWriteMode::Replace,
                    HostIndexWriteMode::Best => index::IndexWriteMode::Best,
                },
            }),
            HostIndexOperation::Clear { ns, mutation_id } => index::IndexOperation::Clear(index::IndexClear { ns: ns.clone(), mutation_id: mutation_id.clone() }),
            HostIndexOperation::Limits => index::IndexOperation::Limits,
        };
        index::index_start(&operation, timeout_ms).map(|handle| handle.id).map_err(map_start)
    }

    pub fn index_poll(id: u64) -> HostIndexPoll {
        use crate::bounded_index_bindings::builda::game_data::bounded_index_api as index;
        match index::index_poll(game_data_api::OperationHandle { id }) {
            index::IndexPollResult::Pending => HostIndexPoll::Pending,
            index::IndexPollResult::Expired => HostIndexPoll::Expired,
            index::IndexPollResult::Completed(index::IndexResult::Put(value)) => HostIndexPoll::Completed(HostIndexValue::Put {
                changed: value.changed,
                replayed: value.replayed,
                retained: value.retained,
                score: value.score,
                rank: value.rank,
                count: value.count,
                max_entries: value.max_entries,
                trimmed: value.trimmed,
                period_reset: value.period_reset,
                evicted: value.evicted,
                cutoff: value.cutoff,
            }),
            index::IndexPollResult::Completed(index::IndexResult::Clear(value)) => HostIndexPoll::Completed(HostIndexValue::Clear { removed: value.removed, replayed: value.replayed }),
            index::IndexPollResult::Completed(index::IndexResult::Limits(value)) => HostIndexPoll::Completed(HostIndexValue::Limits { max_entries_limit: value.max_entries_limit }),
            index::IndexPollResult::Failed(error) => HostIndexPoll::Failed(HostFailure {
                code: code_name(error.code),
                request_id: error.request_id,
                reason: error.reason,
                mutation_id: error.mutation_id,
                retry_after_ms: error.retry_after_ms,
                recovery_id: error.recovery.map(|handle| handle.id),
                // Placeholder: the driver replaces it with the kind of the slot.
                result_kind: ResultKind::SortedWrite,
                recovery_error: error.recovery_error.map(|RecoveryFailure { code, reason }| RecoveryError { code: code_name(code), reason }),
            }),
        }
    }

    pub fn to_operation(request: &HostOperation) -> std::result::Result<TypedOperation, ()> {
        Ok(match request {
            HostOperation::ObjectsGet { ns, key, fresh } => TypedOperation::ObjectsGet(ObjectGet { ns: ns.clone(), key: key.clone(), fresh: *fresh }),
            HostOperation::ObjectsGetMany { ns, keys, fresh } => TypedOperation::ObjectsGetMany(ObjectGetMany { ns: ns.clone(), keys: keys.clone(), fresh: *fresh }),
            HostOperation::ObjectsCreate { ns, key, value_json, mutation_id } => TypedOperation::ObjectsCreate(write(ns, key, value_json, mutation_id)),
            HostOperation::ObjectsSet { ns, key, value_json, mutation_id } => TypedOperation::ObjectsSet(write(ns, key, value_json, mutation_id)),
            HostOperation::ObjectsCompareExchange { ns, key, state_token, value_json, mutation_id } => TypedOperation::ObjectsCompareExchange(game_data_api::ObjectCompareExchange {
                ns: ns.clone(), key: key.clone(), state_token: state_token.clone(), value_json: value_json.clone(), mutation_id: mutation_id.clone(),
            }),
            HostOperation::ObjectsUpdate { ns, key, max_attempts } => TypedOperation::ObjectsUpdate(ObjectUpdate { ns: ns.clone(), key: key.clone(), max_attempts: *max_attempts }),
            HostOperation::ObjectsRemove { ns, key, mutation_id, expected_revision } => TypedOperation::ObjectsRemove(ObjectRemove {
                ns: ns.clone(), key: key.clone(), mutation_id: mutation_id.clone(), expected_revision: expected_revision.clone(),
            }),
            HostOperation::ObjectsListKeys { ns, prefix, limit, cursor } => TypedOperation::ObjectsListKeys(ObjectListKeys {
                ns: ns.clone(), prefix: prefix.clone(), limit: *limit, cursor: cursor.clone(),
            }),
            HostOperation::SortedSetScore { ns, member_id, score, mutation_id } => TypedOperation::SortedSetScore(SortedSetScore {
                ns: ns.clone(), member_id: member_id.clone(), score: score.clone(), mutation_id: mutation_id.clone(),
            }),
            HostOperation::SortedGetScore { ns, member_id } => TypedOperation::SortedGetScore(SortedGetScore { ns: ns.clone(), member_id: member_id.clone() }),
            HostOperation::SortedRemove { ns, member_id, mutation_id } => TypedOperation::SortedRemove(SortedRemoveMember {
                ns: ns.clone(), member_id: member_id.clone(), mutation_id: mutation_id.clone(),
            }),
            HostOperation::SortedRange { ns, order_descending, min_score, max_score, limit, cursor } => TypedOperation::SortedRange(SortedRange {
                ns: ns.clone(), order: order_of(*order_descending), min_score: min_score.clone(), max_score: max_score.clone(), limit: *limit, cursor: cursor.clone(),
            }),
            HostOperation::SortedRank { ns, member_id, order_descending } => TypedOperation::SortedRank(SortedRank {
                ns: ns.clone(), member_id: member_id.clone(), order: order_of(*order_descending),
            }),
            HostOperation::SortedCount { ns } => TypedOperation::SortedCount(SortedCount { ns: ns.clone() }),
            HostOperation::QueueEnqueue { ns, payload_json, mutation_id, message_ttl_ms } => TypedOperation::QueueEnqueue(QueueEnqueue {
                ns: ns.clone(), payload_json: payload_json.clone(), mutation_id: mutation_id.clone(), message_ttl_ms: *message_ttl_ms,
            }),
            HostOperation::QueueReceive { ns, mutation_id, limit, visibility_timeout_ms, wait_timeout_ms } => TypedOperation::QueueReceive(QueueReceive {
                ns: ns.clone(), mutation_id: mutation_id.clone(), limit: *limit, visibility_timeout_ms: *visibility_timeout_ms, wait_timeout_ms: *wait_timeout_ms,
            }),
            HostOperation::QueueAck { ns, receipt, mutation_id } => TypedOperation::QueueAck(QueueAck {
                ns: ns.clone(), receipt: receipt.clone(), mutation_id: mutation_id.clone(),
            }),
            HostOperation::CountersGet { ns, key } => TypedOperation::CountersGet(CounterGet { ns: ns.clone(), key: key.clone() }),
            HostOperation::CountersAdd { ns, key, delta, mutation_id, min, max } => TypedOperation::CountersAdd(CounterAdd {
                ns: ns.clone(), key: key.clone(), delta: delta.clone(), mutation_id: mutation_id.clone(), min: min.clone(), max: max.clone(),
            }),
            HostOperation::CountersCompareExchange { ns, key, state_token, value, mutation_id } => TypedOperation::CountersCompareExchange(CounterCompareExchange {
                ns: ns.clone(), key: key.clone(), state_token: state_token.clone(), value: value.clone(), mutation_id: mutation_id.clone(),
            }),
            HostOperation::CountersRemove { ns, key, mutation_id, expected_revision } => TypedOperation::CountersRemove(CounterRemove {
                ns: ns.clone(), key: key.clone(), mutation_id: mutation_id.clone(), expected_revision: expected_revision.clone(),
            }),
            HostOperation::Capabilities => TypedOperation::Capabilities,
        })
    }

    fn write(ns: &str, key: &str, value_json: &[u8], mutation_id: &Option<String>) -> ObjectWrite {
        ObjectWrite { ns: ns.to_string(), key: key.to_string(), value_json: value_json.to_vec(), mutation_id: mutation_id.clone() }
    }

    fn order_of(descending: Option<bool>) -> Option<SortOrder> {
        descending.map(|value| if value { SortOrder::Descending } else { SortOrder::Ascending })
    }

    fn map_start(error: StartError) -> HostStartError {
        match error {
            StartError::NotReady => HostStartError::NotReady,
            StartError::TooManyHandles => HostStartError::TooManyHandles,
            StartError::InvalidDeadline => HostStartError::InvalidDeadline,
            StartError::InvalidArgument => HostStartError::InvalidArgument,
            StartError::CapacityExceeded => HostStartError::CapacityExceeded,
            StartError::UnsupportedCapability => HostStartError::UnsupportedCapability,
            StartError::Busy => HostStartError::Busy,
            StartError::CallbackReentrancy => HostStartError::CallbackReentrancy,
            StartError::RecoveryExpired => HostStartError::RecoveryExpired,
        }
    }

    fn map_propose(error: ProposeError) -> HostProposeError {
        match error {
            ProposeError::StaleGeneration => HostProposeError::StaleGeneration,
            ProposeError::DuplicateGeneration => HostProposeError::DuplicateGeneration,
            ProposeError::InvalidProposal => HostProposeError::InvalidProposal,
            ProposeError::NotUpdate => HostProposeError::NotUpdate,
            ProposeError::HandleExpired => HostProposeError::HandleExpired,
            ProposeError::DeadlineExceeded => HostProposeError::DeadlineExceeded,
        }
    }

    fn from_found(found: ObjectFound) -> HostFound {
        match found {
            ObjectFound::Present(value) => HostFound::Present { value_json: value.value_json, revision: value.revision, state_token: value.state_token },
            ObjectFound::Absent(value) => HostFound::Absent { state_token: value.state_token },
        }
    }

    fn from_error(error: WitError) -> HostFailure {
        HostFailure {
            code: code_name(error.code),
            request_id: error.request_id,
            reason: error.reason,
            mutation_id: error.mutation_id,
            retry_after_ms: error.retry_after_ms,
            recovery_id: error.recovery.map(|handle| handle.id),
            result_kind: kind_of(error.result_kind),
            recovery_error: error.recovery_error.map(|RecoveryFailure { code, reason }| RecoveryError { code: code_name(code), reason }),
        }
    }

    fn from_result(value: TypedResult) -> HostValue {
        match value {
            TypedResult::ObjectRead(found) => HostValue::ObjectRead(from_found(found)),
            TypedResult::ObjectBatch(items) => HostValue::ObjectBatch(items.into_iter().map(from_batch).collect()),
            TypedResult::ObjectWrite(WitWrite { revision, changed, replayed }) => HostValue::ObjectWrite(WriteResult { revision, changed, replayed }),
            TypedResult::ObjectRemove(value) => HostValue::ObjectRemove(from_remove(value)),
            TypedResult::ObjectListKeys(value) => HostValue::ObjectListKeys { keys: value.keys, next_cursor: value.next_cursor },
            TypedResult::SortedWrite(value) => HostValue::SortedWrite { changed: value.changed, replayed: value.replayed },
            TypedResult::SortedScore(game_data_api::SortedScoreRead::Found(score)) => HostValue::SortedScore(Some(score)),
            TypedResult::SortedScore(game_data_api::SortedScoreRead::Missing) => HostValue::SortedScore(None),
            TypedResult::SortedRemove(value) => HostValue::SortedRemove { removed: value.removed, replayed: value.replayed },
            TypedResult::SortedPage(value) => HostValue::SortedPage {
                items: value.items.into_iter().map(|item| (item.member_id, item.score)).collect(),
                next_cursor: value.next_cursor,
            },
            TypedResult::SortedRank(game_data_api::SortedRankRead::Found(rank)) => HostValue::SortedRank(Some(rank)),
            TypedResult::SortedRank(game_data_api::SortedRankRead::Missing) => HostValue::SortedRank(None),
            TypedResult::SortedCount(value) => HostValue::SortedCount(value.count),
            TypedResult::QueueEnqueue(value) => HostValue::QueueEnqueue { message_id: value.message_id, expires_at: value.expires_at_unix_ms, replayed: value.replayed },
            TypedResult::QueueReceive(value) => HostValue::QueueReceive {
                replayed: value.replayed,
                messages: value.messages.into_iter().map(|message| HostQueueMessage {
                    message_id: message.message_id,
                    payload_json: message.payload_json,
                    receipt: message.receipt,
                    visible_until: message.visible_until_unix_ms,
                    expires_at: message.expires_at_unix_ms,
                }).collect(),
            },
            TypedResult::QueueAck(value) => HostValue::QueueAck { replayed: value.replayed },
            TypedResult::CounterRead(CounterRead::Present(CounterPresent { value, revision, state_token })) => {
                HostValue::CounterRead(HostCounter::Present { value, revision, state_token })
            }
            TypedResult::CounterRead(CounterRead::Absent(value)) => HostValue::CounterRead(HostCounter::Absent { state_token: value.state_token }),
            TypedResult::CounterWrite(value) => HostValue::CounterWrite {
                result: WriteResult { revision: value.revision, changed: value.changed, replayed: value.replayed },
                value: value.value,
            },
            TypedResult::CounterRemove(value) => HostValue::CounterRemove(from_remove(value)),
            TypedResult::Capabilities(CapabilitiesResult { api_major, capability_ids, limits }) => HostValue::Capabilities(Capabilities {
                api_major,
                capability_ids,
                limits: GameDataLimits {
                    ns_max_bytes: limits.ns_max_bytes,
                    key_max_bytes: limits.key_max_bytes,
                    member_max_bytes: limits.member_max_bytes,
                    object_json_max_bytes: limits.object_json_max_bytes,
                    object_max_depth: limits.object_max_depth,
                    batch_read_max: limits.batch_read_max,
                    batch_response_max_bytes: limits.batch_response_max_bytes,
                    page_default: limits.page_default,
                    page_max: limits.page_max,
                    queue_message_json_max_bytes: limits.queue_message_json_max_bytes,
                    receive_max: limits.receive_max,
                    message_ttl_default_ms: limits.message_ttl_default_ms,
                    message_ttl_max_ms: limits.message_ttl_max_ms,
                    visibility_default_ms: limits.visibility_default_ms,
                    visibility_max_ms: limits.visibility_max_ms,
                    wait_timeout_max_ms: limits.wait_timeout_max_ms,
                    cursor_ttl_ms: limits.cursor_ttl_ms,
                    idempotency_window_ms: limits.idempotency_window_ms,
                    transport_max_bytes: limits.transport_max_bytes,
                },
            }),
        }
    }

    fn from_batch(item: ObjectBatchItem) -> HostBatchItem {
        match item {
            ObjectBatchItem::Ok(value) => HostBatchItem::Ok { key: value.key, found: from_found(value.found) },
            ObjectBatchItem::Error(value) => HostBatchItem::Error {
                key: value.key,
                code: code_name(value.error.code),
                reason: value.error.reason,
                request_id: value.error.request_id,
            },
        }
    }

    fn from_remove(value: WitRemove) -> RemoveResult {
        RemoveResult { revision: value.revision, changed: value.changed, replayed: value.replayed, removed: value.removed }
    }

    fn kind_of(kind: WitKind) -> ResultKind {
        match kind {
            WitKind::ObjectRead => ResultKind::ObjectRead,
            WitKind::ObjectBatch => ResultKind::ObjectBatch,
            WitKind::ObjectWrite => ResultKind::ObjectWrite,
            WitKind::ObjectRemove => ResultKind::ObjectRemove,
            WitKind::ObjectListKeys => ResultKind::ObjectListKeys,
            WitKind::SortedWrite => ResultKind::SortedWrite,
            WitKind::SortedScore => ResultKind::SortedScore,
            WitKind::SortedPage => ResultKind::SortedPage,
            WitKind::SortedRank => ResultKind::SortedRank,
            WitKind::SortedCount => ResultKind::SortedCount,
            WitKind::SortedRemove => ResultKind::SortedRemove,
            WitKind::QueueEnqueue => ResultKind::QueueEnqueue,
            WitKind::QueueReceive => ResultKind::QueueReceive,
            WitKind::QueueAck => ResultKind::QueueAck,
            WitKind::CounterRead => ResultKind::CounterRead,
            WitKind::CounterWrite => ResultKind::CounterWrite,
            WitKind::CounterRemove => ResultKind::CounterRemove,
            WitKind::Capabilities => ResultKind::Capabilities,
        }
    }

    fn code_name(code: GameDataErrorCode) -> String {
        match code {
            GameDataErrorCode::InvalidArgument => "invalid-argument",
            GameDataErrorCode::Unauthorized => "unauthorized",
            GameDataErrorCode::Forbidden => "forbidden",
            GameDataErrorCode::Conflict => "conflict",
            GameDataErrorCode::RateLimited => "rate-limited",
            GameDataErrorCode::CapacityExceeded => "capacity-exceeded",
            GameDataErrorCode::StaleReceipt => "stale-receipt",
            GameDataErrorCode::InvalidCursor => "invalid-cursor",
            GameDataErrorCode::UnsupportedCapability => "unsupported-capability",
            GameDataErrorCode::Unavailable => "unavailable",
            GameDataErrorCode::OutcomeUnknown => "outcome-unknown",
            GameDataErrorCode::IdempotencyMismatch => "idempotency-mismatch",
            GameDataErrorCode::IdempotencyExpired => "idempotency-expired",
            GameDataErrorCode::Timeout => "timeout",
            GameDataErrorCode::Cancelled => "cancelled",
            GameDataErrorCode::OperationExpired => "operation-expired",
            GameDataErrorCode::RecoveryExpired => "recovery-expired",
            GameDataErrorCode::CallbackFailed => "callback-failed",
            GameDataErrorCode::Busy => "busy",
        }.into()
    }

}

#[cfg(test)]
mod tests {
    use std::pin::Pin;
    use std::sync::{Arc, Mutex};
    use std::task::{Context, Poll as TaskPoll, RawWaker, RawWakerVTable, Wake, Waker};

    static_assertions::assert_not_impl_any!(GameDataFuture<u64>: Send, Sync);

    use serde_json::{Map, Number, Value};

    use super::*;

    #[test]
    fn error_messages_explain_limits_without_misclassifying_unknown_writes() {
        for (reason, expected) in [
            ("game_write_limit", "per-game limit"),
            ("key_write_limit", "per-key limit"),
            ("circuit_open", "temporarily paused"),
            ("replica_busy", "temporarily busy"),
            ("quota_wait_too_long", "traffic than its current allowance"),
            ("quota_queue_full", "waiting for traffic allowance"),
            ("quota_deadline_short", "enough time left"),
            ("quota_replica_memory", "temporarily busy"),
            ("quota_shutdown", "temporarily unable"),
            ("attempt_budget_exhausted", "retry budget"),
        ] {
            let error = raw_error::<WriteResult>(ResultKind::ObjectWrite, "rate-limited", Some(reason), None);
            assert_eq!(error.code, "rate_limited");
            assert!(error.message().contains(expected));
            assert_eq!(error.to_string(), error.message());
        }
        assert!(game_data_error_message("forbidden", Some("game_data_blocked")).contains("stopped by the platform"));
        assert!(game_data_error_message("rate_limited", Some("future_limit")).contains("rate limited"));
        assert!(game_data_error_message("unexpected", None).contains("error code"));
        let unknown = game_data_error_message("outcome_unknown", Some("game_write_limit"));
        assert!(unknown.contains("unknown"));
        assert!(!unknown.contains("not executed"));
        let from_host = map_error::<WriteResult>(ResultKind::ObjectWrite, &RawError {
            code: "outcome-unknown".into(), request_id: "r".into(), reason: Some("key_write_limit".into()),
            mutation_id: None, retry_after_ms: Some(300), recovery_id: Some(91), result_kind: ResultKind::ObjectWrite,
            recovery_error: None,
        });
        assert_eq!(from_host.code, "outcome_unknown");
        assert_eq!(from_host.recovery_handle.unwrap().id(), 91);
    }
    use crate::async_runtime::CompletionBatch;
    use crate::{install_room_host, RoomChannel, RoomHost};

    fn noop_waker() -> Waker {
        const VT: RawWakerVTable = RawWakerVTable::new(
            |_| RawWaker::new(std::ptr::null(), &VT),
            |_| {},
            |_| {},
            |_| {},
        );
        unsafe { Waker::from_raw(RawWaker::new(std::ptr::null(), &VT)) }
    }

    fn drive_future<T: Decode>(mut future: GameDataFuture<T>) -> Result<T, GameDataError<T>> {
        let waker = noop_waker();
        let mut context = Context::from_waker(&waker);
        loop {
            match Pin::new(&mut future).poll(&mut context) {
                TaskPoll::Ready(result) => return result,
                TaskPoll::Pending => drive_game_data(),
            }
        }
    }

    fn assert_message_queue_disabled<T>(error: GameDataError<T>, mutation_id: Option<&str>) {
        assert_eq!(error.code, "unsupported_capability");
        assert_eq!(error.reason.as_deref(), Some("game_data_message_queue_disabled"));
        assert_eq!(error.mutation_id.as_deref(), mutation_id);
        assert!(error.recovery_handle.is_none());
    }

    fn operation_error<T>(poll: Poll<T>) -> GameDataError<T> {
        match poll {
            Poll::Done(Err(error)) => error,
            _ => panic!("expected terminal disabled error"),
        }
    }

    #[derive(Clone, Copy, PartialEq, Eq)]
    enum Scenario {
        FreshRead,
        Hold,
        Cap,
        Update,
        Unknown,
        RecoveryGone,
        PollPanic,
        DiscardProbe,
        Reenter,
        ResumeFault,
        ResumeReenter,
        Retain,
    }

    struct Script {
        scenario: Scenario,
        next: u64,
        polls: u32,
        starts: Vec<HostOperation>,
        proposes: Vec<u64>,
        resumes: Vec<u64>,
        releases: Vec<u64>,
        generation: u64,
        phase: &'static str,
    }

    struct ScriptHost {
        script: Mutex<Script>,
    }

    impl ScriptHost {
        fn set_phase(&self, phase: &'static str) {
            self.script.lock().expect("script").phase = phase;
        }

        fn new(scenario: Scenario) -> Arc<Self> {
            Arc::new(Self {
                script: Mutex::new(Script {
                    scenario,
                    next: 1,
                    polls: 0,
                    starts: Vec::new(),
                    proposes: Vec::new(),
                    resumes: Vec::new(),
                    releases: Vec::new(),
                    generation: 1,
                    phase: "read",
                }),
            })
        }
    }

    impl RoomHost for ScriptHost {
        fn log(&self, _: &str, _: &str) {}
        fn broadcast(&self, _: RoomChannel, _: &str, _: &[u8]) {}
        fn send(&self, _: RoomChannel, _: &str, _: &str, _: &[u8]) {}
        fn set_state(&self, _: &[u8]) {}
        fn patch_state(&self, _: &[u8]) {}
        fn lock_room(&self) {}
        fn release_room(&self) {}
        fn close_room(&self, _: &str) {}
        fn random_u64(&self) -> u64 { 0 }
        fn unix_time_millis(&self) -> i64 { 0 }
        fn game_data_host(&self) -> &dyn GameDataHost { self }
        fn async_runtime_poll(&self, _: u32) -> CompletionBatch {
            let fresh_test = self.script.lock().unwrap().scenario == Scenario::FreshRead;
            CompletionBatch { generation: if fresh_test { 1 } else { 0 }, rescan: false, events: vec![] }
        }
    }

    impl GameDataHost for ScriptHost {
        fn start(&self, request: &HostOperation, _: u32) -> Result<u64, HostStartError> {
            let mut script = self.script.lock().expect("script");
            script.starts.push(request.clone());
            let id = match script.scenario {
                Scenario::Update => 7,
                Scenario::ResumeReenter if matches!(request, HostOperation::ObjectsUpdate { .. }) => 1,
                Scenario::Unknown | Scenario::RecoveryGone | Scenario::ResumeFault | Scenario::ResumeReenter => 3,
                Scenario::Reenter if matches!(request, HostOperation::ObjectsUpdate { .. }) => 1,
                Scenario::Reenter => 2,
                _ => {
                    let id = script.next;
                    script.next += 1;
                    id
                }
            };
            Ok(id)
        }

        fn poll(&self, id: u64) -> HostPoll {
            let mut script = self.script.lock().expect("script");
            if script.scenario == Scenario::PollPanic {
                panic!("host poll failed");
            }
            script.polls += 1;
            match script.scenario {
                Scenario::Cap if script.polls <= 16 => HostPoll::Pending,
                Scenario::Cap => HostPoll::Completed(HostValue::SortedCount(0)),
                Scenario::Update if script.phase == "read" => HostPoll::NeedsTransform {
                    read_generation: script.generation,
                    read: HostFound::Present {
                        value_json: br#"{"n":1}"#.to_vec(),
                        revision: "r1".into(),
                        state_token: "t1".into(),
                    },
                },
                Scenario::Update => HostPoll::Completed(HostValue::ObjectWrite(WriteResult {
                    revision: "r2".into(),
                    changed: true,
                    replayed: false,
                })),
                Scenario::RecoveryGone if id == 3 && script.phase == "read" => HostPoll::Failed(HostFailure {
                    code: "outcome-unknown".into(),
                    request_id: "r".into(),
                    reason: None,
                    mutation_id: None,
                    retry_after_ms: None,
                    recovery_id: Some(91),
                    result_kind: ResultKind::ObjectWrite,
                    recovery_error: None,
                }),
                Scenario::RecoveryGone => HostPoll::Expired,
                Scenario::Unknown if id == 3 && script.phase == "read" => HostPoll::Failed(HostFailure {
                    code: "outcome-unknown".into(),
                    request_id: "r".into(),
                    reason: None,
                    mutation_id: Some("m1.5.bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb".into()),
                    retry_after_ms: None,
                    recovery_id: Some(91),
                    result_kind: ResultKind::ObjectWrite,
                    recovery_error: None,
                }),
                Scenario::Unknown => HostPoll::Failed(HostFailure {
                    code: "conflict".into(),
                    request_id: "r2".into(),
                    reason: None,
                    mutation_id: None,
                    retry_after_ms: None,
                    recovery_id: None,
                    result_kind: ResultKind::ObjectWrite,
                    recovery_error: None,
                }),
                Scenario::PollPanic => HostPoll::Pending,
                Scenario::DiscardProbe if id == 1 => HostPoll::Completed(HostValue::SortedCount(0)),
                Scenario::DiscardProbe => HostPoll::Pending,
                Scenario::Reenter => HostPoll::NeedsTransform {
                    read_generation: 1,
                    read: HostFound::Absent { state_token: "absent".into() },
                },
                Scenario::ResumeFault => HostPoll::Failed(HostFailure {
                    code: "outcome-unknown".into(),
                    request_id: "r".into(),
                    reason: None,
                    mutation_id: None,
                    retry_after_ms: None,
                    recovery_id: Some(91),
                    result_kind: ResultKind::ObjectWrite,
                    recovery_error: None,
                }),
                Scenario::ResumeReenter if id == 3 => HostPoll::Failed(HostFailure {
                    code: "outcome-unknown".into(),
                    request_id: "r".into(),
                    reason: None,
                    mutation_id: None,
                    retry_after_ms: None,
                    recovery_id: Some(91),
                    result_kind: ResultKind::ObjectWrite,
                    recovery_error: None,
                }),
                Scenario::ResumeReenter => HostPoll::NeedsTransform {
                    read_generation: 1,
                    read: HostFound::Present {
                        value_json: br#"{"n":1}"#.to_vec(),
                        revision: "r1".into(),
                        state_token: "t1".into(),
                    },
                },
                Scenario::Retain if script.phase == "expire" => HostPoll::Expired,
                Scenario::Retain => HostPoll::Completed(HostValue::SortedCount(7)),
                Scenario::Hold | Scenario::FreshRead => HostPoll::Pending,
            }
        }

        fn release(&self, id: u64) {
            self.script.lock().expect("script").releases.push(id);
        }
        fn resume(&self, recovery_id: u64, _: u32) -> Result<u64, HostStartError> {
            let phase = {
                let mut script = self.script.lock().expect("script");
                script.resumes.push(recovery_id);
                if script.scenario != Scenario::ResumeFault {
                    if script.scenario == Scenario::RecoveryGone {
                        return Err(HostStartError::RecoveryExpired);
                    }
                    script.phase = "conflict";
                    return Ok(4);
                }
                script.phase
            };
            if phase == "panic" {
                panic!("host resume failed");
            }
            if phase == "ok" {
                return Ok(4);
            }
            Err(match phase {
                "not-ready" => HostStartError::NotReady,
                "too-many-handles" => HostStartError::TooManyHandles,
                "invalid-deadline" => HostStartError::InvalidDeadline,
                "invalid-argument" => HostStartError::InvalidArgument,
                "capacity-exceeded" => HostStartError::CapacityExceeded,
                "unsupported-capability" => HostStartError::UnsupportedCapability,
                "callback-reentrancy" => HostStartError::CallbackReentrancy,
                _ => HostStartError::Busy,
            })
        }
        fn release_recovery(&self, _: u64) {}
        fn propose(&self, _: u64, generation: u64, _: HostProposal) -> Result<(), HostProposeError> {
            let mut script = self.script.lock().expect("script");
            script.proposes.push(generation);
            if script.scenario == Scenario::Update && generation == 1 {
                script.generation = 2;
            } else if script.scenario == Scenario::Update {
                script.phase = "done";
            }
            Ok(())
        }
    }

    fn install(scenario: Scenario) -> Arc<ScriptHost> {
        let host = ScriptHost::new(scenario);
        install_room_host(host.clone());
        discard_game_data_generation();
        host
    }

    #[test]
    fn object_read_options_reach_host_for_sync_and_async_without_changing_defaults() {
        let host = install(Scenario::FreshRead);
        let objects = GameData.objects("market");
        let keys = vec!["a".to_string(), "a".to_string()];
        let _get = objects.get("a", CallOptions { timeout_ms: Some(123) });
        let _many = objects.get_many(&keys, Default::default());
        let _get_async = objects.get_async("a", Default::default());
        let _many_async = objects.get_many_async(&keys, Default::default());
        for fresh in [false, true] {
            let options = ReadOptions { fresh, timeout_ms: Some(123) };
            let _get = objects.get_with_options("a", options);
            let _many = objects.get_many_with_options(&keys, options);
            let _get_async = objects.get_async_with_options("a", options);
            let _many_async = objects.get_many_async_with_options(&keys, options);
        }
        let script = host.script.lock().unwrap();
        assert_eq!(script.starts.len(), 12);
        for (i, request) in script.starts.iter().enumerate() {
            match request {
                HostOperation::ObjectsGet { ns, key, fresh } => {
                    assert_eq!(ns, "market"); assert_eq!(key, "a"); assert_eq!(*fresh, i >= 8);
                }
                HostOperation::ObjectsGetMany { ns, keys: actual, fresh } => {
                    assert_eq!(ns, "market"); assert_eq!(actual, &keys); assert_eq!(*fresh, i >= 8);
                }
                _ => panic!("unexpected operation"),
            }
        }
    }

    #[test]
    fn canonical_decimals_and_json_are_rejected_before_the_host() {
        let host = install(Scenario::Hold);
        assert!(parse_i64("9223372036854775808").is_none());
        assert!(parse_i64("-0").is_none());
        assert!(!valid_mutation_id("nope"));
        let rejected = GameData.sorted_index("board").set_score("m", i64::MAX, WriteOptions::default());
        assert!(matches!(rejected.poll(), Poll::Done(Err(error)) if error.code == "invalid_argument" && error.reason.as_deref() == Some("integer_overflow")));
        let mut object = Map::new();
        object.insert("b".into(), Value::from(1));
        object.insert("a".into(), Value::Number(Number::from_f64(-0.0).expect("zero")));
        let pending = GameData.objects("ns").set("k", &Value::Object(object), WriteOptions::default());
        assert!(matches!(pending.poll(), Poll::Pending));
        let starts = host.script.lock().expect("script").starts.clone();
        assert_eq!(starts.len(), 1);
        match &starts[0] {
            HostOperation::ObjectsSet { value_json, .. } => assert_eq!(value_json, br#"{"a":0,"b":1}"#),
            other => panic!("unexpected {other:?}"),
        }
        let bad_id = GameData.counters("world").add("visits", 1, None, None, WriteOptions {
            timeout_ms: None,
            mutation_id: Some("nope".into()),
        });
        assert!(matches!(bad_id.poll(), Poll::Done(Err(error)) if error.code == "invalid_argument"));
        assert_eq!(host.script.lock().expect("script").starts.len(), 1);
    }

    #[test]
    fn message_queue_is_terminally_disabled_before_validation_or_host_submission() {
        let host = install(Scenario::Hold);
        let options = |mutation_id: &str| WriteOptions {
            timeout_ms: Some(0),
            mutation_id: Some(mutation_id.into()),
        };

        assert_message_queue_disabled(
            operation_error(GameData.queue("").enqueue(&Value::Null, None, options("opaque-enqueue-id")).poll()),
            Some("opaque-enqueue-id"),
        );
        assert_message_queue_disabled(
            operation_error(GameData.queue("").receive(None, None, Some(u32::MAX), options("opaque-receive-id")).poll()),
            Some("opaque-receive-id"),
        );
        assert_message_queue_disabled(
            operation_error(GameData.queue("").ack("", options("opaque-ack-id")).poll()),
            Some("opaque-ack-id"),
        );
        assert_message_queue_disabled(
            drive_future(GameData.queue("").enqueue_async(&Value::Null, None, options("async-enqueue-id"))).unwrap_err(),
            Some("async-enqueue-id"),
        );
        assert_message_queue_disabled(
            drive_future(GameData.queue("").receive_async(None, None, Some(u32::MAX), options("async-receive-id"))).unwrap_err(),
            Some("async-receive-id"),
        );
        assert_message_queue_disabled(
            drive_future(GameData.queue("").ack_async("", options("async-ack-id"))).unwrap_err(),
            Some("async-ack-id"),
        );

        let recovery = RecoveryHandle::<(String, u64, bool)>::new(999, ResultKind::QueueEnqueue);
        assert_message_queue_disabled(operation_error(GameData.resume(&recovery, CallOptions::default()).poll()), None);
        assert_message_queue_disabled(drive_future(GameData.resume_async(&recovery, CallOptions::default())).unwrap_err(), None);
        assert!(host.script.lock().unwrap().starts.is_empty());
        assert!(host.script.lock().unwrap().resumes.is_empty());

        let capabilities = decode_success(
            ResultKind::Capabilities,
            HostValue::Capabilities(Capabilities {
                api_major: 1,
                capability_ids: vec!["objects_v1".into(), "queue_v1".into(), "counters_v1".into()],
                limits: GameDataLimits {
                    ns_max_bytes: 0,
                    key_max_bytes: 0,
                    member_max_bytes: 0,
                    object_json_max_bytes: 0,
                    object_max_depth: 0,
                    batch_read_max: 0,
                    batch_response_max_bytes: 0,
                    page_default: 0,
                    page_max: 0,
                    queue_message_json_max_bytes: 0,
                    receive_max: 0,
                    message_ttl_default_ms: 0,
                    message_ttl_max_ms: 0,
                    visibility_default_ms: 0,
                    visibility_max_ms: 0,
                    wait_timeout_max_ms: 0,
                    cursor_ttl_ms: 0,
                    idempotency_window_ms: 0,
                    transport_max_bytes: 0,
                },
            }),
        )
        .unwrap();
        assert!(matches!(capabilities, Success::Capabilities(value) if value.capability_ids == vec!["objects_v1", "counters_v1"]));

        let control = GameData.objects("ns").get("key", CallOptions::default());
        assert!(matches!(control.poll(), Poll::Pending));
        assert!(matches!(host.script.lock().unwrap().starts.as_slice(), [HostOperation::ObjectsGet { .. }]));
    }

    #[test]
    fn driver_caps_transitions_before_the_author_poll() {
        let host = install(Scenario::Cap);
        let ops: Vec<_> = (0..20).map(|_| GameData.sorted_index("ns").count(CallOptions::default())).collect();
        assert!(matches!(ops[0].poll(), Poll::Pending));
        assert_eq!(host.script.lock().expect("script").polls, 0);
        drive_game_data();
        assert_eq!(host.script.lock().expect("script").polls, 16);
        assert!(matches!(ops[16].poll(), Poll::Pending));
    }

    #[test]
    fn drive_caps_host_polls_with_retained_done_and_new_pending() {
        let host = install(Scenario::Cap);
        for _ in 0..8 {
            let operation = GameData.sorted_index("ns").count(CallOptions::default());
            loop {
                drive_game_data();
                if matches!(operation.poll(), Poll::Done(_)) {
                    break;
                }
            }
        }
        host.script.lock().expect("script").polls = 0;
        for _ in 0..12 {
            let _ = GameData.sorted_index("ns").count(CallOptions::default());
        }
        drive_game_data();
        assert!(host.script.lock().expect("script").polls <= 16);
    }

    #[test]
    fn update_conflict_uses_a_new_generation() {
        let host = install(Scenario::Update);
        let callbacks = Arc::new(Mutex::new(0u32));
        let seen = callbacks.clone();
        let operation = GameData.objects("ns").update("k", 8, CallOptions::default(), move |current| {
            *seen.lock().expect("callbacks") += 1;
            let n = match current {
                ObjectRead::Found { value, .. } => value.get("n").and_then(Value::as_i64).unwrap_or(0),
                ObjectRead::Missing { .. } => 0,
            };
            serde_json::json!({ "n": n + 1 })
        });
        assert!(matches!(operation.poll(), Poll::Pending));
        assert_eq!(*callbacks.lock().expect("callbacks"), 0);
        drive_game_data();
        drive_game_data();
        assert_eq!(*callbacks.lock().expect("callbacks"), 2);
        assert_eq!(host.script.lock().expect("script").proposes, vec![1, 2]);
        assert!(host.script.lock().expect("script").resumes.is_empty());
        drive_game_data();
        assert!(matches!(operation.poll(), Poll::Done(Ok(result)) if result.revision == "r2"));
    }

    #[test]
    fn unknown_recovery_keeps_the_same_id_and_resume_conflict_skips_update() {
        let host = install(Scenario::Unknown);
        let operation = GameData.objects("ns").set("k", &serde_json::json!({"ok": true}), WriteOptions::default());
        drive_game_data();
        let Poll::Done(Err(error)) = operation.poll() else { panic!("expected unknown") };
        assert_eq!(error.code, "outcome_unknown");
        assert_eq!(error.mutation_id.as_deref(), Some("m1.5.bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"));
        let handle = error.recovery_handle.expect("recovery");
        assert_eq!(handle.id(), 91);
        let resumed = GameData.resume(&handle, CallOptions::default());
        drive_game_data();
        let Poll::Done(Err(error)) = resumed.poll() else { panic!("expected conflict") };
        assert_eq!(error.code, "conflict");
        assert_eq!(host.script.lock().expect("script").resumes, vec![91]);
        assert!(host.script.lock().expect("script").proposes.is_empty());
        let reused = GameData.resume(&handle, CallOptions::default());
        let Poll::Done(Err(error)) = reused.poll() else { panic!("expected local reuse") };
        assert_eq!(error.code, "outcome_unknown");
        assert!(error.recovery_handle.is_none());
        assert_eq!(error.recovery_error.as_ref().map(|failure| failure.code.as_str()), Some("recovery_expired"));
        assert_eq!(host.script.lock().expect("script").resumes, vec![91]);
    }

    #[test]
    fn expired_recovery_material_stays_unknown() {
        let host = install(Scenario::RecoveryGone);
        let operation = GameData.objects("ns").set("k", &serde_json::json!({"ok": true}), WriteOptions::default());
        drive_game_data();
        let Poll::Done(Err(error)) = operation.poll() else { panic!("expected unknown") };
        let handle = error.recovery_handle.expect("recovery");
        let resumed = GameData.resume(&handle, CallOptions::default());
        let Poll::Done(Err(error)) = resumed.poll() else { panic!("expected unknown expiry") };
        assert_eq!(error.code, "outcome_unknown");
        assert!(error.recovery_handle.is_none());
        assert_eq!(error.recovery_error.as_ref().map(|failure| failure.code.as_str()), Some("recovery_expired"));
        assert_eq!(host.script.lock().expect("script").resumes, vec![91]);
        let again = GameData.resume(&handle, CallOptions::default());
        let Poll::Done(Err(error)) = again.poll() else { panic!("expected local reuse") };
        assert_eq!(error.code, "outcome_unknown");
        assert!(error.recovery_handle.is_none());
        assert_eq!(error.recovery_error.as_ref().map(|failure| failure.code.as_str()), Some("recovery_expired"));
        assert_eq!(host.script.lock().expect("script").resumes, vec![91]);
    }

    #[test]
    fn thrown_poll_keeps_a_sent_write_unknown() {
        let _host = install(Scenario::PollPanic);
        let write = GameData.objects("ns").set("k", &serde_json::json!({"ok": true}), WriteOptions::default());
        let read = GameData.objects("ns").get("k", CallOptions::default());
        drive_game_data();
        let Poll::Done(Err(error)) = write.poll() else { panic!("expected unknown") };
        assert_eq!(error.code, "outcome_unknown");
        assert!(error.recovery_handle.is_none());
        let Poll::Done(Err(error)) = read.poll() else { panic!("expected unavailable") };
        assert_eq!(error.code, "unavailable");
    }

    #[test]
    fn discard_expires_held_operations_and_allows_a_new_start() {
        let host = install(Scenario::DiscardProbe);
        let done = GameData.sorted_index("ns").count(CallOptions::default());
        let pending = GameData.sorted_index("ns").count(CallOptions::default());
        drive_game_data();
        assert!(matches!(done.poll(), Poll::Done(Ok(0))));
        assert!(matches!(pending.poll(), Poll::Pending));
        discard_game_data_generation();
        assert!(matches!(done.poll(), Poll::Expired));
        assert!(matches!(pending.poll(), Poll::Expired));
        let mut releases = host.script.lock().expect("script").releases.clone();
        releases.sort_unstable();
        assert_eq!(releases, vec![1, 2]);
        let again = GameData.sorted_index("ns").count(CallOptions::default());
        assert!(matches!(again.poll(), Poll::Pending));
    }

    #[test]
    fn update_callback_cannot_start_another_game_data_call() {
        let _host = install(Scenario::Reenter);
        let nested = Arc::new(Mutex::new(None));
        let slot = nested.clone();
        let operation = GameData.objects("ns").update("k", 1, CallOptions::default(), move |_| {
            let started = GameData.counters("ns").get("n", CallOptions::default());
            if let Poll::Done(Err(error)) = started.poll() {
                *slot.lock().expect("nested") = Some((error.code, error.reason));
            }
            serde_json::json!({ "ok": true })
        });
        drive_game_data();
        let seen = nested.lock().expect("nested").clone();
        assert_eq!(seen.as_ref().map(|(code, _)| code.as_str()), Some("busy"));
        assert_eq!(seen.as_ref().and_then(|(_, reason)| reason.as_deref()), Some("callback_reentrancy"));
        assert!(matches!(operation.poll(), Poll::Pending));
    }

    #[test]
    fn resume_failures_stay_unknown_and_keep_a_live_handle() {
        let host = install(Scenario::ResumeFault);
        let operation = GameData.objects("ns").set("k", &serde_json::json!({"ok": true}), WriteOptions::default());
        drive_game_data();
        let Poll::Done(Err(error)) = operation.poll() else { panic!("expected unknown") };
        let handle = error.recovery_handle.expect("recovery");
        let invalid = GameData.resume(&handle, CallOptions { timeout_ms: Some(0) });
        let Poll::Done(Err(error)) = invalid.poll() else { panic!("expected unknown deadline") };
        assert_eq!(error.code, "outcome_unknown");
        assert_eq!(error.recovery_handle.as_ref().map(RecoveryHandle::id), Some(91));
        assert_eq!(error.recovery_error.as_ref().map(|failure| failure.code.as_str()), Some("invalid_argument"));
        assert_eq!(error.recovery_error.as_ref().and_then(|failure| failure.reason.as_deref()), Some("invalid_deadline"));
        assert!(host.script.lock().expect("script").resumes.is_empty());

        let cases = [
            ("not-ready", "unavailable", Some("not_ready")),
            ("too-many-handles", "capacity_exceeded", Some("too_many_handles")),
            ("invalid-deadline", "invalid_argument", Some("invalid_deadline")),
            ("invalid-argument", "invalid_argument", None),
            ("capacity-exceeded", "capacity_exceeded", None),
            ("unsupported-capability", "unsupported_capability", None),
            ("busy", "busy", None),
            ("callback-reentrancy", "busy", Some("callback_reentrancy")),
            ("panic", "unavailable", Some("host_threw")),
        ];
        for (phase, code, reason) in cases {
            host.set_phase(phase);
            let failed = GameData.resume(&handle, CallOptions::default());
            let Poll::Done(Err(error)) = failed.poll() else { panic!("expected unknown {phase}") };
            assert_eq!(error.code, "outcome_unknown", "{phase}");
            assert_eq!(error.recovery_handle.as_ref().map(RecoveryHandle::id), Some(91), "{phase}");
            assert_eq!(error.recovery_error.as_ref().map(|failure| failure.code.as_str()), Some(code), "{phase}");
            assert_eq!(error.recovery_error.as_ref().and_then(|failure| failure.reason.as_deref()), reason, "{phase}");
        }
        host.set_phase("ok");
        let resumed = GameData.resume(&handle, CallOptions::default());
        assert!(matches!(resumed.poll(), Poll::Pending));
        assert!(host.script.lock().expect("script").resumes.ends_with(&[91]));
    }

    #[test]
    fn resume_during_update_keeps_the_same_handle() {
        let host = install(Scenario::ResumeReenter);
        let operation = GameData.objects("ns").set("k", &serde_json::json!({"ok": true}), WriteOptions::default());
        drive_game_data();
        let Poll::Done(Err(error)) = operation.poll() else { panic!("expected unknown") };
        let handle = error.recovery_handle.expect("recovery");
        let nested = Arc::new(Mutex::new(None));
        let slot = nested.clone();
        let saved = handle.clone();
        let _update = GameData.objects("ns").update("k", 1, CallOptions::default(), move |_| {
            let resumed = GameData.resume(&saved, CallOptions::default());
            if let Poll::Done(Err(error)) = resumed.poll() {
                *slot.lock().expect("nested") = Some((
                    error.code,
                    error.recovery_error.map(|failure| (failure.code, failure.reason)),
                    error.recovery_handle.map(|item| item.id()),
                ));
            }
            serde_json::json!({ "n": 2 })
        });
        drive_game_data();
        let seen = nested.lock().expect("nested").clone();
        assert_eq!(seen.as_ref().map(|(code, _, _)| code.as_str()), Some("outcome_unknown"));
        assert_eq!(
            seen.as_ref().and_then(|(_, recovery, _)| recovery.as_ref().map(|(code, reason)| (code.as_str(), reason.as_deref()))),
            Some(("busy", Some("callback_reentrancy")))
        );
        assert_eq!(seen.as_ref().and_then(|(_, _, id)| *id), Some(91));
        assert!(host.script.lock().expect("script").resumes.is_empty());
        let resumed = GameData.resume(&handle, CallOptions::default());
        assert!(matches!(resumed.poll(), Poll::Pending));
        assert_eq!(host.script.lock().expect("script").resumes, vec![91]);
    }

    #[test]
    fn retained_result_expires_only_when_the_host_drops_it() {
        let host = install(Scenario::Retain);
        let operation = GameData.sorted_index("ns").count(CallOptions::default());
        let local = GameData.sorted_index("board").set_score("m", i64::MAX, WriteOptions::default());
        drive_game_data();
        assert!(matches!(operation.poll(), Poll::Done(Ok(7))));
        assert!(matches!(local.poll(), Poll::Done(Err(error)) if error.code == "invalid_argument"));
        let polls = host.script.lock().expect("script").polls;
        drive_game_data();
        assert!(matches!(operation.poll(), Poll::Done(Ok(7))));
        assert!(host.script.lock().expect("script").polls > polls);
        assert!(matches!(local.poll(), Poll::Done(Err(error)) if error.code == "invalid_argument"));
        host.set_phase("expire");
        drive_game_data();
        assert!(matches!(operation.poll(), Poll::Expired));
        assert!(matches!(local.poll(), Poll::Done(Err(error)) if error.code == "invalid_argument"));
    }

    #[test]
    fn eight_notified_updates_finish_with_callback_budget_per_tick() {
        use crate::async_runtime::{Completion, CompletionBatch, SOURCE_GAME_DATA};
        use std::collections::{HashMap, HashSet, VecDeque};

        struct UpdateHost {
            next: Mutex<u64>,
            phases: Mutex<HashMap<u64, &'static str>>,
            notified: Mutex<HashSet<u64>>,
            async_events: Mutex<VecDeque<Completion>>,
        }

        impl RoomHost for UpdateHost {
            fn log(&self, _: &str, _: &str) {}
            fn broadcast(&self, _: RoomChannel, _: &str, _: &[u8]) {}
            fn send(&self, _: RoomChannel, _: &str, _: &str, _: &[u8]) {}
            fn set_state(&self, _: &[u8]) {}
            fn patch_state(&self, _: &[u8]) {}
            fn lock_room(&self) {}
            fn release_room(&self) {}
            fn close_room(&self, _: &str) {}
            fn random_u64(&self) -> u64 { 0 }
            fn unix_time_millis(&self) -> i64 { 0 }
            fn game_data_host(&self) -> &dyn GameDataHost { self }
            fn async_runtime_poll(&self, limit: u32) -> CompletionBatch {
                let capped = limit.min(16);
                let mut events = self.async_events.lock().expect("events");
                let take = events.len().min(capped as usize);
                let drained = events.drain(0..take).collect();
                CompletionBatch { generation: 1, rescan: false, events: drained }
            }
        }

        impl GameDataHost for UpdateHost {
            fn start(&self, request: &HostOperation, _: u32) -> Result<u64, HostStartError> {
                let id = {
                    let mut next = self.next.lock().expect("next");
                    let id = *next;
                    *next += 1;
                    id
                };
                self.phases.lock().expect("phases").insert(id, "transform");
                let _ = request;
                Ok(id)
            }

            fn poll(&self, id: u64) -> HostPoll {
                if self.phases.lock().expect("phases").get(&id) == Some(&"complete") {
                    return HostPoll::Completed(HostValue::ObjectWrite(WriteResult {
                        revision: "r1".into(),
                        changed: true,
                        replayed: false,
                    }));
                }
                let mut notified = self.notified.lock().expect("notified");
                if !notified.contains(&id) {
                    notified.insert(id);
                    self.async_events.lock().expect("events").push_back(Completion {
                        source: SOURCE_GAME_DATA,
                        operation_id: id,
                    });
                }
                HostPoll::NeedsTransform {
                    read_generation: 1,
                    read: HostFound::Present {
                        value_json: br#"{}"#.to_vec(),
                        revision: "r0".into(),
                        state_token: "t0".into(),
                    },
                }
            }

            fn release(&self, _: u64) {}
            fn resume(&self, _: u64, _: u32) -> Result<u64, HostStartError> { Err(HostStartError::UnsupportedCapability) }
            fn release_recovery(&self, _: u64) {}
            fn propose(&self, id: u64, _: u64, _: HostProposal) -> Result<(), HostProposeError> {
                self.phases.lock().expect("phases").insert(id, "complete");
                Ok(())
            }
        }

        let host = Arc::new(UpdateHost {
            next: Mutex::new(1),
            phases: Mutex::new(HashMap::new()),
            notified: Mutex::new(HashSet::new()),
            async_events: Mutex::new(VecDeque::new()),
        });
        crate::install_room_host(host.clone());
        discard_game_data_generation();
        assert!(crate::async_runtime::admit_async_runtime());
        let mut operations = Vec::new();
        for index in 0..8 {
            operations.push(GameData.objects("ns").update(
                &format!("k{index}"),
                8,
                CallOptions::default(),
                move |_| serde_json::json!({ "n": index }),
            ));
        }
        for _ in 0..24 {
            drive_game_data();
            if operations.iter().all(|operation| matches!(operation.poll(), Poll::Done(Ok(_)))) {
                break;
            }
        }
        assert!(operations.iter().all(|operation| matches!(operation.poll(), Poll::Done(Ok(_)))));
        assert_eq!(host.notified.lock().expect("notified").len(), 8);
    }

    #[test]
    fn wake_async_waiter_does_not_hold_driver_borrow() {
        use crate::async_runtime::{Completion, SOURCE_GAME_DATA};
        use std::collections::VecDeque;

        struct WakeHost {
            events: Mutex<VecDeque<Completion>>,
        }
        impl RoomHost for WakeHost {
            fn log(&self, _: &str, _: &str) {}
            fn broadcast(&self, _: RoomChannel, _: &str, _: &[u8]) {}
            fn send(&self, _: RoomChannel, _: &str, _: &str, _: &[u8]) {}
            fn set_state(&self, _: &[u8]) {}
            fn patch_state(&self, _: &[u8]) {}
            fn lock_room(&self) {}
            fn release_room(&self) {}
            fn close_room(&self, _: &str) {}
            fn random_u64(&self) -> u64 { 0 }
            fn unix_time_millis(&self) -> i64 { 0 }
            fn game_data_host(&self) -> &dyn GameDataHost { self }
            fn async_runtime_poll(&self, limit: u32) -> CompletionBatch {
                let capped = limit.min(16);
                let mut events = self.events.lock().expect("events");
                let take = events.len().min(capped as usize);
                let drained = events.drain(0..take).collect();
                CompletionBatch { generation: 1, rescan: false, events: drained }
            }
        }
        impl GameDataHost for WakeHost {
            fn start(&self, _: &HostOperation, _: u32) -> Result<u64, HostStartError> {
                self.events.lock().expect("events").push_back(Completion {
                    source: SOURCE_GAME_DATA,
                    operation_id: 1,
                });
                Ok(1)
            }
            fn poll(&self, _: u64) -> HostPoll {
                HostPoll::Completed(HostValue::SortedCount(3))
            }
            fn release(&self, _: u64) {}
            fn resume(&self, _: u64, _: u32) -> Result<u64, HostStartError> {
                Err(HostStartError::UnsupportedCapability)
            }
            fn release_recovery(&self, _: u64) {}
            fn propose(&self, _: u64, _: u64, _: HostProposal) -> Result<(), HostProposeError> {
                Err(HostProposeError::NotUpdate)
            }
        }
        struct ReenterWake(Arc<std::sync::atomic::AtomicU32>);
        impl Wake for ReenterWake {
            fn wake(self: Arc<Self>) {
                self.0.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                let _ = has_slot(1);
            }

            fn wake_by_ref(self: &Arc<Self>) {
                self.0.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                let _ = has_slot(1);
            }
        }
        crate::install_room_host(Arc::new(WakeHost {
            events: Mutex::new(VecDeque::new()),
        }));
        discard_game_data_generation();
        let counter = Arc::new(std::sync::atomic::AtomicU32::new(0));
        let waker = Waker::from(Arc::new(ReenterWake(counter.clone())));
        let mut context = Context::from_waker(&waker);
        let mut future = GameData.sorted_index("ns").count_async(CallOptions::default());
        assert!(matches!(
            Pin::new(&mut future).poll(&mut context),
            TaskPoll::Pending
        ));
        drive_game_data();
        assert_eq!(counter.load(std::sync::atomic::Ordering::Relaxed), 1);
        assert!(matches!(
            Pin::new(&mut future).poll(&mut context),
            TaskPoll::Ready(Ok(3))
        ));
    }

    #[test]
    fn sequential_async_futures_release_host_handles() {
        use crate::async_runtime::{Completion, SOURCE_GAME_DATA};
        use std::collections::VecDeque;

        struct CountHost {
            next: Mutex<u64>,
            live: Mutex<i32>,
            peak: Mutex<i32>,
            events: Mutex<VecDeque<Completion>>,
        }
        impl RoomHost for CountHost {
            fn log(&self, _: &str, _: &str) {}
            fn broadcast(&self, _: RoomChannel, _: &str, _: &[u8]) {}
            fn send(&self, _: RoomChannel, _: &str, _: &str, _: &[u8]) {}
            fn set_state(&self, _: &[u8]) {}
            fn patch_state(&self, _: &[u8]) {}
            fn lock_room(&self) {}
            fn release_room(&self) {}
            fn close_room(&self, _: &str) {}
            fn random_u64(&self) -> u64 { 0 }
            fn unix_time_millis(&self) -> i64 { 0 }
            fn game_data_host(&self) -> &dyn GameDataHost { self }
            fn async_runtime_poll(&self, limit: u32) -> CompletionBatch {
                let capped = limit.min(16);
                let mut events = self.events.lock().expect("events");
                let take = events.len().min(capped as usize);
                let drained = events.drain(0..take).collect();
                CompletionBatch { generation: 1, rescan: false, events: drained }
            }
        }
        impl GameDataHost for CountHost {
            fn start(&self, _: &HostOperation, _: u32) -> Result<u64, HostStartError> {
                let id = {
                    let mut next = self.next.lock().expect("next");
                    let id = *next;
                    *next += 1;
                    id
                };
                *self.live.lock().expect("live") += 1;
                let live = *self.live.lock().expect("live");
                let mut peak = self.peak.lock().expect("peak");
                *peak = (*peak).max(live);
                self.events.lock().expect("events").push_back(Completion {
                    source: SOURCE_GAME_DATA,
                    operation_id: id,
                });
                Ok(id)
            }
            fn poll(&self, _: u64) -> HostPoll {
                HostPoll::Completed(HostValue::SortedCount(1))
            }
            fn release(&self, _: u64) {
                *self.live.lock().expect("live") -= 1;
            }
            fn resume(&self, _: u64, _: u32) -> Result<u64, HostStartError> { Err(HostStartError::UnsupportedCapability) }
            fn release_recovery(&self, _: u64) {}
            fn propose(&self, _: u64, _: u64, _: HostProposal) -> Result<(), HostProposeError> { Err(HostProposeError::NotUpdate) }
        }
        let host = Arc::new(CountHost {
            next: Mutex::new(1),
            live: Mutex::new(0),
            peak: Mutex::new(0),
            events: Mutex::new(VecDeque::new()),
        });
        crate::install_room_host(host.clone());
        discard_game_data_generation();
        for _ in 0..100 {
            let future = GameData.sorted_index("ns").count_async(CallOptions::default());
            drive_game_data();
            assert_eq!(drive_future(future).expect("count"), 1);
        }
        assert!(*host.peak.lock().expect("peak") <= 64);
    }

    #[test]
    fn dropped_pending_async_future_releases_host_handle() {
        struct DropHost {
            live: Mutex<i32>,
        }
        impl RoomHost for DropHost {
            fn log(&self, _: &str, _: &str) {}
            fn broadcast(&self, _: RoomChannel, _: &str, _: &[u8]) {}
            fn send(&self, _: RoomChannel, _: &str, _: &str, _: &[u8]) {}
            fn set_state(&self, _: &[u8]) {}
            fn patch_state(&self, _: &[u8]) {}
            fn lock_room(&self) {}
            fn release_room(&self) {}
            fn close_room(&self, _: &str) {}
            fn random_u64(&self) -> u64 { 0 }
            fn unix_time_millis(&self) -> i64 { 0 }
            fn game_data_host(&self) -> &dyn GameDataHost { self }
            fn async_runtime_poll(&self, _: u32) -> CompletionBatch {
                CompletionBatch { generation: 1, rescan: false, events: vec![] }
            }
        }
        impl GameDataHost for DropHost {
            fn start(&self, _: &HostOperation, _: u32) -> Result<u64, HostStartError> {
                *self.live.lock().expect("live") += 1;
                Ok(9)
            }
            fn poll(&self, _: u64) -> HostPoll { HostPoll::Pending }
            fn release(&self, _: u64) {
                *self.live.lock().expect("live") -= 1;
            }
            fn resume(&self, _: u64, _: u32) -> Result<u64, HostStartError> { Err(HostStartError::UnsupportedCapability) }
            fn release_recovery(&self, _: u64) {}
            fn propose(&self, _: u64, _: u64, _: HostProposal) -> Result<(), HostProposeError> { Err(HostProposeError::NotUpdate) }
        }
        let host = Arc::new(DropHost { live: Mutex::new(0) });
        crate::install_room_host(host.clone());
        discard_game_data_generation();
        {
            let _future = GameData.sorted_index("ns").count_async(CallOptions::default());
        }
        assert_eq!(*host.live.lock().expect("live"), 0);
    }

    #[test]
    fn legacy_host_keeps_sync_game_data_without_async_runtime_admission() {
        let host = install(Scenario::Cap);
        discard_game_data_generation();
        assert!(!crate::async_runtime::is_async_runtime_supported());
        let operation = GameData.capabilities(CallOptions::default());
        assert!(matches!(operation.poll(), Poll::Pending));
        let starts = host.script.lock().expect("script").starts.len();
        assert_eq!(starts, 1);
        assert!(!crate::spawn_local(async {}));
        assert_eq!(host.script.lock().expect("script").starts.len(), starts);
        assert!(matches!(
            block_async_start::<Capabilities>(ResultKind::Capabilities)
                .expect("blocked")
                .poll(),
            Poll::Done(Err(_))
        ));
        assert_eq!(host.script.lock().expect("script").starts.len(), starts);
    }
}

#[cfg(test)]
mod bounded_index_tests {
    use std::sync::{Arc, Mutex};

    use super::*;
    use crate::{install_room_host, RoomChannel, RoomHost};

    #[derive(Default)]
    struct Calls {
        next: u64,
        data_starts: Vec<HostOperation>,
        index_starts: Vec<HostIndexOperation>,
        data_polls: Vec<u64>,
        index_polls: Vec<u64>,
        resumes: Vec<u64>,
        /// Scripted terminal result per index handle.
        index_results: Vec<(u64, HostIndexPoll)>,
    }

    /// Host with the bounded index capability.
    #[derive(Default)]
    struct IndexHost {
        calls: Mutex<Calls>,
    }

    /// Host written before the capability existed: only the required methods.
    #[derive(Default)]
    struct LegacyHost {
        calls: Mutex<Calls>,
    }

    macro_rules! room_host {
        ($ty:ty) => {
            impl RoomHost for $ty {
                fn log(&self, _: &str, _: &str) {}
                fn broadcast(&self, _: RoomChannel, _: &str, _: &[u8]) {}
                fn send(&self, _: RoomChannel, _: &str, _: &str, _: &[u8]) {}
                fn set_state(&self, _: &[u8]) {}
                fn patch_state(&self, _: &[u8]) {}
                fn lock_room(&self) {}
                fn release_room(&self) {}
                fn close_room(&self, _: &str) {}
                fn random_u64(&self) -> u64 { 0 }
                fn unix_time_millis(&self) -> i64 { 0 }
                fn game_data_host(&self) -> &dyn GameDataHost { self }
            }
        };
    }
    room_host!(IndexHost);
    room_host!(LegacyHost);

    fn data_start(calls: &Mutex<Calls>, request: &HostOperation) -> u64 {
        let mut calls = calls.lock().expect("calls");
        calls.data_starts.push(request.clone());
        calls.next += 1;
        calls.next
    }

    fn data_poll(calls: &Mutex<Calls>, id: u64) -> HostPoll {
        calls.lock().expect("calls").data_polls.push(id);
        HostPoll::Completed(HostValue::SortedCount(0))
    }

    impl GameDataHost for LegacyHost {
        fn start(&self, request: &HostOperation, _: u32) -> Result<u64, HostStartError> { Ok(data_start(&self.calls, request)) }
        fn poll(&self, id: u64) -> HostPoll { data_poll(&self.calls, id) }
        fn release(&self, _: u64) {}
        fn resume(&self, _: u64, _: u32) -> Result<u64, HostStartError> { Err(HostStartError::RecoveryExpired) }
        fn release_recovery(&self, _: u64) {}
        fn propose(&self, _: u64, _: u64, _: HostProposal) -> Result<(), HostProposeError> { Err(HostProposeError::NotUpdate) }
    }

    impl GameDataHost for IndexHost {
        fn start(&self, request: &HostOperation, _: u32) -> Result<u64, HostStartError> { Ok(data_start(&self.calls, request)) }
        fn poll(&self, id: u64) -> HostPoll { data_poll(&self.calls, id) }
        fn release(&self, _: u64) {}
        fn resume(&self, recovery_id: u64, _: u32) -> Result<u64, HostStartError> {
            let mut calls = self.calls.lock().expect("calls");
            calls.resumes.push(recovery_id);
            calls.next += 1;
            Ok(calls.next)
        }
        fn release_recovery(&self, _: u64) {}
        fn propose(&self, _: u64, _: u64, _: HostProposal) -> Result<(), HostProposeError> { Err(HostProposeError::NotUpdate) }
        fn index_start(&self, request: &HostIndexOperation, _: u32) -> Result<u64, HostStartError> {
            let mut calls = self.calls.lock().expect("calls");
            calls.index_starts.push(request.clone());
            calls.next += 1;
            Ok(calls.next)
        }
        fn index_poll(&self, id: u64) -> HostIndexPoll {
            let mut calls = self.calls.lock().expect("calls");
            calls.index_polls.push(id);
            calls.index_results.iter().find(|(handle, _)| *handle == id).map(|(_, result)| result.clone()).unwrap_or(HostIndexPoll::Pending)
        }
    }

    fn install_index() -> Arc<IndexHost> {
        let host = Arc::new(IndexHost::default());
        install_room_host(host.clone());
        discard_game_data_generation();
        host
    }

    fn weekly() -> IndexPolicy {
        IndexPolicy { keep: IndexKeep::Highest, max_entries: 100, period: IndexPeriod::Week }
    }

    fn put_value(retained: bool, rank: u64) -> HostIndexPoll {
        HostIndexPoll::Completed(HostIndexValue::Put {
            changed: retained, replayed: false, retained, score: if retained { "42".into() } else { "0".into() },
            rank, count: 100, max_entries: 100, trimmed: u32::from(retained), period_reset: false,
            evicted: if retained { vec!["zed".into()] } else { Vec::new() }, cutoff: Some("5".into()),
        })
    }

    #[test]
    fn submit_and_set_score_reach_the_index_interface_and_return_named_results() {
        let host = install_index();
        host.calls.lock().expect("calls").index_results = vec![(1, put_value(true, 3)), (2, put_value(false, 0))];
        let board = GameData.bounded_index("weekly", weekly());
        let best = board.submit("alice", 42, WriteOptions::default());
        let replaced = board.set_score("bob", 7, WriteOptions::default());
        drive_game_data();
        let Poll::Done(Ok(best)) = best.poll() else { panic!("submit did not complete") };
        assert_eq!((best.retained, best.changed, best.score, best.rank, best.count, best.max_entries, best.trimmed, best.period_reset), (true, true, 42, 3, 100, 100, 1, false));
        assert_eq!((best.evicted.clone(), best.cutoff), (vec!["zed".to_string()], Some(5)));
        let Poll::Done(Ok(replaced)) = replaced.poll() else { panic!("set_score did not complete") };
        assert_eq!((replaced.retained, replaced.rank, replaced.score), (false, 0, 0));
        let calls = host.calls.lock().expect("calls");
        assert_eq!(calls.index_starts, vec![
            HostIndexOperation::Put { ns: "weekly".into(), member_id: "alice".into(), score: "42".into(), mutation_id: None, policy: weekly(), mode: HostIndexWriteMode::Best },
            HostIndexOperation::Put { ns: "weekly".into(), member_id: "bob".into(), score: "7".into(), mutation_id: None, policy: weekly(), mode: HostIndexWriteMode::Replace },
        ]);
        assert!(calls.data_starts.is_empty(), "a bounded write must never fall back to the legacy set-score operation");
        assert!(calls.data_polls.is_empty(), "bounded index handles are polled through index_poll only");
    }

    #[test]
    fn clear_and_limits_complete_through_the_index_interface() {
        let host = install_index();
        host.calls.lock().expect("calls").index_results = vec![
            (1, HostIndexPoll::Completed(HostIndexValue::Clear { removed: 5, replayed: false })),
            (2, HostIndexPoll::Completed(HostIndexValue::Limits { max_entries_limit: 10_000 })),
        ];
        let cleared = GameData.bounded_index("weekly", weekly()).clear(WriteOptions::default());
        let limits = GameData.bounded_index_limits(CallOptions::default());
        drive_game_data();
        let Poll::Done(Ok(cleared)) = cleared.poll() else { panic!("clear did not complete") };
        assert_eq!((cleared.removed, cleared.replayed), (5, false));
        let Poll::Done(Ok(limits)) = limits.poll() else { panic!("limits did not complete") };
        assert_eq!(limits.max_entries_limit, 10_000);
        assert_eq!(host.calls.lock().expect("calls").index_starts[1], HostIndexOperation::Limits);
    }

    #[test]
    fn evicted_and_cutoff_pass_through_and_malformed_values_leave_the_write_unknown() {
        let host = install_index();
        let with = |evicted: Vec<String>, cutoff: Option<&str>| HostIndexPoll::Completed(HostIndexValue::Put {
            changed: true, replayed: false, retained: true, score: "42".into(), rank: 1, count: 100, max_entries: 100,
            trimmed: 250, period_reset: false, evicted, cutoff: cutoff.map(str::to_string),
        });
        host.calls.lock().expect("calls").index_results = vec![
            (1, with(vec!["worst".into(), "next".into()], Some("-12"))),
            (2, with(Vec::new(), None)),
            (3, with((0..101).map(|index| format!("m{index}")).collect(), Some("1"))),
            (4, with(Vec::new(), Some("01"))),
            // Broken rank invariants: not retained but ranked, and a rank above the count.
            (5, HostIndexPoll::Completed(HostIndexValue::Put {
                changed: false, replayed: false, retained: false, score: "0".into(), rank: 2, count: 100, max_entries: 100,
                trimmed: 0, period_reset: false, evicted: Vec::new(), cutoff: Some("1".into()),
            })),
            (6, HostIndexPoll::Completed(HostIndexValue::Put {
                changed: true, replayed: false, retained: true, score: "42".into(), rank: 101, count: 100, max_entries: 100,
                trimmed: 0, period_reset: false, evicted: Vec::new(), cutoff: Some("1".into()),
            })),
        ];
        let board = GameData.bounded_index("weekly", weekly());
        let writes: Vec<_> = (1..=6).map(|index| board.submit(&format!("p{index}"), 1, WriteOptions::default())).collect();
        drive_game_data();
        let Poll::Done(Ok(full)) = writes[0].poll() else { panic!("first write did not complete") };
        assert_eq!((full.trimmed, full.evicted, full.cutoff), (250, vec!["worst".to_string(), "next".to_string()], Some(-12)));
        let Poll::Done(Ok(empty)) = writes[1].poll() else { panic!("second write did not complete") };
        assert_eq!((empty.evicted.len(), empty.cutoff), (0, None));
        for write in &writes[2..] {
            let Poll::Done(Err(error)) = write.poll() else { panic!("expected a failure") };
            assert_eq!(error.code, "outcome_unknown");
        }
        for write in &writes[4..] {
            let Poll::Done(Err(error)) = write.poll() else { panic!("expected a failure") };
            assert_eq!(error.reason.as_deref(), Some("invalid_response"));
        }
    }

    #[test]
    fn a_result_of_the_wrong_variant_leaves_a_write_unknown() {
        let host = install_index();
        host.calls.lock().expect("calls").index_results = vec![(1, HostIndexPoll::Completed(HostIndexValue::Limits { max_entries_limit: 1 }))];
        let write = GameData.bounded_index("weekly", weekly()).submit("alice", 1, WriteOptions::default());
        drive_game_data();
        let Poll::Done(Err(error)) = write.poll() else { panic!("expected a failure") };
        assert_eq!((error.code.as_str(), error.reason.as_deref()), ("outcome_unknown", Some("invalid_response")));
    }

    #[test]
    fn a_host_without_the_capability_reports_unsupported_and_never_writes_legacy() {
        let host = Arc::new(LegacyHost::default());
        install_room_host(host.clone());
        discard_game_data_generation();
        let board = GameData.bounded_index("weekly", weekly());
        for code in [
            match board.submit("alice", 1, WriteOptions::default()).poll() { Poll::Done(Err(error)) => error.code, _ => panic!("submit") },
            match board.set_score("alice", 1, WriteOptions::default()).poll() { Poll::Done(Err(error)) => error.code, _ => panic!("set_score") },
            match board.clear(WriteOptions::default()).poll() { Poll::Done(Err(error)) => error.code, _ => panic!("clear") },
            match GameData.bounded_index_limits(CallOptions::default()).poll() { Poll::Done(Err(error)) => error.code, _ => panic!("limits") },
        ] {
            assert_eq!(code, "unsupported_capability");
        }
        assert!(host.calls.lock().expect("calls").data_starts.is_empty());
        // Reads and removal still work against the same namespace on such a Host.
        let count = board.count(CallOptions::default());
        drive_game_data();
        assert!(matches!(count.poll(), Poll::Done(Ok(0))));
    }

    #[test]
    fn reads_delegate_to_the_sorted_operations_and_default_to_the_kept_end() {
        let host = install_index();
        let highest = GameData.bounded_index("high", weekly());
        let lowest = GameData.bounded_index("low", IndexPolicy { keep: IndexKeep::Lowest, max_entries: 10, period: IndexPeriod::Forever });
        let _ = highest.rank("a", None, CallOptions::default());
        let _ = lowest.rank("a", None, CallOptions::default());
        let _ = highest.rank("a", Some(false), CallOptions::default());
        let _ = highest.range(None, None, None, Some(10), None, CallOptions::default());
        let _ = lowest.range(None, None, None, None, None, CallOptions::default());
        let _ = GameData.sorted_index("legacy").rank("a", None, CallOptions::default());
        let _ = highest.get_score("a", CallOptions::default());
        let _ = highest.remove("a", WriteOptions::default());
        let _ = highest.count(CallOptions::default());
        let calls = host.calls.lock().expect("calls");
        assert!(calls.index_starts.is_empty());
        assert_eq!(calls.data_starts, vec![
            HostOperation::SortedRank { ns: "high".into(), member_id: "a".into(), order_descending: Some(true) },
            HostOperation::SortedRank { ns: "low".into(), member_id: "a".into(), order_descending: Some(false) },
            HostOperation::SortedRank { ns: "high".into(), member_id: "a".into(), order_descending: Some(false) },
            HostOperation::SortedRange { ns: "high".into(), order_descending: Some(true), min_score: None, max_score: None, limit: Some(10), cursor: None },
            HostOperation::SortedRange { ns: "low".into(), order_descending: Some(false), min_score: None, max_score: None, limit: None, cursor: None },
            // The legacy handle keeps its own default (ascending, left to the Host).
            HostOperation::SortedRank { ns: "legacy".into(), member_id: "a".into(), order_descending: None },
            HostOperation::SortedGetScore { ns: "high".into(), member_id: "a".into() },
            HostOperation::SortedRemove { ns: "high".into(), member_id: "a".into(), mutation_id: None },
            HostOperation::SortedCount { ns: "high".into() },
        ]);
    }

    #[test]
    fn invalid_arguments_fail_locally_before_any_host_call() {
        let host = install_index();
        let reason = |poll: Poll<BoundedWrite>| match poll {
            Poll::Done(Err(error)) => (error.code, error.reason),
            _ => panic!("expected a local failure"),
        };
        let empty = GameData.bounded_index("b", IndexPolicy { keep: IndexKeep::Highest, max_entries: 0, period: IndexPeriod::Forever });
        assert_eq!(reason(empty.submit("a", 1, WriteOptions::default()).poll()), ("invalid_argument".into(), Some("invalid_index_policy".into())));
        let board = GameData.bounded_index("b", weekly());
        assert_eq!(reason(board.submit("", 1, WriteOptions::default()).poll()), ("invalid_argument".into(), Some("member_id".into())));
        assert_eq!(reason(board.set_score("a", i64::MAX, WriteOptions::default()).poll()), ("invalid_argument".into(), Some("integer_overflow".into())));
        assert_eq!(reason(board.submit("a", 1, WriteOptions { timeout_ms: None, mutation_id: Some("nope".into()) }).poll()), ("invalid_argument".into(), Some("mutation_id".into())));
        assert!(host.calls.lock().expect("calls").index_starts.is_empty());
    }

    #[test]
    fn an_unknown_bounded_write_keeps_its_recovery_and_resumes_through_index_poll() {
        let host = install_index();
        host.calls.lock().expect("calls").index_results = vec![
            (1, HostIndexPoll::Failed(HostFailure {
                code: "outcome-unknown".into(), request_id: "r".into(), reason: None, mutation_id: Some("m".into()), retry_after_ms: None,
                recovery_id: Some(9),
                // A Host cannot know the kind of an index handle; the SDK must not depend on this field.
                result_kind: ResultKind::ObjectRead,
                recovery_error: None,
            })),
            (2, HostIndexPoll::Completed(HostIndexValue::Clear { removed: 3, replayed: true })),
        ];
        let cleared = GameData.bounded_index("weekly", weekly()).clear(WriteOptions::default());
        drive_game_data();
        let Poll::Done(Err(error)) = cleared.poll() else { panic!("expected outcome_unknown") };
        assert_eq!(error.code, "outcome_unknown");
        let handle = error.recovery_handle.expect("recovery handle");
        assert_eq!(handle.id(), 9);
        let resumed = GameData.resume(&handle, CallOptions::default());
        drive_game_data();
        let Poll::Done(Ok(result)) = resumed.poll() else { panic!("resume did not complete") };
        assert_eq!((result.removed, result.replayed), (3, true));
        let calls = host.calls.lock().expect("calls");
        assert_eq!(calls.resumes, vec![9]);
        assert!(calls.index_polls.contains(&2));
        assert!(calls.data_polls.is_empty());
    }

    #[test]
    fn new_error_reasons_have_actionable_messages() {
        assert!(game_data_error_message("capacity_exceeded", Some("index_members")).contains("bounded_index"));
        assert!(game_data_error_message("conflict", Some("index_declaration_mismatch")).contains("No data was changed"));
        assert!(game_data_error_message("invalid_argument", Some("index_max_entries_exceeds_limit")).contains("bounded_index_limits"));
    }
}
