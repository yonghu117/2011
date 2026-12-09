//! Authoritative target-player data. Credentials, deadlines, CAS and replay belong to Host.
pub use crate::async_runtime::SOURCE_PLAYER_DATA;
use crate::player_data_bindings::builda::cloud::cloud_state_bits_api::CloudValueBitsV1 as Bits;
#[doc(hidden)]
pub use crate::player_data_bindings::builda::player_data::player_data_api as player_data_abi;
use crate::{async_runtime, with_room_host};
use player_data_abi as abi;
use std::{
    cell::{Cell, RefCell},
    future::Future,
    marker::PhantomData,
    panic::{AssertUnwindSafe, catch_unwind},
    pin::Pin,
    rc::{Rc, Weak},
    task::{Context, Poll, Waker},
};
pub type PlayerDataValue = crate::cloud_data_bindings::builda::cloud::types::CloudValueV1;
#[derive(Debug, Clone, Copy, Default)]
pub struct PlayerDataCallOptions {
    pub timeout_ms: Option<u32>,
}
#[derive(Debug, Clone)]
pub enum PlayerDataRead {
    Found {
        value: PlayerDataValue,
        value_revision: u64,
        schema_id: String,
        schema_version: u32,
    },
    Missing {
        value_revision: u64,
    },
}
#[derive(Debug, Clone)]
pub enum PlayerDataDecision {
    Set {
        value: PlayerDataValue,
        schema_id: String,
        schema_version: u32,
    },
    Delete,
    Keep,
}
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PlayerDataWriteResult {
    Applied { value_revision: u64 },
    Unchanged { value_revision: u64 },
}
#[derive(Debug)]
pub struct PlayerDataRecoveryHandle<T> {
    id: u64,
    generation: u64,
    epoch: u64,
    request_id: String,
    _invariant: PhantomData<fn(T) -> T>,
}
impl<T> Clone for PlayerDataRecoveryHandle<T> {
    fn clone(&self) -> Self {
        Self {
            id: self.id,
            generation: self.generation,
            epoch: self.epoch,
            request_id: self.request_id.clone(),
            _invariant: PhantomData,
        }
    }
}
#[derive(Debug, Clone)]
pub struct PlayerDataRecoveryError {
    pub code: String,
}
#[derive(Debug, Clone)]
pub struct PlayerDataError<T = ()> {
    pub code: String,
    pub request_id: String,
    pub recovery_handle: Option<PlayerDataRecoveryHandle<T>>,
    pub recovery_error: Option<PlayerDataRecoveryError>,
}
#[derive(Debug, Clone)]
pub struct PlayerDataPendingWrite {
    pub request_id: String,
    pub recovery_handle: Option<PlayerDataRecoveryHandle<PlayerDataWriteResult>>,
}
#[derive(Debug, Clone)]
pub enum PlayerDataCloseResult {
    Closed,
    Pending { writes: Vec<PlayerDataPendingWrite> },
}
fn error<T>(code: &str) -> PlayerDataError<T> {
    PlayerDataError {
        code: code.into(),
        request_id: String::new(),
        recovery_handle: None,
        recovery_error: None,
    }
}
fn code(c: abi::ErrorCode) -> String {
    match c {
        abi::ErrorCode::InvalidArgument => "invalid_argument",
        abi::ErrorCode::Closed => "closed",
        abi::ErrorCode::CapacityExceeded => "capacity_exceeded",
        abi::ErrorCode::Busy => "busy",
        abi::ErrorCode::WriterBlocked => "writer_blocked",
        abi::ErrorCode::Unavailable => "unavailable",
        abi::ErrorCode::Unauthorized => "unauthorized",
        abi::ErrorCode::DeadlineExceeded => "deadline_exceeded",
        abi::ErrorCode::OutcomeUnknown => "outcome_unknown",
        abi::ErrorCode::ProtocolError => "protocol_error",
        abi::ErrorCode::ValueTooLarge => "value_too_large",
        abi::ErrorCode::VersionConflict => "version_conflict",
        abi::ErrorCode::Rejected => "rejected",
        abi::ErrorCode::Expired => "expired",
        abi::ErrorCode::UnsupportedCapability => "unsupported_capability",
        abi::ErrorCode::CallbackFailed => "callback_failed",
        abi::ErrorCode::RetryExhausted => "retry_exhausted",
    }
    .into()
}
fn timeout(o: PlayerDataCallOptions) -> Result<u32, abi::ErrorCode> {
    let n = o.timeout_ms.unwrap_or(5000);
    if n == 0 || n > 30000 {
        Err(abi::ErrorCode::InvalidArgument)
    } else {
        Ok(n)
    }
}
fn stamp() -> (u64, u64) {
    (
        async_runtime::observe_generation(),
        async_runtime::current_task_epoch(),
    )
}
fn valid(g: u64, e: u64) -> bool {
    stamp() == (g, e) && g != 0
}
fn recovery<T>(
    id: u64,
    generation: u64,
    epoch: u64,
    request_id: String,
) -> PlayerDataRecoveryHandle<T> {
    PlayerDataRecoveryHandle {
        id,
        generation,
        epoch,
        request_id,
        _invariant: PhantomData,
    }
}
fn failure<T>(f: abi::Failure, g: u64, e: u64) -> PlayerDataError<T> {
    PlayerDataError {
        code: code(f.code),
        request_id: f.request_id.clone(),
        recovery_handle: f
            .recovery
            .map(|h| recovery(h.id, g, e, f.request_id.clone())),
        recovery_error: f
            .recovery_error
            .map(|c| PlayerDataRecoveryError { code: code(c) }),
    }
}
fn read(r: abi::ReadResult) -> Result<PlayerDataRead, abi::ErrorCode> {
    use crate::cloud_data_bindings::builda::cloud::types::{CloudValueV1 as V, InlineBytesV1};
    let Some(v) = r.value else {
        return Ok(PlayerDataRead::Missing {
            value_revision: r.value_revision,
        });
    };
    let value = match v {
        Bits::BoolValue(v) => V::BoolValue(v),
        Bits::Int64Bits(v) => V::Int64Value(v as i64),
        Bits::Float64Bits(v) => {
            let f = f64::from_bits(v);
            if !f.is_finite() {
                return Err(abi::ErrorCode::ProtocolError);
            }
            V::Float64Value(f)
        }
        Bits::StringValue(v) => V::StringValue(v),
        Bits::BytesInline(v) => V::BytesInline(InlineBytesV1 { data: v.data }),
        Bits::ObjectCbor(v) => V::ObjectCbor(v),
    };
    Ok(PlayerDataRead::Found {
        value,
        value_revision: r.value_revision,
        schema_id: r.schema_id,
        schema_version: r.schema_version,
    })
}
fn decision(d: PlayerDataDecision) -> Result<abi::Decision, abi::ErrorCode> {
    use crate::cloud_data_bindings::builda::cloud::types::CloudValueV1 as V;
    use crate::player_data_bindings::builda::cloud::cloud_state_bits_api::InlineBytesV1;
    Ok(match d {
        PlayerDataDecision::Delete => abi::Decision::Delete,
        PlayerDataDecision::Keep => abi::Decision::Keep,
        PlayerDataDecision::Set {
            value,
            schema_id,
            schema_version,
        } => {
            let value = match value {
                V::BoolValue(v) => Bits::BoolValue(v),
                V::Int64Value(v) => Bits::Int64Bits(v as u64),
                V::Float64Value(v) => {
                    if !v.is_finite() {
                        return Err(abi::ErrorCode::InvalidArgument);
                    }
                    Bits::Float64Bits(v.to_bits())
                }
                V::StringValue(v) => Bits::StringValue(v),
                V::BytesInline(v) => Bits::BytesInline(InlineBytesV1 { data: v.data }),
                V::ObjectCbor(v) => Bits::ObjectCbor(v),
            };
            abi::Decision::Set(abi::SetValue {
                value,
                schema_id,
                schema_version,
            })
        }
    })
}

/// Adapter boundary; defaults fail closed, never create a local runtime store.
#[doc(hidden)]
pub trait PlayerDataHost: Send + Sync {
    fn open(&self, _role: &str) -> Result<abi::TargetHandle, abi::ErrorCode> {
        Err(abi::ErrorCode::UnsupportedCapability)
    }
    fn start(
        &self,
        _target: abi::TargetHandle,
        _key: &str,
        _kind: abi::OperationKind,
        _timeout: u32,
    ) -> Result<abi::OperationHandle, abi::ErrorCode> {
        Err(abi::ErrorCode::UnsupportedCapability)
    }
    fn poll(&self, _op: abi::OperationHandle) -> abi::PollResult {
        abi::PollResult::Failed(abi::Failure {
            code: abi::ErrorCode::UnsupportedCapability,
            request_id: String::new(),
            recovery: None,
            recovery_error: None,
        })
    }
    fn propose(
        &self,
        _op: abi::OperationHandle,
        _read: u64,
        _proposal: &abi::Decision,
    ) -> Result<(), abi::ErrorCode> {
        Err(abi::ErrorCode::UnsupportedCapability)
    }
    fn close(
        &self,
        _target: abi::TargetHandle,
        _timeout: u32,
    ) -> Result<abi::OperationHandle, abi::ErrorCode> {
        Err(abi::ErrorCode::UnsupportedCapability)
    }
    fn resume(
        &self,
        _recovery: abi::RecoveryHandle,
        _timeout: u32,
    ) -> Result<abi::OperationHandle, abi::Failure> {
        Err(abi::Failure {
            code: abi::ErrorCode::OutcomeUnknown,
            request_id: String::new(),
            recovery: None,
            recovery_error: Some(abi::ErrorCode::UnsupportedCapability),
        })
    }
    fn release_operation(&self, _id: abi::OperationHandle) {}
    fn release_target(&self, _id: abi::TargetHandle) {}
    fn release_recovery(&self, _id: abi::RecoveryHandle) {}
}
pub(crate) struct Unsupported;
impl PlayerDataHost for Unsupported {}
pub(crate) static UNSUPPORTED_PLAYER_DATA: Unsupported = Unsupported;
pub(crate) struct Wit;
pub(crate) static WIT_PLAYER_DATA: Wit = Wit;
impl PlayerDataHost for Wit {
    fn open(&self, r: &str) -> Result<abi::TargetHandle, abi::ErrorCode> {
        abi::player_data_open(r)
    }
    fn start(
        &self,
        t: abi::TargetHandle,
        k: &str,
        m: abi::OperationKind,
        d: u32,
    ) -> Result<abi::OperationHandle, abi::ErrorCode> {
        abi::player_data_start(t, k, m, d)
    }
    fn poll(&self, o: abi::OperationHandle) -> abi::PollResult {
        abi::player_data_poll(o)
    }
    fn propose(
        &self,
        o: abi::OperationHandle,
        g: u64,
        p: &abi::Decision,
    ) -> Result<(), abi::ErrorCode> {
        abi::player_data_propose(o, g, p)
    }
    fn close(&self, t: abi::TargetHandle, d: u32) -> Result<abi::OperationHandle, abi::ErrorCode> {
        abi::player_data_close_start(t, d)
    }
    fn resume(&self, r: abi::RecoveryHandle, d: u32) -> Result<abi::OperationHandle, abi::Failure> {
        abi::player_data_resume(r, d)
    }
    fn release_operation(&self, o: abi::OperationHandle) {
        abi::player_data_release_operation(o)
    }
    fn release_target(&self, t: abi::TargetHandle) {
        abi::player_data_release_target(t)
    }
    fn release_recovery(&self, r: abi::RecoveryHandle) {
        abi::player_data_release_recovery(r)
    }
}

type Transform = Box<dyn FnMut(&PlayerDataRead) -> PlayerDataDecision>;
struct Slot {
    id: u64,
    generation: u64,
    epoch: u64,
    transform: Option<Transform>,
    uncertain_write: bool,
    proposed: Option<u64>,
    result: Option<abi::PollResult>,
    waker: Option<Waker>,
}
thread_local! { static SLOTS:RefCell<Vec<Weak<RefCell<Slot>>>>=const {RefCell::new(Vec::new())}; static CURSOR:Cell<usize>=const {Cell::new(0)}; }
pub(crate) fn has_pending() -> bool {
    SLOTS.with(|s| s.borrow().iter().any(|s| s.strong_count() > 0))
}
thread_local! { static NOTIFIED: RefCell<std::collections::VecDeque<u64>> = const { RefCell::new(std::collections::VecDeque::new()) }; }
pub(crate) fn take_async_driver_ready() -> Vec<u64> { NOTIFIED.with(|q| q.borrow_mut().drain(..).collect()) }
pub(crate) fn notify(id: u64) {
    NOTIFIED.with(|q| { let mut q = q.borrow_mut(); if q.len() < 64 && !q.contains(&id) { q.push_back(id); } });
    let slots = SLOTS.with(|s| {
        s.borrow()
            .iter()
            .filter_map(Weak::upgrade)
            .collect::<Vec<_>>()
    });
    for s in slots {
        let s = s.borrow();
        if s.id == id {
            if let Some(w) = &s.waker {
                w.wake_by_ref()
            }
            break;
        }
    }
}
pub fn discard_player_data_generation() {
    NOTIFIED.with(|q| q.borrow_mut().clear());
    let slots = SLOTS.with(|s| std::mem::take(&mut *s.borrow_mut()));
    drop(slots);
}
/// Driver runs outside executor/slot borrows, before author async tasks are polled.
pub fn drive_player_data() {
    let slots = SLOTS.with(|s| {
        let mut s = s.borrow_mut();
        s.retain(|s| s.strong_count() > 0);
        s.iter().filter_map(Weak::upgrade).collect::<Vec<_>>()
    });
    let start = CURSOR.with(Cell::get);
    let mut callbacks = 0;
    for n in 0..slots.len().min(16) {
        let cell = &slots[(start + n) % slots.len()];
        let (id, g, e, done) = {
            let s = cell.borrow();
            (s.id, s.generation, s.epoch, s.result.is_some())
        };
        if done || !valid(g, e) {
            continue;
        }
        let p = with_room_host(|h| h.player_data_host().poll(abi::OperationHandle { id }));
        if let abi::PollResult::NeedsTransform(t) = p {
            if callbacks >= 4 {
                continue;
            }
            let transform = {
                let mut s = cell.borrow_mut();
                if s.proposed == Some(t.read_generation) {
                    continue;
                }
                s.proposed = Some(t.read_generation);
                s.transform.take()
            };
            let Some(mut transform) = transform else {
                continue;
            };
            callbacks += 1;
            let proposal = match read(t.current) {
                Ok(r) => catch_unwind(AssertUnwindSafe(|| transform(&r)))
                    .ok()
                    .and_then(|d| decision(d).ok())
                    .unwrap_or(abi::Decision::CallbackAbort),
                Err(_) => abi::Decision::CallbackAbort,
            };
            cell.borrow_mut().transform = Some(transform);
            let result = with_room_host(|h| {
                h.player_data_host().propose(
                    abi::OperationHandle { id },
                    t.read_generation,
                    &proposal,
                )
            });
            if let Err(c) = result {
                cell.borrow_mut().result = Some(abi::PollResult::Failed(abi::Failure {
                    code: c,
                    request_id: String::new(),
                    recovery: None,
                    recovery_error: None,
                }));
            }
        } else if !matches!(p, abi::PollResult::Pending) {
            cell.borrow_mut().result = Some(p)
        }
        let waker = cell.borrow().waker.clone();
        if let Some(w) = waker {
            w.wake()
        }
    }
    CURSOR.with(|c| {
        c.set(if slots.is_empty() {
            0
        } else {
            (start + 16) % slots.len()
        })
    });
}
pub(crate) fn async_driver_ids() -> Vec<u64> {
    SLOTS.with(|slots| slots.borrow().iter().filter_map(Weak::upgrade).filter_map(|s| { let s = s.borrow(); if s.result.is_none() { Some(s.id) } else { None } }).collect())
}

pub(crate) fn drive_async_operation(operation_id: u64, mut callbacks: usize) -> usize {
    let slots = SLOTS.with(|slots| slots.borrow().iter().filter_map(Weak::upgrade).collect::<Vec<_>>());
    for cell in slots.iter().filter(|cell| cell.borrow().id == operation_id) {
        let (id, g, e, done) = {
            let s = cell.borrow();
            (s.id, s.generation, s.epoch, s.result.is_some())
        };
        if done || !valid(g, e) {
            continue;
        }
        let p = catch_unwind(AssertUnwindSafe(|| with_room_host(|h| h.player_data_host().poll(abi::OperationHandle { id })))).unwrap_or_else(|_| abi::PollResult::Failed(abi::Failure {
            code: if cell.borrow().uncertain_write { abi::ErrorCode::OutcomeUnknown } else { abi::ErrorCode::Unavailable }, request_id: String::new(), recovery: None, recovery_error: Some(abi::ErrorCode::Unavailable),
        }));
        if let abi::PollResult::NeedsTransform(t) = p {
            if callbacks == 0 {
                continue;
            }
            let transform = {
                let mut s = cell.borrow_mut();
                if s.proposed == Some(t.read_generation) {
                    continue;
                }
                s.proposed = Some(t.read_generation);
                s.transform.take()
            };
            let Some(mut transform) = transform else {
                continue;
            };
            callbacks -= 1;
            let proposal = match read(t.current) {
                Ok(r) => catch_unwind(AssertUnwindSafe(|| transform(&r)))
                    .ok()
                    .and_then(|d| decision(d).ok())
                    .unwrap_or(abi::Decision::CallbackAbort),
                Err(_) => abi::Decision::CallbackAbort,
            };
            cell.borrow_mut().transform = Some(transform);
            let result = with_room_host(|h| {
                h.player_data_host().propose(
                    abi::OperationHandle { id },
                    t.read_generation,
                    &proposal,
                )
            });
            if let Err(c) = result {
                cell.borrow_mut().result = Some(abi::PollResult::Failed(abi::Failure {
                    code: c,
                    request_id: String::new(),
                    recovery: None,
                    recovery_error: None,
                }));
            }
        } else if !matches!(p, abi::PollResult::Pending) {
            cell.borrow_mut().result = Some(p)
        }
        let waker = cell.borrow().waker.clone();
        if let Some(w) = waker {
            w.wake()
        }
    }
    callbacks
}

pub(crate) fn fail_async_driver() {
    let slots = SLOTS.with(|slots| slots.borrow().iter().filter_map(Weak::upgrade).collect::<Vec<_>>());
    for cell in slots {
        let waker = {
            let mut slot = cell.borrow_mut();
            if slot.result.is_some() { continue; }
            slot.result = Some(abi::PollResult::Failed(abi::Failure {
                code: if slot.uncertain_write { abi::ErrorCode::OutcomeUnknown } else { abi::ErrorCode::Unavailable },
                request_id: String::new(), recovery: None, recovery_error: Some(abi::ErrorCode::Unavailable),
            }));
            slot.waker.clone()
        };
        if let Some(waker) = waker { waker.wake(); }
    }
}

/// Opaque Future with a fixed output type; dropping releases only its Guest operation.
pub struct PlayerDataFuture<T> {
    slot: Option<Rc<RefCell<Slot>>>,
    immediate: Option<Result<T, PlayerDataError<T>>>,
    decode: fn(abi::PollResult, u64, u64) -> Result<T, PlayerDataError<T>>,
    generation: u64,
    epoch: u64,
    complete: Option<Box<dyn FnOnce(&T)>>,
    original: Option<PlayerDataRecoveryHandle<T>>,
}
impl<T> Unpin for PlayerDataFuture<T> {}
impl<T> Future for PlayerDataFuture<T> {
    type Output = Result<T, PlayerDataError<T>>;
    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.get_mut();
        if this.generation != 0 && !valid(this.generation, this.epoch) {
            return Poll::Pending;
        }
        if let Some(v) = this.immediate.take() {
            return Poll::Ready(v);
        }
        let Some(slot) = this.slot.as_ref() else {
            return Poll::Pending;
        };
        let result = {
            let mut s = slot.borrow_mut();
            s.waker = Some(cx.waker().clone());
            s.result.take()
        };
        if let Some(p) = result {
            let id = slot.borrow().id;
            with_room_host(|h| {
                h.player_data_host()
                    .release_operation(abi::OperationHandle { id })
            });
            this.slot = None;
            {
                let mut result = (this.decode)(p, this.generation, this.epoch);
                if let (Err(error), Some(original)) = (&mut result, this.original.take()) {
                    if error.request_id.is_empty() {
                        error.request_id = original.request_id.clone();
                    }
                    if error.code == "outcome_unknown"
                        && error.recovery_handle.is_none()
                        && !matches!(
                            error.recovery_error.as_ref().map(|e| e.code.as_str()),
                            Some("expired" | "closed")
                        )
                    {
                        error.recovery_handle = Some(original);
                    }
                }
                if let Ok(v) = &result {
                    if let Some(done) = this.complete.take() {
                        done(v)
                    }
                }
                Poll::Ready(result)
            }
        } else {
            Poll::Pending
        }
    }
}
impl<T> Drop for PlayerDataFuture<T> {
    fn drop(&mut self) {
        if let Some(s) = self.slot.take() {
            let s = s.borrow();
            if valid(s.generation, s.epoch) {
                with_room_host(|h| {
                    h.player_data_host()
                        .release_operation(abi::OperationHandle { id: s.id })
                });
            }
        }
    }
}
fn unexpected<T>(p: abi::PollResult, g: u64, e: u64) -> Result<T, PlayerDataError<T>> {
    Err(match p {
        abi::PollResult::Failed(f) => failure(f, g, e),
        _ => error("protocol_error"),
    })
}
fn immediate<T>(v: Result<T, PlayerDataError<T>>) -> PlayerDataFuture<T> {
    let (g, e) = stamp();
    PlayerDataFuture {
        slot: None,
        immediate: Some(v),
        decode: unexpected,
        generation: g,
        epoch: e,
        complete: None,
        original: None,
    }
}
fn pending<T>(
    id: Result<abi::OperationHandle, abi::ErrorCode>,
    transform: Option<Transform>,
    uncertain_write: bool,
    decode: fn(abi::PollResult, u64, u64) -> Result<T, PlayerDataError<T>>,
) -> PlayerDataFuture<T> {
    let (g, e) = stamp();
    let id = match id {
        Ok(id) => id.id,
        Err(c) => return immediate(Err(error(&code(c)))),
    };
    let slot = Rc::new(RefCell::new(Slot {
        id,
        generation: g,
        epoch: e,
        transform,
        uncertain_write,
        proposed: None,
        result: None,
        waker: None,
    }));
    SLOTS.with(|s| s.borrow_mut().push(Rc::downgrade(&slot)));
    PlayerDataFuture {
        slot: Some(slot),
        immediate: None,
        decode,
        generation: g,
        epoch: e,
        complete: None,
        original: None,
    }
}
fn admission() -> Result<(), abi::ErrorCode> {
    if !async_runtime::admit_async_runtime() {
        return Err(abi::ErrorCode::UnsupportedCapability);
    }
    let count = SLOTS.with(|s| {
        let mut s = s.borrow_mut();
        s.retain(|s| s.strong_count() > 0);
        s.len()
    });
    if count >= 64 {
        Err(abi::ErrorCode::CapacityExceeded)
    } else {
        Ok(())
    }
}
fn decode_read(
    p: abi::PollResult,
    g: u64,
    e: u64,
) -> Result<PlayerDataRead, PlayerDataError<PlayerDataRead>> {
    match p {
        abi::PollResult::Read(r) => read(r).map_err(|c| error(&code(c))),
        p => unexpected(p, g, e),
    }
}
fn decode_write(
    p: abi::PollResult,
    g: u64,
    e: u64,
) -> Result<PlayerDataWriteResult, PlayerDataError<PlayerDataWriteResult>> {
    match p {
        abi::PollResult::Failed(f) if matches!(f.code, abi::ErrorCode::Expired) => {
            let mut error = error("outcome_unknown");
            error.request_id = f.request_id;
            error.recovery_error = Some(PlayerDataRecoveryError {
                code: "expired".into(),
            });
            Err(error)
        }
        abi::PollResult::Written(r) => Ok(match r.status {
            abi::WriteStatus::Applied => PlayerDataWriteResult::Applied {
                value_revision: r.value_revision,
            },
            abi::WriteStatus::Unchanged => PlayerDataWriteResult::Unchanged {
                value_revision: r.value_revision,
            },
        }),
        p => unexpected(p, g, e),
    }
}
fn decode_close(
    p: abi::PollResult,
    g: u64,
    e: u64,
) -> Result<PlayerDataCloseResult, PlayerDataError<PlayerDataCloseResult>> {
    match p {
        abi::PollResult::Closed(abi::CloseResult::Closed) => Ok(PlayerDataCloseResult::Closed),
        abi::PollResult::Closed(abi::CloseResult::Pending(w)) => {
            Ok(PlayerDataCloseResult::Pending {
                writes: w
                    .into_iter()
                    .map(|w| PlayerDataPendingWrite {
                        request_id: w.request_id.clone(),
                        recovery_handle: w
                            .recovery
                            .map(|r| recovery(r.id, g, e, w.request_id.clone())),
                    })
                    .collect(),
            })
        }
        p => unexpected(p, g, e),
    }
}
#[derive(Clone, Copy)]
pub struct PlayerData;
impl PlayerData {
    pub fn open_async(
        &self,
        role_id: &str,
        options: PlayerDataCallOptions,
    ) -> PlayerDataFuture<PlayerDataTarget> {
        let result = timeout(options)
            .and_then(|_| {
                if async_runtime::admit_async_runtime() {
                    Ok(())
                } else {
                    Err(abi::ErrorCode::UnsupportedCapability)
                }
            })
            .and_then(|_| with_room_host(|h| h.player_data_host().open(role_id)));
        let (g, e) = stamp();
        immediate(
            result
                .map(|t| {
                    PlayerDataTarget(Rc::new(TargetState {
                        id: t.id,
                        role: role_id.into(),
                        generation: g,
                        epoch: e,
                        closed: Cell::new(false),
                        fully_closed: Cell::new(false),
                    }))
                })
                .map_err(|c| error(&code(c))),
        )
    }
    pub fn resume_async(
        &self,
        handle: &PlayerDataRecoveryHandle<PlayerDataWriteResult>,
        options: PlayerDataCallOptions,
    ) -> PlayerDataFuture<PlayerDataWriteResult> {
        if !valid(handle.generation, handle.epoch) {
            let mut err = error("outcome_unknown");
            err.request_id = handle.request_id.clone();
            err.recovery_error = Some(PlayerDataRecoveryError {
                code: "expired".into(),
            });
            return immediate(Err(err));
        }
        let result = timeout(options)
            .map_err(|c| abi::Failure {
                code: abi::ErrorCode::OutcomeUnknown,
                request_id: String::new(),
                recovery: Some(abi::RecoveryHandle { id: handle.id }),
                recovery_error: Some(c),
            })
            .and_then(|d| {
                with_room_host(|h| {
                    h.player_data_host()
                        .resume(abi::RecoveryHandle { id: handle.id }, d)
                })
            });
        match result {
            Ok(id) => {
                let mut future = pending(Ok(id), None, true, decode_write);
                future.original = Some(handle.clone());
                future
            }
            Err(f) => {
                let mut err = failure(f, handle.generation, handle.epoch);
                err.code = "outcome_unknown".into();
                if err.request_id.is_empty() {
                    err.request_id = handle.request_id.clone()
                }
                if err.recovery_handle.is_none()
                    && !matches!(
                        err.recovery_error.as_ref().map(|e| e.code.as_str()),
                        Some("expired" | "closed")
                    )
                {
                    err.recovery_handle = Some(handle.clone())
                }
                immediate(Err(err))
            }
        }
    }
    pub fn release_recovery(&self, handle: &PlayerDataRecoveryHandle<PlayerDataWriteResult>) {
        if valid(handle.generation, handle.epoch) {
            with_room_host(|h| {
                h.player_data_host()
                    .release_recovery(abi::RecoveryHandle { id: handle.id })
            });
        }
    }
}
struct TargetState {
    id: u64,
    role: String,
    generation: u64,
    epoch: u64,
    closed: Cell<bool>,
    fully_closed: Cell<bool>,
}
impl Drop for TargetState {
    fn drop(&mut self) {
        if !self.fully_closed.get() && valid(self.generation, self.epoch) {
            with_room_host(|h| {
                h.player_data_host()
                    .release_target(abi::TargetHandle { id: self.id })
            });
        }
    }
}
#[derive(Clone)]
pub struct PlayerDataTarget(Rc<TargetState>);
impl std::fmt::Debug for PlayerDataTarget {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PlayerDataTarget")
            .field("role_id", &self.0.role)
            .finish_non_exhaustive()
    }
}
impl PlayerDataTarget {
    pub fn role_id(&self) -> &str {
        &self.0.role
    }
    fn check(&self) -> Result<(), abi::ErrorCode> {
        if self.0.closed.get() || !valid(self.0.generation, self.0.epoch) {
            Err(abi::ErrorCode::Closed)
        } else {
            admission()
        }
    }
    pub fn get_async(
        &self,
        key: &str,
        options: PlayerDataCallOptions,
    ) -> PlayerDataFuture<PlayerDataRead> {
        let id = self.check().and_then(|_| timeout(options)).and_then(|d| {
            with_room_host(|h| {
                h.player_data_host().start(
                    abi::TargetHandle { id: self.0.id },
                    key,
                    abi::OperationKind::Read,
                    d,
                )
            })
        });
        pending(id, None, false, decode_read)
    }
    pub fn update_async<F>(
        &self,
        key: &str,
        options: PlayerDataCallOptions,
        transform: F,
    ) -> PlayerDataFuture<PlayerDataWriteResult>
    where
        F: FnMut(&PlayerDataRead) -> PlayerDataDecision + 'static,
    {
        let id = self.check().and_then(|_| timeout(options)).and_then(|d| {
            with_room_host(|h| {
                h.player_data_host().start(
                    abi::TargetHandle { id: self.0.id },
                    key,
                    abi::OperationKind::Update,
                    d,
                )
            })
        });
        pending(id, Some(Box::new(transform)), true, decode_write)
    }
    /// Synchronously closes admission, even if the returned Future is never polled.
    pub fn close_async(
        &self,
        options: PlayerDataCallOptions,
    ) -> PlayerDataFuture<PlayerDataCloseResult> {
        self.0.closed.set(true);
        if self.0.fully_closed.get() {
            return immediate(if !valid(self.0.generation, self.0.epoch) {
                Err(error("closed"))
            } else {
                timeout(options)
                    .map(|_| PlayerDataCloseResult::Closed)
                    .map_err(|c| error(&code(c)))
            });
        }
        let id = if !valid(self.0.generation, self.0.epoch) {
            Err(abi::ErrorCode::Closed)
        } else {
            {
                let d = timeout(options);
                let operation = with_room_host(|h| {
                    h.player_data_host()
                        .close(abi::TargetHandle { id: self.0.id }, d.unwrap_or(5000))
                });
                if let Err(c) = d {
                    if let Ok(o) = operation {
                        with_room_host(|h| h.player_data_host().release_operation(o));
                    }
                    Err(c)
                } else {
                    operation
                }
            }
        };
        let mut future = pending(id, None, false, decode_close);
        let target = self.0.clone();
        future.complete = Some(Box::new(move |result| {
            if matches!(result, PlayerDataCloseResult::Closed) && !target.fully_closed.replace(true)
            {
                if valid(target.generation, target.epoch) {
                    with_room_host(|h| {
                        h.player_data_host()
                            .release_target(abi::TargetHandle { id: target.id })
                    });
                }
            }
        }));
        future
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{CompletionBatch, RoomChannel, RoomHost, install_room_host};
    use std::{
        collections::VecDeque,
        sync::{Arc, Mutex},
        task::{Wake, Waker},
    };
    struct Host {
        generation: Mutex<u64>,
        responses: Mutex<VecDeque<abi::PollResult>>,
        proposals: Mutex<Vec<abi::Decision>>,
        starts: Mutex<usize>,
        closes: Mutex<usize>,
    }
    impl PlayerDataHost for Host {
        fn open(&self, _: &str) -> Result<abi::TargetHandle, abi::ErrorCode> {
            Ok(abi::TargetHandle { id: 1 })
        }
        fn start(
            &self,
            _: abi::TargetHandle,
            _: &str,
            _: abi::OperationKind,
            _: u32,
        ) -> Result<abi::OperationHandle, abi::ErrorCode> {
            *self.starts.lock().unwrap() += 1;
            Ok(abi::OperationHandle { id: 2 })
        }
        fn poll(&self, _: abi::OperationHandle) -> abi::PollResult {
            self.responses
                .lock()
                .unwrap()
                .pop_front()
                .unwrap_or(abi::PollResult::Pending)
        }
        fn propose(
            &self,
            _: abi::OperationHandle,
            _: u64,
            p: &abi::Decision,
        ) -> Result<(), abi::ErrorCode> {
            self.proposals.lock().unwrap().push(p.clone());
            Ok(())
        }
        fn close(
            &self,
            _: abi::TargetHandle,
            _: u32,
        ) -> Result<abi::OperationHandle, abi::ErrorCode> {
            *self.closes.lock().unwrap() += 1;
            Ok(abi::OperationHandle { id: 3 })
        }
        fn resume(
            &self,
            _: abi::RecoveryHandle,
            _: u32,
        ) -> Result<abi::OperationHandle, abi::Failure> {
            Ok(abi::OperationHandle { id: 4 })
        }
    }
    impl RoomHost for Host {
        fn log(&self, _: &str, _: &str) {}
        fn broadcast(&self, _: RoomChannel, _: &str, _: &[u8]) {}
        fn send(&self, _: RoomChannel, _: &str, _: &str, _: &[u8]) {}
        fn set_state(&self, _: &[u8]) {}
        fn patch_state(&self, _: &[u8]) {}
        fn lock_room(&self) {}
        fn release_room(&self) {}
        fn close_room(&self, _: &str) {}
        fn random_u64(&self) -> u64 {
            0
        }
        fn unix_time_millis(&self) -> i64 {
            0
        }
        fn player_data_host(&self) -> &dyn PlayerDataHost {
            self
        }
        fn async_runtime_poll(&self, _: u32) -> CompletionBatch {
            CompletionBatch {
                generation: *self.generation.lock().unwrap(),
                rescan: true,
                events: vec![crate::Completion {
                    source: 4,
                    operation_id: 2,
                }],
            }
        }
    }
    struct Noop;
    impl Wake for Noop {
        fn wake(self: Arc<Self>) {}
    }
    fn poll<T>(f: &mut PlayerDataFuture<T>) -> Poll<Result<T, PlayerDataError<T>>> {
        let w = Waker::from(Arc::new(Noop));
        Pin::new(f).poll(&mut Context::from_waker(&w))
    }
    fn setup() -> Arc<Host> {
        let h = Arc::new(Host {
            generation: Mutex::new(1),
            responses: Mutex::default(),
            proposals: Mutex::default(),
            starts: Mutex::new(0),
            closes: Mutex::new(0),
        });
        install_room_host(h.clone());
        crate::discard_game_data_generation();
        h
    }
    fn target() -> PlayerDataTarget {
        match poll(&mut PlayerData.open_async("offline", PlayerDataCallOptions::default())) {
            Poll::Ready(Ok(t)) => t,
            _ => panic!("Open failed"),
        }
    }
    fn current(g: u64) -> abi::PollResult {
        abi::PollResult::NeedsTransform(abi::TransformRead {
            read_generation: g,
            current: abi::ReadResult {
                value: Some(Bits::Int64Bits((-7i64) as u64)),
                value_revision: 9,
                schema_id: String::new(),
                schema_version: 0,
            },
        })
    }
    #[test]
    fn conflict_rounds_keep_one_operation_and_preserve_signed_bits() {
        let h = setup();
        let t = target();
        h.responses.lock().unwrap().extend([
            current(1),
            current(2),
            abi::PollResult::Written(abi::WriteResult {
                status: abi::WriteStatus::Applied,
                value_revision: 11,
            }),
        ]);
        let count = Rc::new(Cell::new(0));
        let c = count.clone();
        let mut f = t.update_async("coins", PlayerDataCallOptions::default(), move |r| {
            c.set(c.get() + 1);
            match r {
                PlayerDataRead::Found {
                    value: PlayerDataValue::Int64Value(-7),
                    ..
                } => {}
                _ => panic!("wrong value"),
            };
            PlayerDataDecision::Set {
                value: PlayerDataValue::Float64Value(-1.25),
                schema_id: String::new(),
                schema_version: 0,
            }
        });
        assert!(poll(&mut f).is_pending());
        for _ in 0..3 {
            drive_player_data();
        }
        assert!(matches!(
            poll(&mut f),
            Poll::Ready(Ok(PlayerDataWriteResult::Applied { value_revision: 11 }))
        ));
        assert_eq!(count.get(), 2);
        assert_eq!(*h.starts.lock().unwrap(), 1);
        assert!(
            matches!(&h.proposals.lock().unwrap()[0],abi::Decision::Set(v) if matches!(v.value,Bits::Float64Bits(b) if b==(-1.25f64).to_bits()))
        );
    }
    #[test]
    fn close_is_eager_and_final_close_is_locally_idempotent() {
        let h = setup();
        let t = target();
        let mut close = t.close_async(PlayerDataCallOptions::default());
        assert_eq!(*h.closes.lock().unwrap(), 1);
        assert!(
            matches!(poll(&mut t.get_async("k",PlayerDataCallOptions::default())),Poll::Ready(Err(e)) if e.code=="closed")
        );
        h.responses
            .lock()
            .unwrap()
            .push_back(abi::PollResult::Closed(abi::CloseResult::Closed));
        drive_player_data();
        assert!(matches!(
            poll(&mut close),
            Poll::Ready(Ok(PlayerDataCloseResult::Closed))
        ));
        let _ = t.close_async(PlayerDataCallOptions::default());
        assert_eq!(*h.closes.lock().unwrap(), 1);
    }
    #[test]
    fn unknown_recovery_does_not_repeat_callback_and_is_generation_bound() {
        let h = setup();
        let t = target();
        h.responses
            .lock()
            .unwrap()
            .push_back(abi::PollResult::Failed(abi::Failure {
                code: abi::ErrorCode::OutcomeUnknown,
                request_id: "original".into(),
                recovery: Some(abi::RecoveryHandle { id: 99 }),
                recovery_error: None,
            }));
        let mut f = t.update_async("k", PlayerDataCallOptions::default(), |_| {
            panic!("must not run")
        });
        drive_player_data();
        let recovery = match poll(&mut f) {
            Poll::Ready(Err(e)) if e.code == "outcome_unknown" => e.recovery_handle.unwrap(),
            _ => panic!("missing unknown"),
        };
        h.responses
            .lock()
            .unwrap()
            .push_back(abi::PollResult::Written(abi::WriteResult {
                status: abi::WriteStatus::Applied,
                value_revision: 2,
            }));
        let mut r = PlayerData.resume_async(&recovery, PlayerDataCallOptions::default());
        drive_player_data();
        assert!(matches!(poll(&mut r), Poll::Ready(Ok(_))));
        crate::discard_game_data_generation();
        assert!(
            matches!(poll(&mut PlayerData.resume_async(&recovery,PlayerDataCallOptions::default())),Poll::Ready(Err(e)) if e.code=="outcome_unknown")
        );
    }
    #[test]
    fn generation_change_detaches_old_future() {
        let h = setup();
        let t = target();
        let mut f = t.get_async("k", PlayerDataCallOptions::default());
        *h.generation.lock().unwrap() = 2;
        crate::drive_game_data();
        assert!(poll(&mut f).is_pending());
    }
    #[test]
    fn recovery_result_type_is_invariant() {
        static_assertions::assert_not_impl_any!(PlayerDataRecoveryHandle<PlayerDataWriteResult>:Into<PlayerDataRecoveryHandle<PlayerDataRead>>);
    }
    #[test]
    fn expired_write_result_is_unknown_but_expired_read_is_a_read_error() {
        let failed = || {
            abi::PollResult::Failed(abi::Failure {
                code: abi::ErrorCode::Expired,
                request_id: "original".into(),
                recovery: None,
                recovery_error: None,
            })
        };
        let error = decode_write(failed(), 1, 1).unwrap_err();
        assert_eq!(error.code, "outcome_unknown");
        assert_eq!(error.recovery_error.unwrap().code, "expired");
        assert!(error.recovery_handle.is_none());
        assert_eq!(decode_read(failed(), 1, 1).unwrap_err().code, "expired");
    }
}
