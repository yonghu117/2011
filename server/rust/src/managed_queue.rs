use std::{cell::RefCell, collections::BTreeMap, future::Future, pin::Pin, rc::Rc};

use serde_json::Value;

use crate::{HostQueueDispatchHandle, HostQueueRegistration, HostQueueReport, HostQueueSyncError};

pub const MAX_GAME_QUEUE_REGISTRATIONS: usize = 32;
pub const MAX_GAME_QUEUE_IN_FLIGHT: usize = 32;
const CLAIM_LIMIT: u32 = 16;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GameQueueEvent {
    pub namespace: String,
    pub message_id: String,
    pub payload: Value,
    pub visible_until_millis: i64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GameQueueHandlerError {
    pub code: String,
}

impl GameQueueHandlerError {
    pub fn new(code: impl Into<String>) -> Self {
        Self { code: code.into() }
    }
}

pub type GameQueueHandlerFuture = Pin<Box<dyn Future<Output = Result<(), GameQueueHandlerError>>>>;
type Handler = Rc<dyn Fn(GameQueueEvent) -> GameQueueHandlerFuture>;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GameQueueRegistration {
    pub namespace: String,
    pub handler_id: String,
    pub compat_version: u32,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum GameQueueRegistrationError {
    TooManyRegistrations,
    InvalidNamespace,
    InvalidHandlerId,
    InvalidCompatVersion,
    DuplicateRegistration,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum GameQueueSyncError {
    CapabilityUnavailable,
    DefinitionConflict,
    TooManyRegistrations,
    InvalidNamespace,
    InvalidHandlerId,
    InvalidCompatVersion,
    DuplicateRegistration,
}

struct RegisteredHandler {
    registration: GameQueueRegistration,
    handler: Handler,
}
struct DispatchSlot {
    task_epoch: u64,
    identity: u64,
    report: Option<HostQueueReport>,
}
#[derive(Default)]
struct QueueState {
    generation: u64,
    handlers: Vec<RegisteredHandler>,
    slots: BTreeMap<u64, DispatchSlot>,
    next_slot_identity: u64,
    notified: bool,
    rescan: bool,
}
thread_local! { static QUEUES: RefCell<QueueState> = RefCell::new(QueueState::default()); }

pub struct GameQueueRegistrar {
    handlers: Vec<RegisteredHandler>,
    first_error: Option<GameQueueRegistrationError>,
    attempted: bool,
}

impl GameQueueRegistrar {
    pub(crate) fn new() -> Self {
        Self {
            handlers: Vec::new(),
            first_error: None,
            attempted: false,
        }
    }

    pub fn register<F, Fut>(
        &mut self,
        registration: GameQueueRegistration,
        handler: F,
    ) -> Result<(), GameQueueRegistrationError>
    where
        F: Fn(GameQueueEvent) -> Fut + 'static,
        Fut: Future<Output = Result<(), GameQueueHandlerError>> + 'static,
    {
        self.attempted = true;
        if let Some(error) = self.first_error {
            return Err(error);
        }
        if let Err(error) = validate(&registration, &self.handlers) {
            self.first_error = Some(error);
            return Err(error);
        }
        self.handlers.push(RegisteredHandler {
            registration,
            handler: Rc::new(move |event| Box::pin(handler(event))),
        });
        Ok(())
    }
}

fn valid_identifier(value: &str) -> bool {
    !value.is_empty() && value.len() <= 128 && !value.contains('\0')
}
fn validate(
    registration: &GameQueueRegistration,
    existing: &[RegisteredHandler],
) -> Result<(), GameQueueRegistrationError> {
    if existing.len() >= MAX_GAME_QUEUE_REGISTRATIONS {
        return Err(GameQueueRegistrationError::TooManyRegistrations);
    }
    if !valid_identifier(&registration.namespace) {
        return Err(GameQueueRegistrationError::InvalidNamespace);
    }
    if !valid_identifier(&registration.handler_id) {
        return Err(GameQueueRegistrationError::InvalidHandlerId);
    }
    if registration.compat_version == 0 {
        return Err(GameQueueRegistrationError::InvalidCompatVersion);
    }
    if existing
        .iter()
        .any(|entry| entry.registration.namespace == registration.namespace)
    {
        return Err(GameQueueRegistrationError::DuplicateRegistration);
    }
    Ok(())
}

pub(crate) fn load_registrations(
    configure: impl FnOnce(&mut GameQueueRegistrar),
) -> Result<(), GameQueueSyncError> {
    let mut registrar = GameQueueRegistrar::new();
    configure(&mut registrar);
    if !crate::game_data::message_queue_enabled() {
        if !registrar.attempted {
            QUEUES.with(|state| {
                let mut state = state.borrow_mut();
                state.generation = 0;
                state.handlers.clear();
                state.slots.clear();
            });
            return Ok(());
        }
        return Err(GameQueueSyncError::CapabilityUnavailable);
    }
    if let Some(error) = registrar.first_error {
        return Err(map_registration_error(error));
    }
    let host_entries = registrar
        .handlers
        .iter()
        .map(|entry| HostQueueRegistration {
            namespace: entry.registration.namespace.clone(),
            handler_id: entry.registration.handler_id.clone(),
            compat_version: entry.registration.compat_version,
        })
        .collect::<Vec<_>>();
    crate::with_room_host(|host| host.managed_queue_sync_registrations(&host_entries))
        .map_err(map_sync_error)?;
    let generation = crate::async_runtime::observed_generation();
    QUEUES.with(|state| {
        let mut state = state.borrow_mut();
        state.generation = generation;
        state.handlers = registrar.handlers;
        state.slots.clear();
    });
    Ok(())
}

fn map_sync_error(error: HostQueueSyncError) -> GameQueueSyncError {
    match error {
        HostQueueSyncError::CapabilityUnavailable => GameQueueSyncError::CapabilityUnavailable,
        HostQueueSyncError::DefinitionConflict => GameQueueSyncError::DefinitionConflict,
        HostQueueSyncError::TooManyRegistrations => GameQueueSyncError::TooManyRegistrations,
        HostQueueSyncError::InvalidNamespace => GameQueueSyncError::InvalidNamespace,
        HostQueueSyncError::InvalidHandlerId => GameQueueSyncError::InvalidHandlerId,
        HostQueueSyncError::InvalidCompatVersion => GameQueueSyncError::InvalidCompatVersion,
        HostQueueSyncError::DuplicateRegistration => GameQueueSyncError::DuplicateRegistration,
    }
}
fn map_registration_error(error: GameQueueRegistrationError) -> GameQueueSyncError {
    match error {
        GameQueueRegistrationError::TooManyRegistrations => {
            GameQueueSyncError::TooManyRegistrations
        }
        GameQueueRegistrationError::InvalidNamespace => GameQueueSyncError::InvalidNamespace,
        GameQueueRegistrationError::InvalidHandlerId => GameQueueSyncError::InvalidHandlerId,
        GameQueueRegistrationError::InvalidCompatVersion => {
            GameQueueSyncError::InvalidCompatVersion
        }
        GameQueueRegistrationError::DuplicateRegistration => {
            GameQueueSyncError::DuplicateRegistration
        }
    }
}

pub fn discard_game_queues_generation() {
    QUEUES.with(|state| {
        let mut state = state.borrow_mut();
        state.generation = 0;
        state.handlers.clear();
        state.slots.clear();
        state.notified = false;
        state.rescan = false;
    });
}

pub(crate) fn detach_generation_slots() {
    QUEUES.with(|state| {
        let mut state = state.borrow_mut();
        state.generation = 0;
        state.slots.clear();
        state.notified = false;
    });
}

pub fn drive_game_queues() {
    if !crate::game_data::message_queue_enabled() {
        return;
    }
    // Managed queue handlers share the Room's async runtime. A fresh managed-
    // only Room may reach this driver before any other SDK API admitted that
    // runtime, so perform its normal shared admission only when configured.
    if !QUEUES.with(|state| !state.borrow().handlers.is_empty()) {
        return;
    }
    if !crate::async_runtime::admit_async_runtime() {
        return;
    }
    let generation = crate::async_runtime::observed_generation();
    let (active, needs_sync, registrations) = QUEUES.with(|state| {
        let mut state = state.borrow_mut();
        if generation == 0 || state.handlers.is_empty() {
            return (false, false, Vec::new());
        }
        if state.generation != generation {
            state.slots.clear();
            let registrations = state
                .handlers
                .iter()
                .map(|entry| HostQueueRegistration {
                    namespace: entry.registration.namespace.clone(),
                    handler_id: entry.registration.handler_id.clone(),
                    compat_version: entry.registration.compat_version,
                })
                .collect::<Vec<_>>();
            (true, true, registrations)
        } else {
            (true, false, Vec::new())
        }
    });
    if !active {
        return;
    }
    if needs_sync {
        if crate::with_room_host(|host| host.managed_queue_sync_registrations(&registrations))
            .is_err()
        {
            return;
        }
        QUEUES.with(|state| state.borrow_mut().generation = generation);
    }
    let retry = QUEUES.with(|state| {
        state
            .borrow()
            .slots
            .iter()
            .filter_map(|(id, slot)| {
                slot.report
                    .clone()
                    .map(|report| (HostQueueDispatchHandle(*id), slot.identity, report))
            })
            .collect::<Vec<_>>()
    });
    for (handle, identity, report) in retry {
        match crate::with_room_host(|host| host.managed_queue_complete(handle, report)) {
            Ok(())
            | Err(
                crate::HostQueueCompleteError::HandleUnknown
                | crate::HostQueueCompleteError::HandleExpired
                | crate::HostQueueCompleteError::AlreadyCompleted,
            ) => {
                QUEUES.with(|state| {
                    let mut state = state.borrow_mut();
                    if state
                        .slots
                        .get(&handle.0)
                        .is_some_and(|slot| slot.identity == identity)
                    {
                        state.slots.remove(&handle.0);
                    }
                });
            }
            Err(crate::HostQueueCompleteError::CapabilityUnavailable) => {}
        }
    }
    QUEUES.with(|state| state.borrow_mut().notified = false);
    let remaining =
        QUEUES.with(|state| MAX_GAME_QUEUE_IN_FLIGHT.saturating_sub(state.borrow().slots.len()));
    if remaining == 0 {
        return;
    }
    let messages =
        crate::with_room_host(|host| host.managed_queue_claim((remaining as u32).min(CLAIM_LIMIT)));
    let full_batch = messages.len() >= CLAIM_LIMIT as usize;
    for message in messages {
        if QUEUES.with(|state| state.borrow().slots.len() >= MAX_GAME_QUEUE_IN_FLIGHT) {
            crate::with_room_host(|host| host.managed_queue_release_dispatch(message.handle));
            continue;
        }
        let handler = QUEUES.with(|state| {
            let mut state = state.borrow_mut();
            if state.generation != generation {
                return None;
            }
            if state.slots.contains_key(&message.handle.0) {
                return Some(None);
            }
            let Some(handler) = state
                .handlers
                .iter()
                .find(|entry| entry.registration.namespace == message.namespace)
                .map(|entry| entry.handler.clone())
            else {
                return None;
            };
            let task_epoch = crate::async_runtime::current_task_epoch();
            state.next_slot_identity = state.next_slot_identity.wrapping_add(1).max(1);
            let identity = state.next_slot_identity;
            state.slots.insert(
                message.handle.0,
                DispatchSlot {
                    task_epoch,
                    identity,
                    report: None,
                },
            );
            Some(Some((handler, task_epoch, identity)))
        });
        let Some(handler) = handler else {
            crate::with_room_host(|host| host.managed_queue_release_dispatch(message.handle));
            continue;
        };
        let Some((handler, task_epoch, identity)) = handler else {
            continue;
        };
        let payload = serde_json::from_slice::<Value>(&message.payload_json)
            .ok()
            .filter(Value::is_object);
        let Some(payload) = payload else {
            QUEUES.with(|state| {
                if let Some(slot) = state.borrow_mut().slots.get_mut(&message.handle.0) {
                    slot.report = Some(HostQueueReport::Failed("invalid_payload".to_string()));
                }
            });
            continue;
        };
        let event = GameQueueEvent {
            namespace: message.namespace,
            message_id: message.message_id,
            payload,
            visible_until_millis: message.visible_until_millis,
        };
        let handle = message.handle;
        let spawned = crate::spawn_local(async move {
            let result = (handler)(event).await;
            let current_generation = crate::async_runtime::observed_generation();
            let current_epoch = crate::async_runtime::current_task_epoch();
            if current_generation == generation && current_epoch == task_epoch {
                let report = match result {
                    Ok(()) => HostQueueReport::Success,
                    Err(error) => HostQueueReport::Failed(
                        valid_error_code(&error.code)
                            .then_some(error.code)
                            .unwrap_or_else(|| "handler_failed".to_string()),
                    ),
                };
                QUEUES.with(|state| {
                    let mut state = state.borrow_mut();
                    if state.generation == generation {
                        if let Some(slot) = state.slots.get_mut(&handle.0) {
                            if slot.task_epoch == task_epoch && slot.identity == identity {
                                slot.report = Some(report);
                            }
                        }
                    }
                });
            }
        });
        if !spawned {
            if crate::async_runtime::observed_generation() == generation
                && crate::async_runtime::current_task_epoch() == task_epoch
            {
                crate::with_room_host(|host| host.managed_queue_release_dispatch(handle));
                QUEUES.with(|state| {
                    let mut state = state.borrow_mut();
                    if state
                        .slots
                        .get(&handle.0)
                        .is_some_and(|slot| slot.identity == identity)
                    {
                        state.slots.remove(&handle.0);
                    }
                });
            }
        }
    }
    // A full batch can represent a longer Host backlog. Rescan on the next tick
    // without introducing another poll stream or an unbounded drain loop.
    if full_batch {
        QUEUES.with(|state| state.borrow_mut().rescan = true);
    } else {
        QUEUES.with(|state| state.borrow_mut().rescan = false);
    }
}

pub(crate) fn wants_notifications() -> bool {
    crate::game_data::message_queue_enabled()
        && QUEUES.with(|state| !state.borrow().handlers.is_empty())
}

pub(crate) fn notify() {
    QUEUES.with(|state| state.borrow_mut().notified = true);
}

pub(crate) fn request_rescan() {
    QUEUES.with(|state| state.borrow_mut().rescan = true);
}

fn valid_error_code(code: &str) -> bool {
    let bytes = code.as_bytes();
    !bytes.is_empty()
        && bytes.len() <= 64
        && bytes[0].is_ascii_lowercase()
        && bytes[1..]
            .iter()
            .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || *byte == b'_')
}

#[doc(hidden)]
pub fn log_sync_error(error: GameQueueSyncError) {
    let message = match error {
        GameQueueSyncError::CapabilityUnavailable => "capability-unavailable",
        GameQueueSyncError::DefinitionConflict => "definition-conflict",
        GameQueueSyncError::TooManyRegistrations => "too-many-registrations",
        GameQueueSyncError::InvalidNamespace => "invalid-namespace",
        GameQueueSyncError::InvalidHandlerId => "invalid-handler-id",
        GameQueueSyncError::InvalidCompatVersion => "invalid-compat-version",
        GameQueueSyncError::DuplicateRegistration => "duplicate-registration",
    };
    let _ = std::panic::catch_unwind(|| crate::with_room_host(|host| host.log("error", message)));
}

#[cfg(test)]
pub(crate) fn valid_code_for_test(code: &str) -> bool {
    valid_error_code(code)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::async_runtime::SOURCE_MANAGED_QUEUE;
    use crate::{HostDispatchedMessage, HostQueueCompleteError};
    use std::{
        collections::VecDeque,
        sync::{
            Arc, Mutex,
            atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering},
        },
        task::Waker,
    };

    #[derive(Default)]
    struct QueueHost {
        generation: AtomicU64,
        next_handle: AtomicU64,
        messages: Mutex<VecDeque<HostDispatchedMessage>>,
        reports: Mutex<Vec<(HostQueueDispatchHandle, HostQueueReport)>>,
        released: Mutex<Vec<HostQueueDispatchHandle>>,
        claim_limits: Mutex<Vec<u32>>,
        complete_failures: AtomicUsize,
        complete_attempts: AtomicUsize,
        sync_calls: AtomicUsize,
        claim_calls: AtomicUsize,
        runtime_poll_calls: AtomicUsize,
        send_rescan: AtomicBool,
        send_source_three: AtomicBool,
    }

    impl QueueHost {
        fn push(&self, namespace: &str, payload: &[u8]) -> HostQueueDispatchHandle {
            let id = self.next_handle.fetch_add(1, Ordering::SeqCst) + 1;
            let handle = HostQueueDispatchHandle(id);
            self.messages
                .lock()
                .unwrap()
                .push_back(HostDispatchedMessage {
                    handle,
                    namespace: namespace.into(),
                    message_id: format!("message-{id}"),
                    payload_json: payload.to_vec(),
                    visible_until_millis: 100,
                });
            handle
        }
    }

    impl crate::RoomHost for QueueHost {
        fn log(&self, _: &str, _: &str) {}
        fn broadcast(&self, _: crate::RoomChannel, _: &str, _: &[u8]) {}
        fn send(&self, _: crate::RoomChannel, _: &str, _: &str, _: &[u8]) {}
        fn set_state(&self, _: &[u8]) {}
        fn patch_state(&self, _: &[u8]) {}
        fn lock_room(&self) {}
        fn release_room(&self) {}
        fn close_room(&self, _: &str) {}
        fn random_u64(&self) -> u64 {
            1
        }
        fn unix_time_millis(&self) -> i64 {
            1
        }
        fn async_runtime_poll(&self, limit: u32) -> crate::CompletionBatch {
            self.runtime_poll_calls.fetch_add(1, Ordering::SeqCst);
            let source_three = limit > 0 && self.send_source_three.swap(false, Ordering::SeqCst);
            crate::CompletionBatch {
                generation: self.generation.load(Ordering::SeqCst).max(1),
                rescan: limit > 0 && self.send_rescan.swap(false, Ordering::SeqCst),
                events: if source_three {
                    vec![crate::Completion {
                        source: SOURCE_MANAGED_QUEUE,
                        operation_id: 42,
                    }]
                } else {
                    Vec::new()
                },
            }
        }
        fn managed_queue_sync_registrations(
            &self,
            _: &[HostQueueRegistration],
        ) -> Result<(), HostQueueSyncError> {
            self.sync_calls.fetch_add(1, Ordering::SeqCst);
            Ok(())
        }
        fn managed_queue_claim(&self, limit: u32) -> Vec<HostDispatchedMessage> {
            self.claim_calls.fetch_add(1, Ordering::SeqCst);
            self.claim_limits.lock().unwrap().push(limit);
            let mut messages = self.messages.lock().unwrap();
            (0..limit.min(16))
                .filter_map(|_| messages.pop_front())
                .collect()
        }
        fn managed_queue_complete(
            &self,
            handle: HostQueueDispatchHandle,
            report: HostQueueReport,
        ) -> Result<(), HostQueueCompleteError> {
            self.complete_attempts.fetch_add(1, Ordering::SeqCst);
            if self
                .complete_failures
                .fetch_update(Ordering::SeqCst, Ordering::SeqCst, |remaining| {
                    remaining.checked_sub(1)
                })
                .is_ok()
            {
                return Err(HostQueueCompleteError::CapabilityUnavailable);
            }
            self.reports.lock().unwrap().push((handle, report));
            Ok(())
        }
        fn managed_queue_release_dispatch(&self, handle: HostQueueDispatchHandle) {
            self.released.lock().unwrap().push(handle);
        }
    }

    fn install(host: &std::sync::Arc<QueueHost>) -> crate::game_data::MessageQueueTestGuard {
        let guard = crate::game_data::enable_message_queue_for_test();
        crate::install_room_host(host.clone());
        crate::discard_game_data_generation();
        discard_game_queues_generation();
        guard
    }

    #[test]
    fn disabled_managed_queue_sync_and_driver_make_no_host_calls() {
        let host = std::sync::Arc::new(QueueHost::default());
        crate::install_room_host(host.clone());
        crate::discard_game_data_generation();
        discard_game_queues_generation();

        let sync = load_registrations(|registrar| {
            registrar
                .register(
                    GameQueueRegistration {
                        namespace: "queue".into(),
                        handler_id: "h".into(),
                        compat_version: 1,
                    },
                    |_| async { Ok(()) },
                )
                .unwrap();
        });
        assert_eq!(sync, Err(GameQueueSyncError::CapabilityUnavailable));
        assert_eq!(load_registrations(|_| {}), Ok(()));
        assert_eq!(
            load_registrations(|registrar| {
                let _ = registrar.register(
                    GameQueueRegistration {
                        namespace: "".into(),
                        handler_id: "h".into(),
                        compat_version: 1,
                    },
                    |_| async { Ok(()) },
                );
            }),
            Err(GameQueueSyncError::CapabilityUnavailable)
        );

        let mut registrar = GameQueueRegistrar::new();
        registrar
            .register(
                GameQueueRegistration {
                    namespace: "queue".into(),
                    handler_id: "h".into(),
                    compat_version: 1,
                },
                |_| async { Ok(()) },
            )
            .unwrap();
        QUEUES.with(|state| state.borrow_mut().handlers = registrar.handlers);
        host.push("queue", br#"{}"#);
        drive_game_queues();

        assert!(!wants_notifications());
        assert_eq!(host.sync_calls.load(Ordering::SeqCst), 0);
        assert_eq!(host.claim_calls.load(Ordering::SeqCst), 0);
        assert_eq!(host.complete_attempts.load(Ordering::SeqCst), 0);
        assert_eq!(host.runtime_poll_calls.load(Ordering::SeqCst), 0);
        assert_eq!(host.messages.lock().unwrap().len(), 1);
    }
    #[test]
    fn registration_checks_utf8_bytes_and_namespace_duplicates() {
        let make = |namespace: &str| GameQueueRegistration {
            namespace: namespace.into(),
            handler_id: "h".into(),
            compat_version: 1,
        };
        let mut invalid_namespace = GameQueueRegistrar::new();
        assert!(
            invalid_namespace
                .register(make(""), |_| async { Ok(()) })
                .is_err()
        );
        assert!(
            invalid_namespace
                .register(make("x"), |_| async { Ok(()) })
                .is_err()
        );
        let mut invalid_utf8_length = GameQueueRegistrar::new();
        assert!(
            invalid_utf8_length
                .register(make(&"é".repeat(65)), |_| async { Ok(()) })
                .is_err()
        );
        let mut registrar = GameQueueRegistrar::new();
        registrar
            .register(make("queue"), |_| async { Ok(()) })
            .unwrap();
        assert_eq!(
            registrar.register(make("queue"), |_| async { Ok(()) }),
            Err(GameQueueRegistrationError::DuplicateRegistration)
        );
        let mut invalid_version = GameQueueRegistrar::new();
        assert_eq!(
            invalid_version.register(
                GameQueueRegistration {
                    namespace: "other".into(),
                    handler_id: "h".into(),
                    compat_version: 0
                },
                |_| async { Ok(()) }
            ),
            Err(GameQueueRegistrationError::InvalidCompatVersion)
        );
    }
    #[test]
    fn handler_codes_are_normalized_at_boundary() {
        assert!(valid_code_for_test("handler_failed"));
        assert!(valid_code_for_test(&format!("a{}", "b".repeat(63))));
        assert!(!valid_code_for_test("Bad"));
        assert!(!valid_code_for_test("bad-code"));
        assert!(!valid_code_for_test(&format!("a{}", "b".repeat(64))));
    }

    #[test]
    fn dispatch_waits_for_future_and_normalizes_invalid_handler_code() {
        let host = std::sync::Arc::new(QueueHost {
            complete_failures: AtomicUsize::new(1),
            ..QueueHost::default()
        });
        let _queue_guard = install(&host);
        host.generation.store(1, Ordering::SeqCst);
        let started = Arc::new(AtomicUsize::new(0));
        let started_by_handler = started.clone();
        let gate = Arc::new(AtomicBool::new(false));
        let gate_by_handler = gate.clone();
        let saved_waker = Arc::new(Mutex::new(None::<Waker>));
        let waker_by_handler = saved_waker.clone();
        let mut registrar = GameQueueRegistrar::new();
        registrar
            .register(
                GameQueueRegistration {
                    namespace: "queue".into(),
                    handler_id: "h".into(),
                    compat_version: 1,
                },
                move |event| {
                    let started = started_by_handler.clone();
                    let gate = gate_by_handler.clone();
                    let saved_waker = waker_by_handler.clone();
                    async move {
                        assert_eq!(event.payload["value"], 7);
                        started.fetch_add(1, Ordering::SeqCst);
                        std::future::poll_fn(|context| {
                            if gate.load(Ordering::SeqCst) {
                                std::task::Poll::Ready(())
                            } else {
                                *saved_waker.lock().unwrap() = Some(context.waker().clone());
                                std::task::Poll::Pending
                            }
                        })
                        .await;
                        Err(GameQueueHandlerError::new("NOT-valid"))
                    }
                },
            )
            .unwrap();
        QUEUES.with(|state| {
            let mut state = state.borrow_mut();
            state.handlers = registrar.handlers;
            state.generation = 0;
        });
        host.push("queue", br#"{"value":7}"#);
        crate::drive_game_data();
        drive_game_queues();
        crate::drive_game_data();
        assert_eq!(started.load(Ordering::SeqCst), 1);
        assert_eq!(host.complete_attempts.load(Ordering::SeqCst), 0);
        gate.store(true, Ordering::SeqCst);
        saved_waker.lock().unwrap().take().unwrap().wake();
        crate::drive_game_data();
        drive_game_queues();
        assert_eq!(host.complete_attempts.load(Ordering::SeqCst), 1);
        assert!(host.reports.lock().unwrap().is_empty());
        drive_game_queues();
        assert_eq!(host.complete_attempts.load(Ordering::SeqCst), 2);
        assert_eq!(started.load(Ordering::SeqCst), 1);
        assert_eq!(
            host.reports.lock().unwrap()[0].1,
            HostQueueReport::Failed("handler_failed".into())
        );
    }

    #[test]
    fn managed_only_room_admits_shared_runtime_before_first_dispatch() {
        let host = std::sync::Arc::new(QueueHost::default());
        let _queue_guard = install(&host);
        host.generation.store(1, Ordering::SeqCst);
        let called = Arc::new(AtomicBool::new(false));
        let called_by_handler = called.clone();
        let mut registrar = GameQueueRegistrar::new();
        registrar
            .register(
                GameQueueRegistration {
                    namespace: "queue".into(),
                    handler_id: "h".into(),
                    compat_version: 1,
                },
                move |_| {
                    let called = called_by_handler.clone();
                    async move {
                        called.store(true, Ordering::SeqCst);
                        Ok(())
                    }
                },
            )
            .unwrap();
        QUEUES.with(|state| {
            let mut state = state.borrow_mut();
            state.handlers = registrar.handlers;
            state.generation = 0;
        });
        host.push("queue", br#"{}"#);

        // No observe_generation(), spawn_local(), GameData drive, or other
        // admission occurs before the managed queue lifecycle tick.
        drive_game_queues();
        crate::drive_game_data();
        drive_game_queues();

        assert!(called.load(Ordering::SeqCst));
        assert_eq!(host.reports.lock().unwrap().len(), 1);
        assert_eq!(host.reports.lock().unwrap()[0].1, HostQueueReport::Success);
    }

    #[test]
    fn invalid_payload_skips_handler_and_unknown_namespace_releases() {
        let host = std::sync::Arc::new(QueueHost::default());
        let _queue_guard = install(&host);
        host.generation.store(1, Ordering::SeqCst);
        let called = std::sync::Arc::new(AtomicBool::new(false));
        let called_by_handler = called.clone();
        let mut registrar = GameQueueRegistrar::new();
        registrar
            .register(
                GameQueueRegistration {
                    namespace: "queue".into(),
                    handler_id: "h".into(),
                    compat_version: 1,
                },
                move |_| {
                    let called = called_by_handler.clone();
                    async move {
                        called.store(true, Ordering::SeqCst);
                        Ok(())
                    }
                },
            )
            .unwrap();
        QUEUES.with(|state| {
            let mut state = state.borrow_mut();
            state.handlers = registrar.handlers;
            state.generation = 0;
        });
        host.push("queue", b"null");
        host.push("unknown", br#"{}"#);
        crate::drive_game_data();
        drive_game_queues();
        assert_eq!(host.released.lock().unwrap().len(), 1);
        drive_game_queues();
        assert_eq!(
            host.reports.lock().unwrap()[0].1,
            HostQueueReport::Failed("invalid_payload".into())
        );
        assert!(!called.load(Ordering::SeqCst));
    }

    #[test]
    fn dispatches_share_the_32_task_budget_and_claim_at_most_16_each_tick() {
        let host = std::sync::Arc::new(QueueHost::default());
        let _queue_guard = install(&host);
        host.generation.store(1, Ordering::SeqCst);
        let mut registrar = GameQueueRegistrar::new();
        for index in 0..32 {
            registrar
                .register(
                    GameQueueRegistration {
                        namespace: format!("queue-{index}"),
                        handler_id: "h".into(),
                        compat_version: 1,
                    },
                    |_| async {
                        std::future::pending::<()>().await;
                        Ok(())
                    },
                )
                .unwrap();
            host.push(&format!("queue-{index}"), br#"{}"#);
        }
        QUEUES.with(|state| {
            let mut state = state.borrow_mut();
            state.handlers = registrar.handlers;
            state.generation = 0;
        });
        crate::drive_game_data();
        drive_game_queues();
        crate::drive_game_data();
        drive_game_queues();
        assert_eq!(
            QUEUES.with(|state| state.borrow().slots.len()),
            MAX_GAME_QUEUE_IN_FLIGHT
        );
        drive_game_queues();
        assert_eq!(*host.claim_limits.lock().unwrap(), vec![16, 16]);
    }

    #[test]
    fn generation_detach_drops_old_future_without_reporting_reused_handle() {
        let host = std::sync::Arc::new(QueueHost::default());
        let _queue_guard = install(&host);
        host.generation.store(1, Ordering::SeqCst);
        let dropped = std::sync::Arc::new(AtomicBool::new(false));
        struct DropMark(std::sync::Arc<AtomicBool>);
        impl Drop for DropMark {
            fn drop(&mut self) {
                self.0.store(true, Ordering::SeqCst);
            }
        }
        let mark = dropped.clone();
        let mut registrar = GameQueueRegistrar::new();
        registrar
            .register(
                GameQueueRegistration {
                    namespace: "queue".into(),
                    handler_id: "h".into(),
                    compat_version: 1,
                },
                move |_| {
                    let mark = mark.clone();
                    async move {
                        let _mark = DropMark(mark);
                        std::future::pending::<()>().await;
                        Ok(())
                    }
                },
            )
            .unwrap();
        QUEUES.with(|state| {
            let mut state = state.borrow_mut();
            state.handlers = registrar.handlers;
            state.generation = 0;
        });
        let old_handle = host.push("queue", br#"{}"#);
        crate::drive_game_data();
        drive_game_queues();
        crate::drive_game_data();
        host.generation.store(2, Ordering::SeqCst);
        crate::drive_game_data();
        assert!(dropped.load(Ordering::SeqCst));
        host.next_handle.store(old_handle.0 - 1, Ordering::SeqCst);
        let reused = host.push("queue", br#"{}"#);
        assert_eq!(reused, old_handle);
        drive_game_queues();
        crate::drive_game_data();
        drive_game_queues();
        assert!(host.reports.lock().unwrap().is_empty());
        assert!(host.released.lock().unwrap().is_empty());
    }

    #[test]
    fn same_generation_local_detach_invalidates_old_slot_ticket() {
        let host = Arc::new(QueueHost::default());
        let _queue_guard = install(&host);
        host.generation.store(1, Ordering::SeqCst);
        let dropped = Arc::new(AtomicBool::new(false));
        struct DropMark(Arc<AtomicBool>);
        impl Drop for DropMark {
            fn drop(&mut self) {
                self.0.store(true, Ordering::SeqCst);
            }
        }
        let mark = dropped.clone();
        let mut registrar = GameQueueRegistrar::new();
        registrar
            .register(
                GameQueueRegistration {
                    namespace: "queue".into(),
                    handler_id: "h".into(),
                    compat_version: 1,
                },
                move |_| {
                    let mark = mark.clone();
                    async move {
                        let _mark = DropMark(mark);
                        std::future::pending::<()>().await;
                        Ok(())
                    }
                },
            )
            .unwrap();
        QUEUES.with(|state| {
            let mut state = state.borrow_mut();
            state.handlers = registrar.handlers;
            state.generation = 0;
        });
        let handle = host.push("queue", br#"{}"#);
        crate::drive_game_data();
        drive_game_queues();
        crate::drive_game_data();

        // A local executor detach can happen while Host generation stays 1.
        crate::async_runtime::detach_generation();
        assert!(dropped.load(Ordering::SeqCst));
        host.next_handle.store(handle.0 - 1, Ordering::SeqCst);
        assert_eq!(host.push("queue", br#"{}"#), handle);
        crate::drive_game_data();
        drive_game_queues();
        crate::drive_game_data();
        drive_game_queues();
        assert!(host.reports.lock().unwrap().is_empty());
        assert!(host.released.lock().unwrap().is_empty());
        assert_eq!(QUEUES.with(|state| state.borrow().slots.len()), 1);
    }

    #[test]
    fn queue_dispatch_is_released_when_shared_task_budget_is_full() {
        let host = Arc::new(QueueHost::default());
        let _queue_guard = install(&host);
        host.generation.store(1, Ordering::SeqCst);
        let mut registrar = GameQueueRegistrar::new();
        registrar
            .register(
                GameQueueRegistration {
                    namespace: "queue".into(),
                    handler_id: "h".into(),
                    compat_version: 1,
                },
                |_| async { Ok(()) },
            )
            .unwrap();
        QUEUES.with(|state| {
            let mut state = state.borrow_mut();
            state.handlers = registrar.handlers;
            state.generation = 0;
        });
        crate::drive_game_data();
        for _ in 0..crate::async_runtime::MAX_ASYNC_TASKS {
            assert!(crate::spawn_local(std::future::pending::<()>()));
        }
        let handle = host.push("queue", br#"{}"#);
        drive_game_queues();
        assert_eq!(*host.released.lock().unwrap(), vec![handle]);
        assert!(QUEUES.with(|state| state.borrow().slots.is_empty()));
    }

    #[test]
    fn shared_rescan_and_source_three_do_not_panic_or_enter_game_data_ready_queue() {
        let host = Arc::new(QueueHost {
            send_rescan: AtomicBool::new(true),
            send_source_three: AtomicBool::new(true),
            ..QueueHost::default()
        });
        let _queue_guard = install(&host);
        host.generation.store(1, Ordering::SeqCst);
        let mut registrar = GameQueueRegistrar::new();
        registrar
            .register(
                GameQueueRegistration {
                    namespace: "queue".into(),
                    handler_id: "h".into(),
                    compat_version: 1,
                },
                |_| async { Ok(()) },
            )
            .unwrap();
        QUEUES.with(|state| {
            let mut state = state.borrow_mut();
            state.handlers = registrar.handlers;
            state.generation = 0;
        });
        host.push("queue", br#"{}"#);
        crate::drive_game_data();
        assert_eq!(crate::async_runtime::ready_event_count(), 0);
        drive_game_queues();
        assert_eq!(host.claim_limits.lock().unwrap().as_slice(), &[16]);
    }
}
