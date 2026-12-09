//! Game minute periodic handlers.

use std::{cell::RefCell, collections::BTreeMap, future::Future, pin::Pin, sync::Arc};

use crate::game_lifecycle_bindings::builda::game_lifecycle::game_lifecycle_api::{
    self, CatchUpMode, CompleteError, DispatchHandle, DispatchedEvent, FailureDetail, HandlerKind,
    HandlerReport, Period, Registration, SyncError,
};

pub const SOURCE_GAME_LIFECYCLE: u32 = 2;
pub const MAX_GAME_LIFECYCLE_KEY_BYTES: usize = 128;
pub const MAX_GAME_LIFECYCLE_REGISTRATIONS: usize = 32;
pub const MAX_GAME_LIFECYCLE_DISPATCHES: usize = 64;
pub const MAX_GAME_LIFECYCLE_CLAIM: u32 = 16;

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum GameLifecyclePeriod {
    Minute1,
    Minute2,
    Minute5,
    Minute10,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum GameLifecycleCatchUp {
    Latest,
    Each,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum GameLifecycleKind {
    Refresh,
    Settlement,
}

#[derive(Debug, Clone)]
pub struct GameLifecycleRegistration {
    pub period: GameLifecyclePeriod,
    pub key: String,
    pub catch_up: GameLifecycleCatchUp,
    pub kind: GameLifecycleKind,
}

#[derive(Debug, Clone)]
pub struct GameLifecycleEvent {
    pub period: GameLifecyclePeriod,
    pub key: String,
    pub kind: GameLifecycleKind,
    pub event_id: String,
    pub scheduled_at_millis: i64,
}

/// Business or recoverable handler failure. Return `Err` instead of confirming success.
/// Treat outcome-unknown writes as failure here until the business path is idempotently resolved.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GameLifecycleHandlerError {
    pub code: String,
    pub reason: Option<String>,
}

impl GameLifecycleHandlerError {
    pub fn new(code: impl Into<String>) -> Self {
        Self {
            code: code.into(),
            reason: None,
        }
    }

    pub fn with_reason(mut self, reason: impl Into<String>) -> Self {
        self.reason = Some(reason.into());
        self
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum GameLifecycleRegistrationError {
    InvalidDeclaration(String),
    LimitExceeded,
    IdentityMismatch,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum GameLifecycleSyncError {
    CapabilityUnavailable,
    TooManyRegistrations,
    InvalidKey,
    DuplicateRegistration,
    UnsupportedPeriod,
    CatchUpKindMismatch,
}

type HandlerFn = Arc<
    dyn Fn(
            GameLifecycleEvent,
        ) -> Pin<Box<dyn Future<Output = Result<(), GameLifecycleHandlerError>>>>
        + Send
        + Sync,
>;

struct RegistrationRecord {
    entry: GameLifecycleRegistration,
    handler: HandlerFn,
}

struct DispatchSlot {
    pending_report: Option<HandlerReport>,
}

struct Driver {
    registrations: BTreeMap<(GameLifecyclePeriod, String), RegistrationRecord>,
    dispatches: BTreeMap<u64, DispatchSlot>,
    dirty: bool,
}

impl Driver {
    fn new() -> Self {
        Self {
            registrations: BTreeMap::new(),
            dispatches: BTreeMap::new(),
            dirty: false,
        }
    }
}

thread_local! {
    static DRIVER: RefCell<Driver> = RefCell::new(Driver::new());
}

fn with_driver<T>(operation: impl FnOnce(&mut Driver) -> T) -> T {
    DRIVER.with(|driver| operation(&mut driver.borrow_mut()))
}

pub fn key_byte_length(key: &str) -> usize {
    key.as_bytes().len()
}

fn validate_registration(entry: &GameLifecycleRegistration) -> Result<(), String> {
    let bytes = key_byte_length(&entry.key);
    if bytes == 0 || bytes > MAX_GAME_LIFECYCLE_KEY_BYTES {
        return Err(format!(
            "Game lifecycle key must be 1..={MAX_GAME_LIFECYCLE_KEY_BYTES} UTF-8 bytes"
        ));
    }
    match (entry.kind, entry.catch_up) {
        (GameLifecycleKind::Refresh, GameLifecycleCatchUp::Latest) => Ok(()),
        (GameLifecycleKind::Settlement, GameLifecycleCatchUp::Each) => Ok(()),
        _ => Err("catch-up mode does not match handler kind".into()),
    }
}

pub struct GameLifecycleRegistrar<'a> {
    driver: &'a mut Driver,
}

impl<'a> GameLifecycleRegistrar<'a> {
    pub fn register<F, Fut>(
        &mut self,
        entry: GameLifecycleRegistration,
        handler: F,
    ) -> Result<(), GameLifecycleRegistrationError>
    where
        F: Fn(GameLifecycleEvent) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<(), GameLifecycleHandlerError>> + 'static,
    {
        validate_registration(&entry)
            .map_err(GameLifecycleRegistrationError::InvalidDeclaration)?;
        let id = (entry.period, entry.key.clone());
        if self.driver.registrations.len() >= MAX_GAME_LIFECYCLE_REGISTRATIONS
            && !self.driver.registrations.contains_key(&id)
        {
            return Err(GameLifecycleRegistrationError::LimitExceeded);
        }
        if let Some(existing) = self.driver.registrations.get(&id) {
            if existing.entry.catch_up != entry.catch_up || existing.entry.kind != entry.kind {
                return Err(GameLifecycleRegistrationError::IdentityMismatch);
            }
        }
        let handler: HandlerFn = Arc::new(move |event| {
            Box::pin(handler(event))
                as Pin<Box<dyn Future<Output = Result<(), GameLifecycleHandlerError>>>>
        });
        self.driver.registrations.insert(
            id,
            RegistrationRecord {
                entry: entry.clone(),
                handler,
            },
        );
        self.driver.dirty = true;
        Ok(())
    }
}

/// Reset author table and run the shared create/restore load entry.
pub fn load_author_registrations(
    configure: impl FnOnce(&mut GameLifecycleRegistrar<'_>),
) -> Result<(), GameLifecycleSyncError> {
    with_driver(|driver| {
        driver.registrations.clear();
        driver.dirty = true;
        configure(&mut GameLifecycleRegistrar { driver });
        sync_registrations_to_host(driver)
    })
}

/// Used by exported Room glue without exposing the Host accessor to downstream crates.
pub fn log_game_lifecycle_sync_error(error: GameLifecycleSyncError) {
    crate::with_room_host(|host| {
        host.log(
            "warn",
            &format!("game lifecycle registration sync deferred: {error:?}"),
        );
    });
}

fn map_sync_error(error: SyncError) -> GameLifecycleSyncError {
    match error {
        SyncError::CapabilityUnavailable => GameLifecycleSyncError::CapabilityUnavailable,
        SyncError::TooManyRegistrations => GameLifecycleSyncError::TooManyRegistrations,
        SyncError::InvalidKey => GameLifecycleSyncError::InvalidKey,
        SyncError::DuplicateRegistration => GameLifecycleSyncError::DuplicateRegistration,
        SyncError::UnsupportedPeriod => GameLifecycleSyncError::UnsupportedPeriod,
        SyncError::CatchUpKindMismatch => GameLifecycleSyncError::CatchUpKindMismatch,
    }
}

fn sync_registrations_to_host(driver: &mut Driver) -> Result<(), GameLifecycleSyncError> {
    if !driver.dirty && driver.registrations.is_empty() {
        return Ok(());
    }
    let entries: Vec<Registration> = driver
        .registrations
        .values()
        .map(|record| to_wit_registration(&record.entry))
        .collect();
    let result =
        crate::with_room_host(|host| host.game_lifecycle_host().sync_registrations(&entries));
    match result {
        Ok(()) => {
            driver.dirty = false;
            Ok(())
        }
        Err(error) => Err(map_sync_error(error)),
    }
}

fn handler_report_from_result(result: Result<(), GameLifecycleHandlerError>) -> HandlerReport {
    match result {
        Ok(()) => HandlerReport::Success,
        Err(error) => HandlerReport::Failed(FailureDetail {
            code: error.code,
            reason: error.reason,
        }),
    }
}

pub fn drive_game_lifecycle() {
    if with_driver(|d| !d.dispatches.is_empty()) {
        let _ = crate::async_runtime::host_poll(0);
    }
    if with_driver(|d| d.dispatches.len()) >= MAX_GAME_LIFECYCLE_DISPATCHES {
        return;
    }
    let events =
        crate::with_room_host(|host| host.game_lifecycle_host().claim(MAX_GAME_LIFECYCLE_CLAIM))
            .events;
    for (index, event) in events.iter().enumerate() {
        if with_driver(|d| d.dispatches.len()) >= MAX_GAME_LIFECYCLE_DISPATCHES {
            for rest in events.iter().skip(index) {
                crate::with_room_host(|host| {
                    host.game_lifecycle_host().release_dispatch(rest.handle.id)
                });
            }
            break;
        }
        let period = from_wit_period(event.period);
        let handler = with_driver(|driver| {
            driver
                .registrations
                .get(&(period, event.key.clone()))
                .map(|record| record.handler.clone())
        });
        let Some(handler) = handler else {
            crate::with_room_host(|host| {
                host.game_lifecycle_host().release_dispatch(event.handle.id)
            });
            continue;
        };
        if with_driver(|d| d.dispatches.contains_key(&event.handle.id)) {
            continue;
        }
        let handle_id = event.handle.id;
        with_driver(|d| {
            d.dispatches.insert(
                handle_id,
                DispatchSlot {
                    pending_report: None,
                },
            );
        });
        let event_for_task = from_wit_event(event);
        let started = crate::async_runtime::spawn_local(async move {
            let outcome = (handler)(event_for_task).await;
            with_driver(|driver| {
                if let Some(slot) = driver.dispatches.get_mut(&handle_id) {
                    slot.pending_report = Some(handler_report_from_result(outcome));
                }
            });
            flush_pending_reports();
        });
        if !started {
            with_driver(|d| {
                d.dispatches.remove(&handle_id);
            });
            crate::with_room_host(|host| host.game_lifecycle_host().release_dispatch(handle_id));
        }
    }
    flush_pending_reports();
}

pub fn discard_game_lifecycle_generation() {
    let handles: Vec<u64> = with_driver(|driver| {
        let ids = driver.dispatches.keys().copied().collect::<Vec<_>>();
        driver.dispatches.clear();
        driver.dirty = !driver.registrations.is_empty();
        ids
    });
    for id in handles {
        crate::with_room_host(|host| host.game_lifecycle_host().release_dispatch(id));
    }
}

fn flush_pending_reports() {
    let pending: Vec<(u64, HandlerReport)> = with_driver(|driver| {
        driver
            .dispatches
            .iter()
            .filter_map(|(id, slot)| slot.pending_report.clone().map(|report| (*id, report)))
            .collect()
    });
    for (id, report) in pending {
        let result = crate::with_room_host(|host| host.game_lifecycle_host().complete(id, report));
        match result {
            Ok(()) => with_driver(|d| {
                d.dispatches.remove(&id);
            }),
            Err(CompleteError::HandleExpired | CompleteError::AlreadyCompleted) => {
                with_driver(|d| {
                    d.dispatches.remove(&id);
                });
            }
            Err(_) => {}
        }
    }
}

fn to_wit_registration(entry: &GameLifecycleRegistration) -> Registration {
    Registration {
        period: to_wit_period(entry.period),
        key: entry.key.clone(),
        catch_up: match entry.catch_up {
            GameLifecycleCatchUp::Latest => CatchUpMode::Latest,
            GameLifecycleCatchUp::Each => CatchUpMode::Each,
        },
        kind: match entry.kind {
            GameLifecycleKind::Refresh => HandlerKind::Refresh,
            GameLifecycleKind::Settlement => HandlerKind::Settlement,
        },
    }
}

fn to_wit_period(period: GameLifecyclePeriod) -> Period {
    match period {
        GameLifecyclePeriod::Minute1 => Period::Minute1,
        GameLifecyclePeriod::Minute2 => Period::Minute2,
        GameLifecyclePeriod::Minute5 => Period::Minute5,
        GameLifecyclePeriod::Minute10 => Period::Minute10,
    }
}

fn from_wit_period(period: Period) -> GameLifecyclePeriod {
    match period {
        Period::Minute1 => GameLifecyclePeriod::Minute1,
        Period::Minute2 => GameLifecyclePeriod::Minute2,
        Period::Minute5 => GameLifecyclePeriod::Minute5,
        Period::Minute10 => GameLifecyclePeriod::Minute10,
    }
}

fn from_wit_event(event: &DispatchedEvent) -> GameLifecycleEvent {
    GameLifecycleEvent {
        period: from_wit_period(event.period),
        key: event.key.clone(),
        kind: match event.kind {
            HandlerKind::Refresh => GameLifecycleKind::Refresh,
            HandlerKind::Settlement => GameLifecycleKind::Settlement,
        },
        event_id: event.event_id.clone(),
        scheduled_at_millis: event.scheduled_at_millis,
    }
}

mod wit_host {
    use super::*;

    pub fn sync_registrations(entries: &[Registration]) -> Result<(), SyncError> {
        game_lifecycle_api::game_lifecycle_sync_registrations(entries)
    }

    pub fn claim(limit: u32) -> game_lifecycle_api::ClaimBatch {
        game_lifecycle_api::game_lifecycle_claim(limit)
    }

    pub fn complete(id: u64, report: HandlerReport) -> Result<(), CompleteError> {
        game_lifecycle_api::game_lifecycle_complete(DispatchHandle { id }, &report)
    }

    pub fn release_dispatch(id: u64) {
        game_lifecycle_api::game_lifecycle_release_dispatch(DispatchHandle { id });
    }
}

pub struct UnsupportedGameLifecycle;

pub static UNSUPPORTED_GAME_LIFECYCLE: UnsupportedGameLifecycle = UnsupportedGameLifecycle;

pub trait GameLifecycleHost: Send + Sync {
    fn sync_registrations(&self, entries: &[Registration]) -> Result<(), SyncError>;
    fn claim(&self, limit: u32) -> game_lifecycle_api::ClaimBatch;
    fn complete(&self, id: u64, report: HandlerReport) -> Result<(), CompleteError>;
    fn release_dispatch(&self, id: u64);
}

impl GameLifecycleHost for UnsupportedGameLifecycle {
    fn sync_registrations(&self, _entries: &[Registration]) -> Result<(), SyncError> {
        Err(SyncError::CapabilityUnavailable)
    }
    fn claim(&self, _limit: u32) -> game_lifecycle_api::ClaimBatch {
        game_lifecycle_api::ClaimBatch { events: Vec::new() }
    }
    fn complete(&self, _id: u64, _report: HandlerReport) -> Result<(), CompleteError> {
        Err(CompleteError::CapabilityUnavailable)
    }
    fn release_dispatch(&self, _id: u64) {}
}

pub struct WitGameLifecycle;

pub static WIT_GAME_LIFECYCLE: WitGameLifecycle = WitGameLifecycle;

impl GameLifecycleHost for WitGameLifecycle {
    fn sync_registrations(&self, entries: &[Registration]) -> Result<(), SyncError> {
        wit_host::sync_registrations(entries)
    }
    fn claim(&self, limit: u32) -> game_lifecycle_api::ClaimBatch {
        wit_host::claim(limit)
    }
    fn complete(&self, id: u64, report: HandlerReport) -> Result<(), CompleteError> {
        wit_host::complete(id, report)
    }
    fn release_dispatch(&self, id: u64) {
        wit_host::release_dispatch(id);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn handler_err_maps_to_failed_report() {
        let report =
            handler_report_from_result(Err(GameLifecycleHandlerError::new("outcome-unknown")));
        assert!(matches!(report, HandlerReport::Failed(_)));
    }

    #[test]
    fn registration_capacity_is_a_typed_error() {
        let mut driver = Driver::new();
        let mut registrar = GameLifecycleRegistrar {
            driver: &mut driver,
        };
        for index in 0..MAX_GAME_LIFECYCLE_REGISTRATIONS {
            registrar
                .register(
                    GameLifecycleRegistration {
                        period: GameLifecyclePeriod::Minute1,
                        key: format!("key-{index}"),
                        catch_up: GameLifecycleCatchUp::Each,
                        kind: GameLifecycleKind::Settlement,
                    },
                    |_| async { Ok(()) },
                )
                .unwrap();
        }
        assert_eq!(
            registrar.register(
                GameLifecycleRegistration {
                    period: GameLifecyclePeriod::Minute1,
                    key: "overflow".into(),
                    catch_up: GameLifecycleCatchUp::Each,
                    kind: GameLifecycleKind::Settlement,
                },
                |_| async { Ok(()) }
            ),
            Err(GameLifecycleRegistrationError::LimitExceeded)
        );
    }

    #[test]
    fn unsupported_host_sync_returns_capability_error() {
        assert_eq!(
            map_sync_error(
                UNSUPPORTED_GAME_LIFECYCLE
                    .sync_registrations(&[])
                    .unwrap_err()
            ),
            GameLifecycleSyncError::CapabilityUnavailable
        );
    }

    #[test]
    fn refresh_requires_latest_catch_up() {
        let entry = GameLifecycleRegistration {
            period: GameLifecyclePeriod::Minute1,
            key: "k".into(),
            catch_up: GameLifecycleCatchUp::Each,
            kind: GameLifecycleKind::Refresh,
        };
        assert!(validate_registration(&entry).is_err());
    }
}
