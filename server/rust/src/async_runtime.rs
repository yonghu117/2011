// Ordered handle directories need no ambient random seed; scheduling uses explicit queues.
//! Host completion notifications for async Game Data and managed tasks.

use std::{
    cell::RefCell,
    collections::{BTreeMap, BTreeSet, VecDeque},
    future::Future,
    panic::{AssertUnwindSafe, catch_unwind},
    pin::Pin,
    sync::{Arc, Mutex},
    task::{Context, Poll, Wake, Waker},
};

use crate::game_data;

pub const SOURCE_GAME_DATA: u32 = 1;
pub const SOURCE_PLAYER_DATA: u32 = 4;
/// Managed queue readiness shares this notification stream and poll budget.
pub const SOURCE_MANAGED_QUEUE: u32 = 3;
pub const MAX_ASYNC_POLL: u32 = 16;
pub const MAX_ASYNC_TASKS: usize = 32;
pub const MAX_ASYNC_TASK_POLL: usize = 16;
pub const MAX_READY_QUEUE: usize = 64;
/// Host async-runtime generation `0` means unsupported; real hosts start at `1`.
pub const MIN_ASYNC_HOST_GENERATION: u64 = 1;

pub fn is_valid_async_host_generation(generation: u64) -> bool {
    generation >= MIN_ASYNC_HOST_GENERATION
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Completion {
    pub source: u32,
    pub operation_id: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CompletionBatch {
    pub generation: u64,
    pub rescan: bool,
    pub events: Vec<Completion>,
}

struct ManagedTask {
    epoch: u64,
    alive: bool,
    future: Pin<Box<dyn Future<Output = ()>>>,
    wake: Arc<WakeToken>,
}

#[derive(Debug)]
struct TaskSchedule {
    task_epoch: u64,
    ready: VecDeque<u32>,
    in_poll: BTreeSet<u32>,
    live: BTreeSet<u32>,
}

impl TaskSchedule {
    fn new() -> Self {
        Self {
            task_epoch: 1,
            ready: VecDeque::new(),
            in_poll: BTreeSet::new(),
            live: BTreeSet::new(),
        }
    }
}

struct WakeToken {
    id: u32,
    epoch: u64,
    schedule: Arc<Mutex<TaskSchedule>>,
    request_drive: Arc<dyn Fn() + Send + Sync>,
}

impl WakeToken {
    fn notify_wake(&self) {
        let mut schedule = self.schedule.lock().expect("task schedule");
        if self.epoch != schedule.task_epoch || !schedule.live.contains(&self.id) {
            return;
        }
        if schedule.ready.iter().any(|existing| *existing == self.id) {
            return;
        }
        if schedule.ready.len() >= MAX_READY_QUEUE {
            return;
        }
        schedule.ready.push_back(self.id);
        drop(schedule);
        (self.request_drive)();
    }
}

struct AsyncRuntimeState {
    host_generation: Option<u64>,
    rescan_required: bool,
    rescan_cursor: usize,
    rescan_snapshot: Vec<u64>,
    rescan_repeat: bool,
    generation_observed: bool,
    ready_queue: VecDeque<Completion>,
    fair_phase: u8,
    next_task_id: u32,
    tasks: BTreeMap<u32, ManagedTask>,
    schedule: Arc<Mutex<TaskSchedule>>,
}

impl AsyncRuntimeState {
    fn new() -> Self {
        Self {
            host_generation: None,
            rescan_required: false,
            rescan_cursor: 0,
            rescan_snapshot: Vec::new(),
            rescan_repeat: false,
            generation_observed: false,
            ready_queue: VecDeque::new(),
            fair_phase: 0,
            next_task_id: 1,
            tasks: BTreeMap::new(),
            schedule: Arc::new(Mutex::new(TaskSchedule::new())),
        }
    }

    fn live_task_count(&self) -> usize {
        let in_poll = self.schedule.lock().expect("task schedule").in_poll.len();
        self.tasks.len() + in_poll
    }
}

thread_local! {
    static RUNTIME: RefCell<AsyncRuntimeState> = RefCell::new(AsyncRuntimeState::new());
}

fn with_runtime<T>(operation: impl FnOnce(&mut AsyncRuntimeState) -> T) -> T {
    RUNTIME.with(|runtime| operation(&mut runtime.borrow_mut()))
}

fn log_async_task_panic() {
    let _ = catch_unwind(AssertUnwindSafe(|| {
        crate::with_room_host(|host| host.log("error", "User async task panicked"));
    }));
}

impl Wake for WakeToken {
    fn wake(self: Arc<Self>) {
        self.notify_wake();
    }

    fn wake_by_ref(self: &Arc<Self>) {
        self.notify_wake();
    }
}

fn waker_for(token: Arc<WakeToken>) -> Waker {
    Waker::from(token)
}

pub fn host_poll(limit: u32) -> CompletionBatch {
    let capped = limit.min(MAX_ASYNC_POLL);
    crate::with_room_host(|host| host.async_runtime_poll(capped))
}

pub fn observe_generation() -> u64 {
    let _ = admit_async_runtime();
    with_runtime(|runtime| runtime.host_generation.unwrap_or(0))
}

/// Returns the generation already observed by the shared async poll path without polling Host.
pub(crate) fn observed_generation() -> u64 {
    with_runtime(|runtime| runtime.host_generation.unwrap_or(0))
}

/// Returns the local executor epoch without polling Host.
pub(crate) fn current_task_epoch() -> u64 {
    with_runtime(|runtime| runtime.schedule.lock().expect("task schedule").task_epoch)
}

/// Poll limit `0` and admit async-runtime only when Host reports generation >= 1.
pub fn admit_async_runtime() -> bool {
    if with_runtime(|runtime| runtime.generation_observed) {
        return with_runtime(|runtime| {
            runtime
                .host_generation
                .is_some_and(is_valid_async_host_generation)
        });
    }
    let batch = match catch_unwind(AssertUnwindSafe(|| host_poll(0))) {
        Ok(batch) => batch,
        Err(_) => return false,
    };
    if !is_valid_async_host_generation(batch.generation) {
        return false;
    }
    apply_batch(batch, false);
    true
}

pub fn is_async_runtime_supported() -> bool {
    admit_async_runtime()
}

fn apply_batch(batch: CompletionBatch, consume: bool) {
    if !is_valid_async_host_generation(batch.generation) {
        if with_runtime(|runtime| runtime.generation_observed) {
            detach_generation();
            with_runtime(|runtime| {
                runtime.host_generation = None;
            });
        }
        return;
    }
    let (detach, rescan) = with_runtime(|runtime| {
        let previous = runtime.host_generation;
        runtime.host_generation = Some(batch.generation);
        let generation_changed = if !runtime.generation_observed {
            runtime.generation_observed = true;
            false
        } else {
            previous != Some(batch.generation)
        };
        if batch.rescan {
            runtime.rescan_required = true;
            if !runtime.rescan_snapshot.is_empty() {
                runtime.rescan_repeat = true;
            }
        }
        let _ = consume;
        (generation_changed, batch.rescan)
    });
    if rescan {
        crate::managed_queue::request_rescan();
    }
    if detach {
        detach_generation();
    }
}

#[cfg(test)]
pub(crate) fn ready_event_count() -> usize {
    with_runtime(|runtime| runtime.ready_queue.len())
}

pub fn detach_generation() {
    let dropped_futures = with_runtime(|runtime| {
        let futures = std::mem::take(&mut runtime.tasks)
            .into_iter()
            .map(|(_, task)| task.future)
            .collect::<Vec<_>>();
        runtime.ready_queue.clear();
        runtime.rescan_required = false;
        runtime.rescan_cursor = 0;
        runtime.rescan_snapshot.clear();
        runtime.rescan_repeat = false;
        let mut schedule = runtime.schedule.lock().expect("task schedule");
        schedule.task_epoch = schedule.task_epoch.saturating_add(1);
        schedule.ready.clear();
        schedule.in_poll.clear();
        schedule.live.clear();
        futures
    });
    drop(dropped_futures);
    game_data::detach_async_waiters();
    crate::player_data::discard_player_data_generation();
    crate::managed_queue::detach_generation_slots();
}

/// Drop executor tasks and Host async-runtime observation at a Room generation boundary.
pub fn discard_async_runtime_generation() {
    detach_generation();
    with_runtime(|runtime| {
        runtime.host_generation = None;
        runtime.generation_observed = false;
        runtime.fair_phase = 0;
    });
}

fn request_rescan() {
    with_runtime(|runtime| {
        runtime.rescan_required = true;
        if !runtime.rescan_snapshot.is_empty() {
            runtime.rescan_repeat = true;
        }
    });
}

/// When deferred transform backlog is full, schedule a rescan instead of dropping work.
pub(crate) fn request_game_data_rescan() {
    request_rescan();
    crate::with_room_host(|host| host.request_drive());
}

fn enqueue_ready(event: Completion) {
    if event.source == SOURCE_PLAYER_DATA {
        crate::player_data::notify(event.operation_id);
        return;
    }
    // Lifecycle dispatches are claimed separately from Game Data readiness.
    if event.source == SOURCE_MANAGED_QUEUE {
        crate::managed_queue::notify();
        return;
    }
    if event.source != SOURCE_GAME_DATA {
        return;
    }
    with_runtime(|runtime| {
        if runtime.ready_queue.iter().any(|existing| {
            existing.source == event.source && existing.operation_id == event.operation_id
        }) {
            return;
        }
        if runtime.ready_queue.len() >= MAX_READY_QUEUE {
            runtime.rescan_required = true;
            if !runtime.rescan_snapshot.is_empty() {
                runtime.rescan_repeat = true;
            }
            return;
        }
        runtime.ready_queue.push_back(event);
    });
}

fn ingest_host_completions() {
    if !with_runtime(|runtime| runtime.generation_observed) {
        let batch = catch_unwind(AssertUnwindSafe(|| host_poll(0))).unwrap_or(CompletionBatch {
            generation: 0,
            rescan: false,
            events: Vec::new(),
        });
        apply_batch(batch, false);
        return;
    }
    let should_poll = crate::player_data::has_pending() || game_data::has_async_interest()
        || crate::managed_queue::wants_notifications()
        || with_runtime(|runtime| runtime.rescan_required)
        || with_runtime(|runtime| !runtime.ready_queue.is_empty())
        || game_data::legacy_queue_nonempty();
    if !should_poll {
        return;
    }
    let batch = match catch_unwind(AssertUnwindSafe(|| host_poll(MAX_ASYNC_POLL))) {
        Ok(batch) => batch,
        Err(_) => {
            game_data::fail_open_async_interest_host_poll();
            return;
        }
    };
    let events = batch.events.clone();
    apply_batch(batch, true);
    for event in events {
        enqueue_ready(event);
    }
}

fn drive_one_ready(callbacks: usize) -> (usize, bool) {
    let event = with_runtime(|runtime| runtime.ready_queue.pop_front());
    let Some(event) = event else {
        return (callbacks, false);
    };
    if event.source != SOURCE_GAME_DATA || !game_data::has_slot(event.operation_id) {
        return (callbacks, false);
    }
    (
        game_data::drive_notified(event.operation_id, callbacks),
        true,
    )
}

fn drive_one_rescan(callbacks: usize) -> (usize, bool) {
    let id = with_runtime(|runtime| {
        if !runtime.rescan_required {
            return None;
        }
        if runtime.rescan_snapshot.is_empty() {
            runtime.rescan_snapshot = game_data::async_interest_ids();
            runtime.rescan_cursor = 0;
        }
        if runtime.rescan_snapshot.is_empty() {
            runtime.rescan_required = false;
            runtime.rescan_repeat = false;
            return None;
        }
        if runtime.rescan_cursor >= runtime.rescan_snapshot.len() {
            runtime.rescan_snapshot.clear();
            runtime.rescan_cursor = 0;
            if runtime.rescan_repeat {
                runtime.rescan_repeat = false;
                runtime.rescan_required = true;
            } else {
                runtime.rescan_required = false;
            }
            return None;
        }
        let id = runtime.rescan_snapshot[runtime.rescan_cursor];
        runtime.rescan_cursor += 1;
        Some(id)
    });
    let Some(id) = id else {
        return (callbacks, false);
    };
    if !game_data::has_slot(id) {
        return (callbacks, false);
    }
    (game_data::drive_notified(id, callbacks), true)
}

fn sync_host_generation() {
    if !with_runtime(|runtime| runtime.generation_observed) {
        return;
    }
    let batch = match catch_unwind(AssertUnwindSafe(|| host_poll(0))) {
        Ok(batch) => batch,
        Err(_) => return,
    };
    apply_batch(batch, false);
}

/// Fair shared budget: legacy pending, async ready queue, and rescan rotate per poll slot.
pub fn drive_game_data_tick() {
    sync_host_generation();
    game_data::begin_retained_drive_snapshot();
    ingest_host_completions();
    let mut polls = 0usize;
    let mut callbacks = game_data::MAX_CALLBACKS;
    let mut idle_rounds = 0u8;
    while polls < game_data::MAX_TRANSITIONS {
        let phase = with_runtime(|runtime| runtime.fair_phase);
        let (next_callbacks, progressed) = match phase {
            0 => game_data::drive_one_legacy(callbacks),
            1 => drive_one_ready(callbacks),
            2 => drive_one_rescan(callbacks),
            3 => game_data::drive_one_retained(callbacks),
            _ => (callbacks, false),
        };
        callbacks = next_callbacks;
        with_runtime(|runtime| runtime.fair_phase = (phase + 1) % 4);
        if progressed {
            polls += 1;
            idle_rounds = 0;
        } else {
            idle_rounds += 1;
            if idle_rounds >= 4 {
                break;
            }
        }
    }
    crate::player_data::drive_player_data();
    poll_ready_tasks();
}

struct TaskPollUnit {
    id: u32,
    epoch: u64,
    wake: Arc<WakeToken>,
    future: Pin<Box<dyn Future<Output = ()>>>,
}

fn take_task_for_poll(id: u32) -> Option<TaskPollUnit> {
    with_runtime(|runtime| {
        let mut schedule = runtime.schedule.lock().expect("task schedule");
        if schedule.in_poll.len() >= MAX_ASYNC_TASKS {
            return None;
        }
        let task = runtime.tasks.remove(&id)?;
        if !task.alive || task.epoch != schedule.task_epoch {
            return None;
        }
        schedule.in_poll.insert(id);
        Some(TaskPollUnit {
            id,
            epoch: task.epoch,
            wake: task.wake,
            future: task.future,
        })
    })
}

fn finish_task_poll(
    schedule: &Arc<Mutex<TaskSchedule>>,
    id: u32,
    epoch: u64,
    wake: Arc<WakeToken>,
    future: Option<Pin<Box<dyn Future<Output = ()>>>>,
    drop_live: bool,
) {
    let mut locked = schedule.lock().expect("task schedule");
    locked.in_poll.remove(&id);
    if drop_live {
        locked.live.remove(&id);
        return;
    }
    let Some(future) = future else { return };
    if epoch != locked.task_epoch {
        locked.live.remove(&id);
        return;
    }
    drop(locked);
    with_runtime(|runtime| {
        runtime.tasks.insert(
            id,
            ManagedTask {
                epoch,
                alive: true,
                future,
                wake,
            },
        );
    });
}

fn poll_ready_tasks() {
    for _ in 0..MAX_ASYNC_TASK_POLL {
        let popped = with_runtime(|runtime| {
            let id = runtime
                .schedule
                .lock()
                .expect("task schedule")
                .ready
                .pop_front()?;
            Some((id, runtime.schedule.clone()))
        });
        let Some((id, schedule)) = popped else { break };
        let Some(mut unit) = take_task_for_poll(id) else {
            continue;
        };
        let waker = waker_for(unit.wake.clone());
        let mut context = Context::from_waker(&waker);
        let poll_result =
            catch_unwind(AssertUnwindSafe(|| unit.future.as_mut().poll(&mut context)));
        match poll_result {
            Ok(Poll::Ready(())) => {
                finish_task_poll(&schedule, unit.id, unit.epoch, unit.wake, None, true);
            }
            Ok(Poll::Pending) => {
                finish_task_poll(
                    &schedule,
                    unit.id,
                    unit.epoch,
                    unit.wake,
                    Some(unit.future),
                    false,
                );
            }
            Err(_) => {
                log_async_task_panic();
                finish_task_poll(&schedule, unit.id, unit.epoch, unit.wake, None, true);
            }
        }
    }
}

pub fn spawn_local(future: impl Future<Output = ()> + 'static) -> bool {
    if !admit_async_runtime() {
        return false;
    }
    let spawned = with_runtime(|runtime| {
        if runtime.live_task_count() >= MAX_ASYNC_TASKS {
            return None;
        }
        let id = runtime.next_task_id;
        runtime.next_task_id = runtime.next_task_id.saturating_add(1);
        let epoch = runtime.schedule.lock().expect("task schedule").task_epoch;
        let schedule = runtime.schedule.clone();
        let wake = Arc::new(WakeToken {
            id,
            epoch,
            schedule: schedule.clone(),
            request_drive: crate::capture_async_waker(),
        });
        runtime
            .schedule
            .lock()
            .expect("task schedule")
            .live
            .insert(id);
        runtime.tasks.insert(
            id,
            ManagedTask {
                epoch,
                alive: true,
                future: Box::pin(future),
                wake: wake.clone(),
            },
        );
        Some(wake)
    });
    if let Some(wake) = spawned {
        wake.notify_wake();
        true
    } else {
        false
    }
}

pub(crate) struct WitAsyncRuntime;

impl WitAsyncRuntime {
    pub(crate) fn poll(&self, limit: u32) -> CompletionBatch {
        use crate::async_runtime_bindings::builda::async_runtime::async_runtime_api;
        let batch = async_runtime_api::async_runtime_poll(limit);
        CompletionBatch {
            generation: batch.generation,
            rescan: batch.rescan,
            events: batch
                .events
                .into_iter()
                .map(|event| Completion {
                    source: event.source,
                    operation_id: event.operation_id,
                })
                .collect(),
        }
    }
}

pub(crate) static WIT_ASYNC_RUNTIME: WitAsyncRuntime = WitAsyncRuntime;

pub(crate) struct UnsupportedAsyncRuntime;

impl UnsupportedAsyncRuntime {
    pub(crate) fn poll(&self, limit: u32) -> CompletionBatch {
        let _ = limit;
        CompletionBatch {
            generation: with_runtime(|runtime| runtime.host_generation.unwrap_or(0)),
            rescan: false,
            events: Vec::new(),
        }
    }
}

pub(crate) static UNSUPPORTED_ASYNC_RUNTIME: UnsupportedAsyncRuntime = UnsupportedAsyncRuntime;

#[cfg(test)]
#[test]
fn host_rescan_during_active_snapshot_schedules_repeat_round() {
    with_runtime(|runtime| {
        runtime.rescan_snapshot = vec![42];
        runtime.rescan_required = true;
        runtime.rescan_repeat = false;
    });
    request_rescan();
    assert!(with_runtime(
        |runtime| runtime.rescan_required && runtime.rescan_repeat
    ));
}

#[cfg(test)]
#[test]
fn ready_queue_overflow_schedules_rescan_without_reentrant_runtime_borrow() {
    with_runtime(|runtime| {
        runtime.ready_queue.clear();
        runtime.rescan_required = false;
        for operation_id in 0..MAX_READY_QUEUE as u64 {
            runtime.ready_queue.push_back(Completion {
                source: SOURCE_GAME_DATA,
                operation_id,
            });
        }
    });
    enqueue_ready(Completion {
        source: SOURCE_GAME_DATA,
        operation_id: 99,
    });
    assert!(with_runtime(|runtime| {
        runtime.rescan_required && runtime.ready_queue.len() == MAX_READY_QUEUE
    }));
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{RoomChannel, RoomHost, game_data::GameDataHost, install_room_host};
    use std::{
        cell::Cell,
        sync::{Arc, Mutex},
    };

    struct GenHost {
        generation: Mutex<u64>,
    }

    impl RoomHost for GenHost {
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
        fn game_data_host(&self) -> &dyn GameDataHost {
            &game_data::UNSUPPORTED_GAME_DATA
        }
        fn async_runtime_poll(&self, limit: u32) -> CompletionBatch {
            let _ = limit;
            CompletionBatch {
                generation: *self.generation.lock().expect("generation"),
                rescan: false,
                events: vec![],
            }
        }
    }

    #[test]
    fn discard_generation_restores_spawn_capacity_before_next_tick() {
        let host = Arc::new(GenHost {
            generation: Mutex::new(1),
        });
        install_room_host(host.clone());
        game_data::discard_game_data_generation();
        for _ in 0..32 {
            assert!(spawn_local(async { std::future::pending::<()>().await }));
        }
        assert!(!spawn_local(async {}));
        game_data::discard_game_data_generation();
        *host.generation.lock().expect("generation") = 2;
        for _ in 0..32 {
            assert!(spawn_local(async { std::future::pending::<()>().await }));
        }
        assert_eq!(observe_generation(), 2);
    }

    #[test]
    fn host_generation_zero_invalidates_async_runtime_until_nonzero() {
        let host = Arc::new(GenHost {
            generation: Mutex::new(1),
        });
        install_room_host(host.clone());
        game_data::discard_game_data_generation();
        assert!(admit_async_runtime());
        assert!(spawn_local(async {}));
        *host.generation.lock().expect("generation") = 0;
        drive_game_data_tick();
        assert!(!is_async_runtime_supported());
        assert!(!spawn_local(async {}));
        *host.generation.lock().expect("generation") = 3;
        drive_game_data_tick();
        assert!(admit_async_runtime());
        assert!(spawn_local(async {}));
    }

    #[test]
    fn generation_change_detaches_tasks() {
        let host = Arc::new(GenHost {
            generation: Mutex::new(1),
        });
        install_room_host(host.clone());
        game_data::discard_game_data_generation();
        assert_eq!(observe_generation(), 1);
        assert!(spawn_local(async {
            std::future::pending::<()>().await;
        }));
        *host.generation.lock().expect("generation") = 2;
        drive_game_data_tick();
        assert!(with_runtime(|runtime| {
            runtime.tasks.is_empty()
                && runtime
                    .schedule
                    .lock()
                    .expect("task schedule")
                    .in_poll
                    .is_empty()
        }));
    }

    #[test]
    fn poll_task_outside_runtime_borrow_allows_nested_spawn() {
        install_room_host(Arc::new(GenHost {
            generation: Mutex::new(1),
        }));
        game_data::discard_game_data_generation();
        let _ = observe_generation();
        let nested_ok = Arc::new(Cell::new(false));
        let nested_ok_capture = nested_ok.clone();
        assert!(spawn_local(async move {
            let first = std::future::ready(());
            let () = first.await;
            nested_ok_capture.set(spawn_local(async {}));
        }));
        for _ in 0..4 {
            drive_game_data_tick();
        }
        assert!(nested_ok.get());
    }

    struct WaitFlag(Arc<Cell<bool>>);

    impl Future for WaitFlag {
        type Output = ();

        fn poll(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<Self::Output> {
            if self.0.get() {
                Poll::Ready(())
            } else {
                Poll::Pending
            }
        }
    }

    #[test]
    fn woken_tail_task_runs_without_scanning_all_pending() {
        install_room_host(Arc::new(GenHost {
            generation: Mutex::new(1),
        }));
        game_data::discard_game_data_generation();
        let _ = observe_generation();
        let ran = Arc::new(Cell::new(0u32));
        let mut last_flag = None;
        for index in 0..32 {
            let ran_capture = ran.clone();
            let flag = Arc::new(Cell::new(false));
            if index == 31 {
                last_flag = Some(flag.clone());
            }
            assert!(spawn_local(async move {
                WaitFlag(flag).await;
                ran_capture.set(index + 1);
            }));
        }
        let last_id = with_runtime(|runtime| runtime.next_task_id - 1);
        last_flag.expect("last flag").set(true);
        with_runtime(|runtime| {
            runtime
                .tasks
                .get(&last_id)
                .expect("last task")
                .wake
                .notify_wake()
        });
        for _ in 0..8 {
            drive_game_data_tick();
        }
        assert_eq!(ran.get(), 32);
    }

    #[test]
    fn duplicate_wake_coalesces_and_stale_waker_is_ignored() {
        install_room_host(Arc::new(GenHost {
            generation: Mutex::new(1),
        }));
        game_data::discard_game_data_generation();
        let _ = observe_generation();
        assert!(spawn_local(async {
            std::future::pending::<()>().await;
        }));
        let (id, wake, _epoch) = with_runtime(|runtime| {
            let id = runtime.next_task_id - 1;
            let task = runtime.tasks.get(&id).expect("task");
            (id, task.wake.clone(), task.epoch)
        });
        wake.notify_wake();
        wake.notify_wake();
        assert_eq!(
            with_runtime(|runtime| {
                runtime
                    .schedule
                    .lock()
                    .expect("task schedule")
                    .ready
                    .iter()
                    .filter(|ready| **ready == id)
                    .count()
            }),
            1
        );
        let stale = wake.clone();
        with_runtime(|runtime| runtime.schedule.lock().expect("task schedule").task_epoch += 1);
        let ready_len =
            with_runtime(|runtime| runtime.schedule.lock().expect("task schedule").ready.len());
        stale.notify_wake();
        assert_eq!(
            with_runtime(|runtime| runtime.schedule.lock().expect("task schedule").ready.len()),
            ready_len
        );
    }

    struct YieldOnce(Cell<bool>);

    impl Future for YieldOnce {
        type Output = ();

        fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
            if self.as_mut().get_mut().0.get() {
                Poll::Ready(())
            } else {
                self.as_mut().get_mut().0.set(true);
                cx.waker().wake_by_ref();
                Poll::Pending
            }
        }
    }

    #[test]
    fn self_wake_during_poll_completes_on_next_ready_pass() {
        install_room_host(Arc::new(GenHost {
            generation: Mutex::new(1),
        }));
        game_data::discard_game_data_generation();
        let _ = observe_generation();
        let done = Arc::new(Cell::new(false));
        let done_capture = done.clone();
        assert!(spawn_local(async move {
            YieldOnce(Cell::new(false)).await;
            done_capture.set(true);
        }));
        drive_game_data_tick();
        assert!(done.get());
    }

    struct DropTouchesRuntime;

    impl Drop for DropTouchesRuntime {
        fn drop(&mut self) {
            let _ = with_runtime(|runtime| runtime.next_task_id);
        }
    }

    #[test]
    fn detach_drops_futures_outside_runtime_borrow() {
        install_room_host(Arc::new(GenHost {
            generation: Mutex::new(1),
        }));
        game_data::discard_game_data_generation();
        let _ = observe_generation();
        assert!(spawn_local(async move {
            let _guard = DropTouchesRuntime;
            std::future::pending::<()>().await;
        }));
        detach_generation();
    }

    #[test]
    fn foreign_thread_wake_reaches_the_spawn_executor() {
        install_room_host(Arc::new(GenHost {
            generation: Mutex::new(1),
        }));
        game_data::discard_game_data_generation();
        let _ = observe_generation();
        let flag = Arc::new(Cell::new(false));
        let flag_capture = flag.clone();
        assert!(spawn_local(async move {
            WaitFlag(flag_capture).await;
        }));
        let waker = with_runtime(|runtime| {
            let id = runtime.next_task_id - 1;
            waker_for(runtime.tasks.get(&id).expect("task").wake.clone())
        });
        let handle = std::thread::spawn(move || waker.wake_by_ref());
        handle.join().expect("thread join");
        flag.set(true);
        drive_game_data_tick();
        assert!(with_runtime(|runtime| runtime
            .schedule
            .lock()
            .expect("task schedule")
            .live
            .is_empty()));
    }
}

#[derive(Default)]
struct EventDriver {
    epoch: u64,
    ready: VecDeque<Completion>,
    scan: VecDeque<Completion>,
    scan_again: bool,
    phase: bool,
}
thread_local! { static EVENT_DRIVER: RefCell<EventDriver> = RefCell::default(); }

fn event_snapshot() -> VecDeque<Completion> {
    game_data::async_driver_ids().into_iter().map(|operation_id| Completion { source: SOURCE_GAME_DATA, operation_id })
        .chain(crate::player_data::async_driver_ids().into_iter().map(|operation_id| Completion { source: SOURCE_PLAYER_DATA, operation_id })).collect()
}

/// Separate bounded round; the original tick driver remains unchanged.
pub fn drive_async() -> bool {
    let batch = match catch_unwind(AssertUnwindSafe(|| host_poll(MAX_ASYNC_POLL))) {
        Ok(batch) => batch,
        Err(_) => {
            EVENT_DRIVER.with(|driver| *driver.borrow_mut() = EventDriver::default());
            game_data::fail_open_async_interest_host_poll();
            crate::player_data::fail_async_driver();
            poll_ready_tasks();
            return with_runtime(|runtime| !runtime.schedule.lock().expect("task schedule").ready.is_empty());
        }
    };
    apply_batch(batch.clone(), false);
    let epoch = current_task_epoch();
    EVENT_DRIVER.with(|driver| {
        let mut driver = driver.borrow_mut();
        if driver.epoch != epoch || batch.generation == 0 {
            *driver = EventDriver { epoch, ..EventDriver::default() };
        }
        if batch.generation == 0 { return; }
        if batch.rescan {
            if driver.scan.is_empty() { driver.scan = event_snapshot(); }
            else { driver.scan_again = true; }
        }
        let mut events = batch.events;
        events.extend(with_runtime(|runtime| runtime.ready_queue.drain(..).collect::<Vec<_>>()));
        events.extend(game_data::take_async_driver_transforms().into_iter().map(|operation_id| Completion { source: SOURCE_GAME_DATA, operation_id }));
        events.extend(crate::player_data::take_async_driver_ready().into_iter().map(|operation_id| Completion { source: SOURCE_PLAYER_DATA, operation_id }));
        for event in events {
            if event.source != SOURCE_GAME_DATA && event.source != SOURCE_PLAYER_DATA {
                // Preserve the existing dispatch route; never run lifecycle/queue callbacks here.
                enqueue_ready(event);
                continue;
            }
            if driver.ready.contains(&event) { continue; }
            if driver.ready.len() < 128 { driver.ready.push_back(event); }
            else if driver.scan.is_empty() { driver.scan = event_snapshot(); }
            else { driver.scan_again = true; }
        }
    });
    if batch.generation == 0 { return false; }
    let mut callbacks = 4;
    for _ in 0..MAX_ASYNC_POLL {
        if callbacks == 0 { break; }
        let event = EVENT_DRIVER.with(|driver| {
            let mut driver = driver.borrow_mut();
            driver.phase = !driver.phase;
            if driver.phase { driver.ready.pop_front().or_else(|| driver.scan.pop_front()) }
            else { driver.scan.pop_front().or_else(|| driver.ready.pop_front()) }
        });
        let Some(event) = event else { break };
        callbacks = match event.source {
            SOURCE_GAME_DATA => game_data::drive_async_operation(event.operation_id, callbacks),
            SOURCE_PLAYER_DATA => crate::player_data::drive_async_operation(event.operation_id, callbacks),
            _ => callbacks,
        };
    }
    poll_ready_tasks();
    let tasks_ready = with_runtime(|runtime| !runtime.schedule.lock().expect("task schedule").ready.is_empty());
    EVENT_DRIVER.with(|driver| {
        let mut driver = driver.borrow_mut();
        if driver.scan.is_empty() && driver.scan_again { driver.scan_again = false; driver.scan = event_snapshot(); }
        tasks_ready || !driver.ready.is_empty() || !driver.scan.is_empty()
    })
}

#[cfg(test)]
mod event_driver_tests {
    use super::*;
    use crate::{RoomHost, RoomChannel, install_room_host, GameData, CallOptions, PlayerData, PlayerDataCallOptions, PlayerDataHost};
    use crate::player_data::player_data_abi as pd;
    use crate::game_data::{GameDataHost, HostOperation, HostPoll, HostStartError, HostProposal, HostProposeError};
    use std::sync::atomic::{AtomicUsize, AtomicU64, AtomicBool, Ordering};
    #[derive(Default)]
    struct Host {
        game_id: AtomicU64, player_id: AtomicU64, wakes: AtomicUsize,
        game_polls: AtomicUsize, player_polls: AtomicUsize,
        generation: AtomicU64, rescan: AtomicBool, transform: AtomicBool, expired: AtomicBool, events: Mutex<VecDeque<Completion>>,
    }
    impl GameDataHost for Host {
        fn start(&self, _: &HostOperation, _: u32) -> Result<u64, HostStartError> { Ok(self.game_id.fetch_add(1, Ordering::SeqCst) + 1) }
        fn poll(&self, _: u64) -> HostPoll {
            self.game_polls.fetch_add(1, Ordering::SeqCst);
            if self.expired.load(Ordering::SeqCst) { return HostPoll::Expired; }
            if self.transform.load(Ordering::SeqCst) { HostPoll::NeedsTransform { read_generation: 1, read: game_data::HostFound::Absent { state_token: "missing".into() } } } else { HostPoll::Pending }
        }
        fn release(&self, _: u64) {}
        fn resume(&self, _: u64, _: u32) -> Result<u64, HostStartError> { Err(HostStartError::UnsupportedCapability) }
        fn release_recovery(&self, _: u64) {}
        fn propose(&self, _: u64, _: u64, _: HostProposal) -> Result<(), HostProposeError> { Ok(()) }
    }
    impl PlayerDataHost for Host {
        fn open(&self, _: &str) -> Result<pd::TargetHandle, pd::ErrorCode> { Ok(pd::TargetHandle { id: 1 }) }
        fn start(&self, _: pd::TargetHandle, _: &str, _: pd::OperationKind, _: u32) -> Result<pd::OperationHandle, pd::ErrorCode> {
            Ok(pd::OperationHandle { id: self.player_id.fetch_add(1, Ordering::SeqCst) + 1 })
        }
        fn poll(&self, _: pd::OperationHandle) -> pd::PollResult {
            self.player_polls.fetch_add(1, Ordering::SeqCst);
            if self.transform.load(Ordering::SeqCst) { pd::PollResult::NeedsTransform(pd::TransformRead { read_generation: 1, current: pd::ReadResult { value: None, value_revision: 0, schema_id: String::new(), schema_version: 0 } }) } else { pd::PollResult::Pending }
        }
    }
    impl RoomHost for Host {
        fn log(&self, _: &str, _: &str) {}
        fn broadcast(&self, _: RoomChannel, _: &str, _: &[u8]) {}
        fn send(&self, _: RoomChannel, _: &str, _: &str, _: &[u8]) {}
        fn set_state(&self, _: &[u8]) {}
        fn patch_state(&self, _: &[u8]) {}
        fn lock_room(&self) {} fn release_room(&self) {} fn close_room(&self, _: &str) {}
        fn random_u64(&self) -> u64 { 0 } fn unix_time_millis(&self) -> i64 { 0 }
        fn game_data_host(&self) -> &dyn GameDataHost { self }
        fn player_data_host(&self) -> &dyn PlayerDataHost { self }
        fn request_drive(&self) { self.wakes.fetch_add(1, Ordering::SeqCst); }
        fn async_runtime_poll(&self, limit: u32) -> CompletionBatch {
            let mut events = self.events.lock().unwrap();
            let count = (limit as usize).min(events.len());
            CompletionBatch { generation: self.generation.load(Ordering::SeqCst),
                rescan: limit > 0 && self.rescan.swap(false, Ordering::SeqCst), events: events.drain(..count).collect() }
        }
    }
    fn setup() -> Arc<Host> {
        let host = Arc::new(Host::default()); host.generation.store(1, Ordering::SeqCst);
        install_room_host(host.clone()); game_data::discard_game_data_generation(); host
    }
    fn target() -> crate::PlayerDataTarget {
        let mut f = PlayerData.open_async("offline", PlayerDataCallOptions::default());
        struct Noop; impl Wake for Noop { fn wake(self: Arc<Self>) {} }
        let w = Waker::from(Arc::new(Noop));
        match Pin::new(&mut f).poll(&mut Context::from_waker(&w)) { Poll::Ready(Ok(t)) => t, _ => panic!("open") }
    }
    #[test]
    fn independent_round_shares_poll_budget_and_pending_does_not_requeue() {
        let host = setup(); let t = target();
        let game = (0..12).map(|_| GameData.objects("ns").get_async("k", CallOptions::default())).collect::<Vec<_>>();
        let player = (0..12).map(|_| t.get_async("k", PlayerDataCallOptions::default())).collect::<Vec<_>>();
        host.rescan.store(true, Ordering::SeqCst);
        assert!(drive_async());
        assert_eq!(host.game_polls.load(Ordering::SeqCst) + host.player_polls.load(Ordering::SeqCst), 16);
        assert!(!drive_async());
        assert_eq!(host.game_polls.load(Ordering::SeqCst), 12);
        assert_eq!(host.player_polls.load(Ordering::SeqCst), 12);
        assert!(!drive_async());
        assert_eq!(host.player_polls.load(Ordering::SeqCst), 12);
        drop((game, player));
    }
    #[test]
    fn data_capabilities_share_four_transforms_and_generation_fences_old_ids() {
        let host = setup(); let t = target(); let calls = Arc::new(AtomicUsize::new(0));
        let mut game = Vec::new(); let mut player = Vec::new();
        for id in 1..=4 {
            let count = calls.clone();
            game.push(GameData.objects("ns").update_async("k", 8, CallOptions::default(), move |_| { count.fetch_add(1, Ordering::SeqCst); serde_json::json!({}) }));
            let count = calls.clone();
            player.push(t.update_async("k", PlayerDataCallOptions::default(), move |_| { count.fetch_add(1, Ordering::SeqCst); crate::PlayerDataDecision::Keep }));
            host.events.lock().unwrap().extend([Completion { source: 1, operation_id: id }, Completion { source: 4, operation_id: id }]);
        }
        host.transform.store(true, Ordering::SeqCst);
        assert!(drive_async()); assert_eq!(calls.load(Ordering::SeqCst), 4);
        assert!(!drive_async()); assert_eq!(calls.load(Ordering::SeqCst), 8);
        let before = host.game_polls.load(Ordering::SeqCst);
        host.generation.store(2, Ordering::SeqCst); host.rescan.store(true, Ordering::SeqCst);
        host.events.lock().unwrap().push_back(Completion { source: 1, operation_id: 1 });
        assert!(!drive_async()); assert_eq!(host.game_polls.load(Ordering::SeqCst), before);
        drop((game, player));
    }

    #[test]
    fn expired_async_results_wake_and_settle_reads_and_unknown_writes() {
        let host = setup(); let outcomes = Arc::new(Mutex::new(Vec::new()));
        let observed = outcomes.clone();
        assert!(spawn_local(async move {
            let error = GameData.objects("ns").get_async("read", CallOptions::default()).await.unwrap_err();
            observed.lock().unwrap().push((error.code, None));
        }));
        let observed = outcomes.clone();
        assert!(spawn_local(async move {
            let error = GameData.objects("ns").set_async("write", &serde_json::json!({}), crate::WriteOptions::default()).await.unwrap_err();
            observed.lock().unwrap().push((error.code, error.recovery_error.map(|e| e.code)));
        }));
        assert!(!drive_async()); assert!(outcomes.lock().unwrap().is_empty());
        host.expired.store(true, Ordering::SeqCst); host.rescan.store(true, Ordering::SeqCst);
        assert!(!drive_async());
        let mut observed = outcomes.lock().unwrap().clone(); observed.sort();
        assert_eq!(observed, vec![("operation_expired".into(), None), ("outcome_unknown".into(), Some("operation_expired".into()))]);
    }

    #[test]
    fn same_handle_in_other_source_never_polls_game_data() {
        let host = setup(); let t = target();
        let game = GameData.objects("ns").get_async("k", CallOptions::default());
        let player = t.get_async("k", PlayerDataCallOptions::default());
        host.events.lock().unwrap().extend([Completion { source: 4, operation_id: 1 }, Completion { source: 2, operation_id: 1 }, Completion { source: 3, operation_id: 1 }]);
        assert!(!drive_async()); assert_eq!(host.game_polls.load(Ordering::SeqCst), 0);
        assert_eq!(host.player_polls.load(Ordering::SeqCst), 1); assert!(!drive_async());
        drop((game, player));
    }
    #[test]
    fn local_tasks_get_first_wake_and_only_sixteen_polls_per_round() {
        let host = setup(); let runs = Arc::new(AtomicUsize::new(0));
        for _ in 0..20 { let runs = runs.clone(); assert!(spawn_local(async move { runs.fetch_add(1, Ordering::SeqCst); })); }
        assert_eq!(host.wakes.load(Ordering::SeqCst), 20);
        assert!(drive_async()); assert_eq!(runs.load(Ordering::SeqCst), 16);
        assert!(!drive_async()); assert_eq!(runs.load(Ordering::SeqCst), 20);
        assert!(spawn_local(std::future::pending())); assert!(!drive_async());
    }
    #[test]
    fn waker_can_notify_from_another_thread_and_old_generation_is_fenced() {
        let host = setup(); let saved = Arc::new(Mutex::new(None::<Waker>)); let save = saved.clone();
        assert!(spawn_local(std::future::poll_fn(move |cx| { *save.lock().unwrap() = Some(cx.waker().clone()); Poll::Pending })));
        assert!(!drive_async()); let wake = saved.lock().unwrap().clone().unwrap();
        let before = host.wakes.load(Ordering::SeqCst);
        std::thread::spawn(move || wake.wake()).join().unwrap();
        assert_eq!(host.wakes.load(Ordering::SeqCst), before + 1);
        assert!(!drive_async());
        game_data::discard_game_data_generation(); let before = host.wakes.load(Ordering::SeqCst);
        saved.lock().unwrap().take().unwrap().wake(); assert_eq!(host.wakes.load(Ordering::SeqCst), before);
    }
}
