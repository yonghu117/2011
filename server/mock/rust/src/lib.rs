use std::{
    collections::{HashMap, HashSet},
    net::{IpAddr, Ipv4Addr, SocketAddr},
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

use axum::{
    Json, Router,
    extract::{
        State, WebSocketUpgrade,
        ws::{Message, WebSocket},
    },
    response::Response,
    routing::get,
};
use base64::{Engine as _, engine::general_purpose::STANDARD};
use cysj_room_sdk::{
    CheckpointReason,
    CloudStateError, DisposeReason, DoOrderError, GameDataHost, HostOperation, HostPoll, HostProposal,
    HostProposeError, HostStartError, HostOrderDeliveryPoll, Room, RoomChannel, RoomClient, RoomContext,
    RoomEntryKind, RoomHost, RoomMessage, RoomOccupantKind, RoomRosterSeat, discard_game_data_generation,
    discard_game_queues_generation, drive_game_data, drive_game_queues, drive_order_callbacks,
    install_room_host, log_game_queue_sync_error, HostDispatchedMessage,
    HostQueueCompleteError, HostQueueDispatchHandle, HostQueueRegistration,
    HostQueueReport, HostQueueSyncError,
};
use futures_util::{SinkExt, StreamExt};
use serde::Deserialize;
use serde_json::{Map, Value, json};
use tokio::{net::TcpListener, sync::mpsc, time};
use uuid::Uuid;

mod resources;
use resources::{Diagnostics, HostBudget, TrafficBudget, Violation, check_snapshot, limit};

mod economy;
mod game_data;
mod player_data;
mod persistence;
mod match_policy;
mod matchmaking;
mod tick_clock;
use economy::MockEconomy;
use tick_clock::TickClock;
use matchmaking::{Candidate, FormedTeam, form_match};
use match_policy::{MatchMode, MatchPolicy, Matching};
use game_data::GameDataStore;

const ERROR_INVALID_MESSAGE: i64 = 3;
const ERROR_AUTH_REQUIRED: i64 = 16;
const ERROR_LOCAL_ROOM: i64 = 17;
const ERROR_NOT_SIMULATED: i64 = 18;
const ERROR_PROTOCOL_INVALID: i64 = 1002;
const ERROR_UPSTREAM: i64 = 2002;
const DEFAULT_MAX_ACTIVE_ROOMS: usize = 64;
// Clients wait at most 20 seconds for a local Room join response, so the local Confirm window stays below it.
const LOCAL_CONFIRM_WINDOW_CAP: Duration = Duration::from_secs(15);
const MAX_SAFE_RANK_SCORE: u64 = (1 << 53) - 1;
const PRIVATE_CREATE_REPLAY_LIMIT: usize = 256;
const TERMINAL_TICKET_STATUSES: [&str; 5] = ["cancelled", "timeout", "party_timeout", "confirm_timeout", "failed"];
// A confirmed Ticket has handed its player to the Room, so only these states stop the player from starting another Admission.
const BLOCKING_TICKET_STATUSES: [&str; 3] = ["waiting", "matched", "room_ready"];
const TICKET_HISTORY_LIMIT: usize = 1024;
const LOCAL_LOG_MAX_EVENTS_PER_SECOND: u32 = 20;
const LOCAL_LOG_MAX_BYTES_PER_SECOND: usize = 16 * 1024;
const LOCAL_LOG_MAX_MESSAGE_BYTES: usize = 2 * 1024;
const TRUNCATED_SUFFIX: &str = "...[truncated]";
const RECONNECT_GRACE: Duration = Duration::from_secs(15);
const TICKET_GRACE: Duration = Duration::from_secs(15);
const EMPTY_ROOM_GRACE: Duration = Duration::from_secs(1);
const ROOM_LIMIT: u64 = 1_000;
const GAME_DATA_MESSAGE_QUEUE_ENABLED: bool = false;

#[cfg(test)]
thread_local! {
    static MESSAGE_QUEUE_TEST_ENABLED: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

fn message_queue_enabled() -> bool {
    #[cfg(test)]
    if MESSAGE_QUEUE_TEST_ENABLED.with(std::cell::Cell::get) {
        return true;
    }
    GAME_DATA_MESSAGE_QUEUE_ENABLED
}

#[cfg(test)]
struct MessageQueueTestGuard(bool);

#[cfg(test)]
fn enable_message_queue_for_test() -> MessageQueueTestGuard {
    let previous = MESSAGE_QUEUE_TEST_ENABLED.with(|enabled| enabled.replace(true));
    MessageQueueTestGuard(previous)
}

#[cfg(test)]
impl Drop for MessageQueueTestGuard {
    fn drop(&mut self) {
        MESSAGE_QUEUE_TEST_ENABLED.with(|enabled| enabled.set(self.0));
    }
}

/// Bound the local user log body on UTF-8 character boundaries.
fn bounded_local_log_message(value: &str) -> String {
    if value.len() <= LOCAL_LOG_MAX_MESSAGE_BYTES {
        return value.to_string();
    }
    let mut boundary = LOCAL_LOG_MAX_MESSAGE_BYTES.saturating_sub(TRUNCATED_SUFFIX.len());
    while boundary > 0 && !value.is_char_boundary(boundary) {
        boundary -= 1;
    }
    format!("{}{}", &value[..boundary], TRUNCATED_SUFFIX)
}

#[derive(Debug, Clone)]
pub struct MockFaultRule {
    pub message_type: String,
    pub code: i64,
    pub error_code: Option<String>,
    pub message: String,
    pub auth_reason: Option<String>,
    pub busy_kind: Option<String>,
    pub conflict_reason: Option<String>,
    pub retry_after_millis: Option<u64>,
    pub remaining: Option<u32>,
}

#[derive(Debug, Clone)]
pub struct MockOptions {
    pub bind: SocketAddr,
    pub scenario: Option<PathBuf>,
    /// Project `builda.online.json`; enables per-matchKey Rooms, Room lists and private Rooms.
    pub online_config: Option<PathBuf>,
    /// Rooms that may run at the same time; defaults to 64.
    pub max_active_rooms: Option<usize>,
    /// Test-only programmatic fault injection rules; empty in normal local runs.
    pub faults: Vec<MockFaultRule>,
}

impl Default for MockOptions {
    /// Use a safe loopback address and a default port consistent across languages.
    fn default() -> Self {
        Self {
            bind: SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 7350),
            scenario: None,
            online_config: None,
            max_active_rooms: None,
            faults: Vec::new(),
        }
    }
}

#[derive(Debug, Default, Deserialize)]
struct ScenarioFile {
    #[serde(default)]
    room: ScenarioRoom,
    #[serde(default)]
    actors: Vec<ScenarioActor>,
    #[serde(default)]
    bots: Vec<ScenarioBot>,
    #[serde(default)]
    launch_context: Value,
    #[serde(default)]
    mock_managed_queues: MockManagedQueuesScenario,
    #[serde(default)]
    mock_config_tables: std::collections::BTreeMap<String, Value>,
    #[serde(default)]
    mock_economy: MockEconomyScenario,
}

/// Fake orders seeded for local delivery tests; same shape as the TypeScript Mock.
#[derive(Debug, Clone, Default, Deserialize)]
#[serde(default)]
struct MockEconomyScenario {
    orders: Vec<MockOrderScenario>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
struct MockOrderScenario {
    order_id: String,
    user_id: String,
    pay_id: String,
}

#[derive(Debug, Clone, Default, Deserialize)]
#[serde(default)]
struct MockManagedQueuesScenario {
    enabled: bool,
    namespaces: Vec<String>,
    messages: Vec<MockManagedQueueMessageScenario>,
}

#[derive(Debug, Clone, Deserialize)]
struct MockManagedQueueMessageScenario {
    namespace: String,
    message_id: String,
    #[serde(default, deserialize_with = "deserialize_present_json")]
    payload: Option<Value>,
    #[serde(default)]
    payload_json_base64: Option<String>,
    #[serde(default)]
    visible_until_millis: i64,
}

fn deserialize_present_json<'de, D>(deserializer: D) -> Result<Option<Value>, D::Error>
where D: serde::Deserializer<'de> {
    Value::deserialize(deserializer).map(Some)
}

#[derive(Debug, Deserialize)]
#[serde(default)]
struct ScenarioRoom {
    room_id: String,
    room_name: String,
    game_id: String,
    tick_rate: u16,
    max_players: u16,
    entry_kind: String,
    activity_id: String,
    match_key: String,
    match_mode: String,
    room_route: String,
    room_type: String,
}

impl Default for ScenarioRoom {
    /// Build local Room defaults that do not depend on platform configuration.
    fn default() -> Self {
        Self {
            room_id: "local-room".to_string(),
            room_name: "local-room".to_string(),
            game_id: "local-game".to_string(),
            tick_rate: 20,
            max_players: 8,
            entry_kind: "direct".to_string(),
            activity_id: "local-activity".to_string(),
            match_key: "local".to_string(),
            match_mode: "room".to_string(),
            room_route: "default".to_string(),
            room_type: "default".to_string(),
        }
    }
}

#[derive(Debug, Deserialize)]
struct ScenarioActor {
    player_id: String,
    seat_id: Option<String>,
    team_id: Option<String>,
}

#[derive(Debug, Deserialize)]
struct ScenarioBot {
    bot_id: String,
    seat_id: Option<String>,
    team_id: Option<String>,
}

#[derive(Clone)]
struct ClientSession {
    sender: mpsc::UnboundedSender<Message>,
    player_id: String,
    room_id: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum SeatStatus {
    Reserved,
    Pending,
    Online,
    Offline,
}

impl SeatStatus {
    fn as_str(self) -> &'static str {
        match self {
            Self::Reserved => "reserved",
            Self::Pending => "connected_pending",
            Self::Online => "online",
            Self::Offline => "offline_grace",
        }
    }
}

/// A human Seat in one local Room; it counts toward capacity until released.
#[derive(Debug, Clone)]
struct Seat {
    player_id: String,
    seat_id: String,
    status: SeatStatus,
    presence_epoch: u64,
    session_id: String,
    reserved_until: Instant,
    deadline_at: Instant,
    ever_joined: bool,
}

/// One player's latest Ticket; earlier Tickets move to the bounded history and stay readable.
#[derive(Clone)]
struct TicketRecord {
    ticket_id: String,
    idempotency_key: String,
    player_id: String,
    policy: Arc<MatchPolicy>,
    mode: &'static str,
    match_key: String,
    status: &'static str,
    terminal_reason: Option<&'static str>,
    room_id: Option<String>,
    version: u64,
    allow_create: bool,
    created_at_millis: u64,
    deadline_at_millis: u64,
    score: Option<u64>,
    faction_id: Option<String>,
    round: u32,
}

#[derive(Debug)]
enum HostCommand {
    Broadcast(RoomChannel, String, Vec<u8>),
    Send(RoomChannel, String, String, Vec<u8>),
    SendToUser(RoomChannel, String, String, Vec<u8>),
    State(Vec<u8>),
    StatePatch(Vec<u8>),
    Host(Vec<u8>),
    Close(String),
}

struct HostState {
    state: Value,
    commands: Vec<HostCommand>,
    random_state: u64,
    callback_unix_time_millis: i64,
    last_unix_time_millis: i64,
    log_window_started: Instant,
    log_events_in_window: u32,
    log_bytes_in_window: usize,
    budget: HostBudget,
    checkpointing: bool,
}

struct MockHost {
    room_id: String,
    /// Owner of this Room's Game Data operations in the shared store; completions are routed back to it.
    game_data_owner: u64,
    state: Mutex<HostState>,
    economy: MockEconomy,
    started: Instant,
    game_data: Arc<Mutex<GameDataStore>>,
    player_data: Arc<player_data::LocalPlayerData>,
    managed_queues: Mutex<MockManagedQueueStore>,
}

#[derive(Default)]
struct MockManagedQueueStore {
    enabled: bool,
    namespaces: HashSet<String>,
    registrations: HashMap<String, (String, u32)>,
}

impl MockHost {
    /// Create a local Host with a fixed random seed.
    fn new(room_id: String) -> Self {
        static NEXT_GAME_DATA_OWNER: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(1);
        let player_data=Arc::new(player_data::LocalPlayerData::default());
        Self {
            room_id,
            game_data_owner: NEXT_GAME_DATA_OWNER.fetch_add(1, std::sync::atomic::Ordering::Relaxed),
            state: Mutex::new(HostState {
                state: Value::Null,
                commands: Vec::new(),
                random_state: 0x9e37_79b9_7f4a_7c15,
                callback_unix_time_millis: 0,
                last_unix_time_millis: 0,
                log_window_started: Instant::now(),
                log_events_in_window: 0,
                log_bytes_in_window: 0,
                budget: HostBudget::default(),
                checkpointing: false,
            }),
            started: Instant::now(),
            economy: MockEconomy::with_player_data(player_data.clone()),
            game_data: Arc::new(Mutex::new(GameDataStore::new())),
            player_data,
            managed_queues: Mutex::new(MockManagedQueueStore::default()),
        }
    }

    fn with_game_data(room_id: String, game_data: Arc<Mutex<GameDataStore>>) -> Self {
        let mut host = Self::new(room_id);
        host.game_data = game_data;
        host
    }

    fn configure_managed_queues(&self, scenario: &MockManagedQueuesScenario, seed_messages: bool) -> Result<(), String> {
        let mut store = self.managed_queues.lock().map_err(|_| "Managed queue Mock lock is unavailable".to_string())?;
        store.enabled = scenario.enabled;
        store.namespaces = scenario.namespaces.iter().cloned().collect();
        if !scenario.enabled { return Ok(()); }
        let mut game = self.game_data.lock().map_err(|_| "Game Data Mock lock is unavailable".to_string())?;
        game.configure_managed_queue_namespaces(&scenario.namespaces);
        for message in &scenario.messages {
            if message.message_id.is_empty() { return Err("Managed queue fixture message_id must not be empty".to_string()); }
            if !store.namespaces.contains(&message.namespace) {
                return Err("Managed queue fixture message uses a namespace that is not enabled".to_string());
            }
            let payload_json = match (&message.payload, &message.payload_json_base64) {
                (Some(value), None) => serde_json::to_vec(value).map_err(|_| "Managed queue fixture payload is invalid JSON".to_string())?,
                (None, Some(value)) => STANDARD.decode(value).map_err(|_| "Managed queue fixture payload_json_base64 is invalid".to_string())?,
                (None, None) => return Err("Managed queue fixture message requires payload or payload_json_base64".to_string()),
                (Some(_), Some(_)) => return Err("Managed queue fixture message accepts only one payload encoding".to_string()),
            };
            if seed_messages {
                game.seed_managed_queue_message(
                    message.namespace.clone(),
                    message.message_id.clone(),
                    payload_json,
                    message.visible_until_millis,
                );
            }
        }
        Ok(())
    }

    /// Bound user logs while reporting truncation and rate-limit observations.
    fn local_log_event(&self, requested_level: &str, requested_message: &str) -> Option<Value> {
        let level = match requested_level {
            "debug" | "info" | "warn" | "error" => requested_level,
            _ => "info",
        };
        let room_log_message = bounded_local_log_message(requested_message);
        let event_bytes = room_log_message.len();
        let mut state = self.state.lock().ok()?;
        if state.log_window_started.elapsed() >= std::time::Duration::from_secs(1) {
            state.log_window_started = Instant::now();
            state.log_events_in_window = 0;
            state.log_bytes_in_window = 0;
        }
        if requested_message.len() > LOCAL_LOG_MAX_MESSAGE_BYTES {
            state.budget.warn(Violation { code:"ROOM_LOG_LIMIT_EXCEEDED", resource:"log_message_bytes", used:requested_message.len(), limit:LOCAL_LOG_MAX_MESSAGE_BYTES });
        }
        if state.log_events_in_window >= LOCAL_LOG_MAX_EVENTS_PER_SECOND
            || state.log_bytes_in_window.saturating_add(event_bytes)
                > LOCAL_LOG_MAX_BYTES_PER_SECOND
        {
            let count_exceeded = state.log_events_in_window >= LOCAL_LOG_MAX_EVENTS_PER_SECOND;
            let used = if count_exceeded { state.log_events_in_window as usize + 1 } else { state.log_bytes_in_window + event_bytes };
            state.budget.warn(Violation { code:"ROOM_LOG_LIMIT_EXCEEDED", resource:if count_exceeded {"log_events_per_second"} else {"log_bytes_per_second"}, used, limit:if count_exceeded {LOCAL_LOG_MAX_EVENTS_PER_SECOND as usize} else {LOCAL_LOG_MAX_BYTES_PER_SECOND} });
            return None;
        }
        state.log_events_in_window += 1;
        state.log_bytes_in_window = state.log_bytes_in_window.saturating_add(event_bytes);
        drop(state);
        let message = match level {
            "error" => "User Room reported an error",
            "warn" => "User Room reported a warning",
            "debug" => "User Room local debug log",
            _ => "User Room local log",
        };
        let mut event = json!({
            "level": level,
            "operation": "user_room_log",
            "room_id": self.room_id,
            "room_log_message": room_log_message,
            "message": message,
        });
        if let Value::Object(fields) = &mut event {
            match level {
                "error" => {
                    fields.insert(
                        "error_code".to_string(),
                        Value::String("USER_ROOM_REPORTED_ERROR".to_string()),
                    );
                }
                "warn" => {
                    fields.insert(
                        "error_code".to_string(),
                        Value::String("USER_ROOM_REPORTED_WARNING".to_string()),
                    );
                }
                _ => {}
            }
        }
        Some(event)
    }

    /// Take the Host commands produced by one user callback.
    fn drain(&self) -> Vec<HostCommand> {
        self.state
            .lock()
            .map(|mut state| std::mem::take(&mut state.commands))
            .unwrap_or_default()
    }

    /// Return the current full state snapshot.
    fn snapshot(&self) -> Value {
        self.state
            .lock()
            .map(|state| state.state.clone())
            .unwrap_or(Value::Null)
    }

    fn prepare_callback(&self) {
        if let Ok(mut state) = self.state.lock() {
            state.budget.begin();
            let sampled = now_millis().min(i64::MAX as u64) as i64;
            state.last_unix_time_millis = state.last_unix_time_millis.max(sampled);
            state.callback_unix_time_millis = state.last_unix_time_millis;
            if let Ok(mut game) = self.game_data.lock() {
                game.set_now(state.callback_unix_time_millis);
                game.advance_managed_queue_ensures();
            }
        }
    }
}

/// A Room's Host ends with the Room: its unfinished Game Data operations end too; shared data stays.
impl Drop for MockHost {
    fn drop(&mut self) {
        if let Ok(mut game) = self.game_data.lock() {
            game.close_owner(self.game_data_owner);
        }
    }
}

impl MockHost {
    /// Record resource warnings while allowing gameplay commands to continue.
    fn charge(&self, state: &mut HostState, bytes: usize, frame: Option<(usize, usize)>) -> bool {
        if state.checkpointing {
            state.budget.warn(Violation { code: "ROOM_STATE_INVALID", resource: "checkpoint_host_commands", used: 1, limit: 0 });
            return false;
        }
        if let Some((kind, payload)) = frame {
            let size = 14usize.saturating_add(kind).saturating_add(payload);
            let cap = limit("room_runtime", "message_frame_bytes");
            if kind == 0 || size > cap {
                state.budget.warn(Violation { code: "ROOM_RESOURCE_BUDGET_EXCEEDED", resource: "message_frame_bytes", used: size, limit: cap });
            }
        }
        state.budget.charge(bytes, self.started.elapsed().as_millis() as u64)
    }
}

impl GameDataHost for MockHost {
    fn start(&self, request: &HostOperation, _timeout_ms: u32) -> Result<u64, HostStartError> {
        if !message_queue_enabled()
            && matches!(
                request,
                HostOperation::QueueEnqueue { .. }
                    | HostOperation::QueueReceive { .. }
                    | HostOperation::QueueAck { .. }
            )
        {
            return self
                .game_data
                .lock()
                .map_err(|_| HostStartError::NotReady)?
                .start_disabled_message_queue_for(self.game_data_owner, request);
        }
        self.game_data.lock().map_err(|_| HostStartError::NotReady)?.start_for(self.game_data_owner, request)
    }

    fn poll(&self, id: u64) -> HostPoll {
        self.game_data.lock().map(|mut game| game.poll_mut(id)).unwrap_or(HostPoll::Expired)
    }

    fn release(&self, id: u64) {
        if let Ok(mut game) = self.game_data.lock() {
            game.release_mut(id);
        }
    }

    fn resume(&self, recovery_id: u64, timeout_ms: u32) -> Result<u64, HostStartError> {
        self.game_data.lock().map_err(|_| HostStartError::NotReady)?.resume_for(self.game_data_owner, recovery_id, timeout_ms)
    }

    fn release_recovery(&self, recovery_id: u64) {
        if let Ok(mut game) = self.game_data.lock() { game.release_recovery_mut(recovery_id); }
    }

    fn index_start(&self, request: &cysj_room_sdk::HostIndexOperation, _timeout_ms: u32) -> Result<u64, HostStartError> {
        self.game_data.lock().map_err(|_| HostStartError::NotReady)?.index_start_for(self.game_data_owner, request)
    }

    fn index_poll(&self, id: u64) -> cysj_room_sdk::HostIndexPoll {
        self.game_data.lock().map(|mut game| game.index_poll_mut(id)).unwrap_or(cysj_room_sdk::HostIndexPoll::Expired)
    }

    fn propose(&self, id: u64, read_generation: u64, proposal: HostProposal) -> Result<(), HostProposeError> {
        self.game_data.lock().map_err(|_| HostProposeError::NotUpdate)?.propose_mut(id, read_generation, proposal)
    }
}

// One scenario per Mock process, shared by every Room like the real Worker cache.
static MOCK_CONFIG_TABLES: std::sync::OnceLock<std::collections::BTreeMap<String, String>> = std::sync::OnceLock::new();
static MOCK_CONFIG_LOADED: Mutex<std::collections::BTreeSet<String>> = Mutex::new(std::collections::BTreeSet::new());

// Matches the real Host: the first read of a table is pending while it loads.
fn mock_config_read(table: &str) -> cysj_room_sdk::ConfigRead {
    use cysj_room_sdk::ConfigRead;
    let Some(content) = MOCK_CONFIG_TABLES.get().and_then(|tables| tables.get(table)) else {
        return ConfigRead::NotFound;
    };
    let Ok(mut loaded) = MOCK_CONFIG_LOADED.lock() else { return ConfigRead::Unavailable; };
    if loaded.insert(table.to_string()) { ConfigRead::Pending } else { ConfigRead::Ready(content.as_str().into()) }
}

impl RoomHost for MockHost {
    fn config_read(&self, table: &str) -> cysj_room_sdk::ConfigRead { mock_config_read(table) }

    fn managed_queue_sync_registrations(&self, registrations: &[HostQueueRegistration]) -> Result<(), HostQueueSyncError> {
        if !message_queue_enabled() {
            return if registrations.is_empty() { Ok(()) } else { Err(HostQueueSyncError::CapabilityUnavailable) };
        }
        let mut store = self.managed_queues.lock().map_err(|_| HostQueueSyncError::CapabilityUnavailable)?;
        if registrations.is_empty() { store.registrations.clear(); return Ok(()); }
        if !store.enabled { return Err(HostQueueSyncError::CapabilityUnavailable); }
        self.game_data.lock().map_err(|_| HostQueueSyncError::CapabilityUnavailable)?
            .sync_managed_queue_registrations(registrations)?;
        store.registrations = registrations.iter().map(|entry| {
            (entry.namespace.clone(), (entry.handler_id.clone(), entry.compat_version))
        }).collect();
        Ok(())
    }

    fn managed_queue_claim(&self, limit: u32) -> Vec<HostDispatchedMessage> {
        if !message_queue_enabled() { return Vec::new(); }
        let Ok(store) = self.managed_queues.lock() else { return Vec::new(); };
        if !store.enabled { return Vec::new(); }
        let registrations = store.registrations.clone();
        drop(store);
        self.game_data.lock().map(|mut game| game.claim_managed_queue_messages(&registrations, limit)).unwrap_or_default()
    }

    fn managed_queue_complete(&self, handle: HostQueueDispatchHandle, report: HostQueueReport) -> Result<(), HostQueueCompleteError> {
        if !message_queue_enabled() { return Err(HostQueueCompleteError::CapabilityUnavailable); }
        self.game_data.lock().map_err(|_| HostQueueCompleteError::CapabilityUnavailable)?
            .complete_managed_queue_message(handle, matches!(report, HostQueueReport::Success))
    }

    fn managed_queue_release_dispatch(&self, handle: HostQueueDispatchHandle) {
        if !message_queue_enabled() { return; }
        if let Ok(mut store) = self.game_data.lock() { store.release_managed_queue_message(handle); }
    }

    fn player_data_host(&self) -> &dyn cysj_room_sdk::PlayerDataHost { self.player_data.as_ref() }

    fn game_data_host(&self) -> &dyn GameDataHost {
        self
    }

    fn async_runtime_poll(&self, limit: u32) -> cysj_room_sdk::CompletionBatch {
        if limit == 0 {
            return cysj_room_sdk::CompletionBatch {
                generation: self
                    .game_data
                    .lock()
                    .map(|game| game.async_generation())
                    .unwrap_or(1),
                rescan: false,
                events: vec![],
            };
        }
        self.game_data
            .lock()
            .map(|mut game| game.drain_async_completions_for(self.game_data_owner, limit))
            .unwrap_or(cysj_room_sdk::CompletionBatch {
                generation: 1,
                rescan: false,
                events: vec![],
            })
    }

    /// Emits structured user logs without full payloads or credentials.
    fn log(&self, level: &str, message: &str) {
        if let Some(event) = self.local_log_event(level, message) {
            println!("{event}");
        }
    }

    /// Buffer a broadcast command and dispatch it after the user callback finishes.
    fn broadcast(&self, channel: RoomChannel, message_type: &str, payload: &[u8]) {
        if let Ok(mut state) = self.state.lock() {
            if !self.charge(&mut state, message_type.len().saturating_add(payload.len()), Some((message_type.len(), payload.len()))) { return; }
            state.commands.push(HostCommand::Broadcast(
                channel,
                message_type.to_string(),
                payload.to_vec(),
            ));
        }
    }

    /// Buffer a targeted message and dispatch it after the user callback finishes.
    fn send(&self, channel: RoomChannel, client_id: &str, message_type: &str, payload: &[u8]) {
        if let Ok(mut state) = self.state.lock() {
            if !self.charge(&mut state, client_id.len().saturating_add(message_type.len()).saturating_add(payload.len()), Some((message_type.len(), payload.len()))) { return; }
            state.commands.push(HostCommand::Send(
                channel,
                client_id.to_string(),
                message_type.to_string(),
                payload.to_vec(),
            ));
        }
    }

    /// Buffer a message targeted by User ID and dispatch it after the user callback finishes.
    fn send_to_user(
        &self,
        channel: RoomChannel,
        user_id: &str,
        message_type: &str,
        payload: &[u8],
    ) {
        if let Ok(mut state) = self.state.lock() {
            if !self.charge(&mut state, user_id.len().saturating_add(message_type.len()).saturating_add(payload.len()), Some((message_type.len(), payload.len()))) { return; }
            state.commands.push(HostCommand::SendToUser(
                channel,
                user_id.to_string(),
                message_type.to_string(),
                payload.to_vec(),
            ));
        }
    }

    /// Save the full state and produce a client state command.
    fn set_state(&self, payload: &[u8]) {
        if let Ok(value) = serde_json::from_slice::<Value>(payload)
            && let Ok(mut state) = self.state.lock()
        {
            if !self.charge(&mut state, payload.len(), Some((5, payload.len()))) { return; }
            state.state = value.clone();
            state.commands.push(HostCommand::State(payload.to_vec()));
        }
    }

    /// Recursively merge a state patch and produce a client patch command.
    fn patch_state(&self, payload: &[u8]) {
        if let Ok(value) = serde_json::from_slice::<Value>(payload)
            && let Ok(mut state) = self.state.lock()
        {
            if !self.charge(&mut state, payload.len(), Some((11, payload.len()))) { return; }
            merge_patch(&mut state.state, &value);
            state
                .commands
                .push(HostCommand::StatePatch(payload.to_vec()));
        }
    }

    /// Expose a Room lock request as an observable command without simulating the platform matchmaking index.
    fn lock_room(&self) {
        if let Ok(mut state) = self.state.lock() {
            if !self.charge(&mut state, 0, None) { return; }
            state
                .commands
                .push(HostCommand::Host(br#"{"kind":"lock_room"}"#.to_vec()));
        }
    }

    /// Expose a Room release request as an observable command without simulating the platform matchmaking index.
    fn release_room(&self) {
        if let Ok(mut state) = self.state.lock() {
            if !self.charge(&mut state, 0, None) { return; }
            state
                .commands
                .push(HostCommand::Host(br#"{"kind":"release_room"}"#.to_vec()));
        }
    }

    /// Ask the Mock to terminate the current Room.
    fn close_room(&self, reason: &str) {
        if let Ok(mut state) = self.state.lock() {
            if !self.charge(&mut state, reason.len(), None) { return; }
            state.commands.push(HostCommand::Close(reason.to_string()));
        }
    }

    /// Generate a cross-platform stable xorshift64 random number.
    fn random_u64(&self) -> u64 {
        let Ok(mut state) = self.state.lock() else {
            return 0;
        };
        let mut value = state.random_state;
        value ^= value << 13;
        value ^= value >> 7;
        value ^= value << 17;
        state.random_state = value;
        value
    }

    fn unix_time_millis(&self) -> i64 {
        self.state
            .lock()
            .map(|state| state.callback_unix_time_millis)
            .unwrap_or_default()
    }

    fn do_order_start(&self, order_id: &str, _deadline_ms: u32) -> Result<u64, DoOrderError> {
        let (handle, unattributed) = self.economy.start_order(order_id)?;
        if unattributed {
            eprintln!("{}", json!({"level": "warn", "operation": "room_mock_order_unattributed", "room_id": self.room_id, "order_id": order_id,
                "hint": "do_order for a first-seen order outside a client callback in a Room with several players; call it from the message handler or declare the order in mock_economy.orders"}));
        }
        Ok(handle)
    }

    fn do_order_poll(&self, handle: u64) -> HostOrderDeliveryPoll {
        self.economy.do_order_poll(handle)
    }

    fn do_order_finish(&self, handle: u64, _deadline_ms: u32) -> Result<(), DoOrderError> {
        self.economy.do_order_finish(handle)
    }

    fn fulfill_enqueue(
        &self,
        write: &cysj_room_sdk::cloud_data_bindings::builda::cloud::types::CloudWriteRequestV1,
    ) -> Result<(), CloudStateError> {
        self.economy.fulfill_enqueue(write)
    }

    fn fulfill_finish(&self, handle: u64) -> Result<(), CloudStateError> {
        // apply already done in do_order_finish for local mock
        let _ = handle;
        Ok(())
    }
}

type RoomJob<R> = Box<dyn FnOnce(&mut RoomCell<R>) + Send>;

/// State owned by one Room thread. Each Room runs on its own OS thread so the SDK's thread-local drivers
/// (Game Data, async runtime, managed queues, order callbacks) stay isolated per Room, like separate online instances.
struct RoomCell<R> {
    room: Option<R>,
    context: RoomContext,
    host: Arc<MockHost>,
}

struct RoomThread<R> {
    jobs: std::sync::mpsc::Sender<RoomJob<R>>,
}

impl<R: Room + Send + 'static> RoomThread<R> {
    /// Start the dedicated Room thread; it exits when the directory drops the Room.
    fn spawn(host: Arc<MockHost>, context: RoomContext, name: String) -> Result<Self, String> {
        let (jobs, receiver) = std::sync::mpsc::channel::<RoomJob<R>>();
        std::thread::Builder::new()
            .name(name)
            .spawn(move || {
                install_room_host(host.clone());
                let mut cell = RoomCell { room: None, context, host };
                while let Ok(job) = receiver.recv() {
                    job(&mut cell);
                }
            })
            .map_err(|error| format!("Unable to start a local Room thread: {error}"))?;
        Ok(Self { jobs })
    }

    /// Run one job on the Room thread and wait for it; None means the Room thread failed.
    fn call<T: Send + 'static>(&self, job: impl FnOnce(&mut RoomCell<R>) -> T + Send + 'static) -> Option<T> {
        let (reply, result) = std::sync::mpsc::sync_channel(1);
        self.jobs
            .send(Box::new(move |cell| {
                let _ = reply.send(job(cell));
            }))
            .ok()?;
        result.recv().ok()
    }
}

/// A player who reached the Room while it still waits for every human (ConnectedPending).
struct Arrival {
    player_id: String,
    session_id: String,
    request_id: String,
}

/// allMembers Confirm state of a Pool/RankPool Room that has not been handed its roster yet.
struct Confirm {
    deadline_at: Instant,
    deadline_millis: u64,
    arrivals: Vec<Arrival>,
}

struct LocalRoom<R> {
    room_id: String,
    generation: u64,
    policy: Arc<MatchPolicy>,
    private: bool,
    released: bool,
    bot_count: u16,
    teams: HashMap<String, usize>,
    confirm: Option<Confirm>,
    seats: std::collections::BTreeMap<String, Seat>,
    /// Players who actively left; like online, they need a new Seat (Ticket) before entering again.
    left_players: std::collections::BTreeSet<String>,
    empty_since: Option<Instant>,
    last_checkpoint: Instant,
    /// Online-equivalent tick schedule: whole-millisecond deltas, bounded catch-up and skipped excess lag.
    tick_clock: TickClock,
    created_at_millis: u64,
    revision: u64,
    host: Arc<MockHost>,
    thread: RoomThread<R>,
    traffic: TrafficBudget,
}

#[derive(Default)]
struct Directory<R> {
    rooms: Vec<LocalRoom<R>>,
    tickets: HashMap<String, TicketRecord>,
    ticket_history: HashMap<String, TicketRecord>,
    ticket_history_order: std::collections::VecDeque<String>,
    ticket_sequences: HashMap<String, u32>,
    private_creates: std::collections::VecDeque<(String, String)>,
    rooms_started: u64,
    latest_generation: u64,
    last_resource_error: Value,
    /// Pushes that must reach the client after the response to the current request (e.g. `confirmed` after `local_room_joined`).
    deferred_pushes: Vec<(String, Value)>,
}

impl<R> Directory<R> {
    fn room(&self, room_id: &str) -> Option<&LocalRoom<R>> {
        self.rooms.iter().find(|room| room.room_id == room_id)
    }

    fn room_mut(&mut self, room_id: &str) -> Option<&mut LocalRoom<R>> {
        self.rooms.iter_mut().find(|room| room.room_id == room_id)
    }

    /// A player may hold a reserved Seat from a new assignment while still in the old Room; the occupied Seat comes first.
    fn seat_room_of(&self, player_id: &str) -> Option<String> {
        let holding = self.rooms.iter().filter(|room| room.seats.contains_key(player_id));
        let mut first = None;
        for room in holding {
            if room.seats[player_id].status != SeatStatus::Reserved {
                return Some(room.room_id.clone());
            }
            first.get_or_insert_with(|| room.room_id.clone());
        }
        first
    }

    /// The Room where the player is connected, waiting to connect or inside the reconnect window, other than `except`.
    fn occupied_room_of(&self, player_id: &str, except: &str) -> Option<String> {
        self.rooms
            .iter()
            .find(|room| room.room_id != except && room.seats.get(player_id).is_some_and(|seat| seat.status != SeatStatus::Reserved))
            .map(|room| room.room_id.clone())
    }

    /// Retire a player's current Ticket into the bounded history.
    fn retire_ticket(&mut self, player_id: &str) {
        let Some(record) = self.tickets.remove(player_id) else { return };
        if self.ticket_history.len() >= TICKET_HISTORY_LIMIT
            && let Some(oldest) = self.ticket_history_order.pop_front()
        {
            self.ticket_history.remove(&oldest);
        }
        self.ticket_history_order.push_back(record.ticket_id.clone());
        self.ticket_history.insert(record.ticket_id.clone(), record);
    }

    /// Whether the given public Ticket ID is the player's current Ticket.
    fn is_current_ticket(&self, player_id: &str, ticket_id: &str) -> bool {
        self.tickets.get(player_id).is_some_and(|record| record.ticket_id == ticket_id)
    }
}

/// Stores shared by every Room of the local game, as game-level data is online.
struct SharedStores {
    game_data: Arc<Mutex<GameDataStore>>,
    player_data: Arc<player_data::LocalPlayerData>,
    orders_path: Option<PathBuf>,
    managed_queues: MockManagedQueuesScenario,
}

#[derive(Clone, Copy)]
struct Limits {
    room_limit: u64,
    max_active_rooms: usize,
    reconnect_grace: Duration,
    ticket_grace: Duration,
    empty_room_grace: Duration,
}

impl Default for Limits {
    fn default() -> Self {
        Self {
            room_limit: ROOM_LIMIT,
            max_active_rooms: DEFAULT_MAX_ACTIVE_ROOMS,
            reconnect_grace: RECONNECT_GRACE,
            ticket_grace: TICKET_GRACE,
            empty_room_grace: EMPTY_ROOM_GRACE,
        }
    }
}

struct Application<R> {
    directory: Mutex<Directory<R>>,
    sessions: Mutex<HashMap<String, ClientSession>>,
    diagnostics: Mutex<Diagnostics>,
    faults: Mutex<Vec<MockFaultRule>>,
    trace_sequence: std::sync::atomic::AtomicU64,
    started: Instant,
    scenario: ScenarioFile,
    bot_count: u16,
    matching: Matching,
    shared: SharedStores,
    limits: Limits,
}

impl<R> Application<R> {
    /// Lock the directory; a poisoned lock still holds consistent bookkeeping because Room code runs elsewhere.
    fn directory(&self) -> std::sync::MutexGuard<'_, Directory<R>> {
        self.directory.lock().unwrap_or_else(|error| error.into_inner())
    }

    fn next_trace_id(&self) -> String {
        let seq = self.trace_sequence.fetch_add(1, std::sync::atomic::Ordering::Relaxed) + 1;
        format!("local-trace-{seq}")
    }
}

/// Run the local Mock from a plain `fn main` on the Mock's own runtime, so the Room project needs no async
/// runtime dependency. Equivalent to awaiting [`run_from_env`].
pub fn run_from_env_blocking<R: Room + Send + 'static>() -> Result<(), String> {
    tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .map_err(|error| format!("Unable to start the local Mock runtime: {error}"))?
        .block_on(run_from_env::<R>())
}

/// Read local Mock configuration from process arguments and run the user Room.
pub async fn run_from_env<R: Room + Send + 'static>() -> Result<(), String> {
    let mut options = MockOptions::default();
    let mut data_dir = PathBuf::from(".builda-online/mock-data/rust");
    let arguments = std::env::args().skip(1).collect::<Vec<_>>();
    let mut index = 0;
    while index < arguments.len() {
        let name = &arguments[index];
        let value = arguments
            .get(index + 1)
            .ok_or_else(|| format!("Missing value for argument: {name}"))?;
        match name.as_str() {
            "--bind" => options.bind = value.parse().map_err(|_| "Invalid --bind address")?,
            "--scenario" => options.scenario = Some(PathBuf::from(value)),
            "--online-config" => options.online_config = Some(PathBuf::from(value)),
            "--max-active-rooms" => {
                options.max_active_rooms = Some(
                    value
                        .parse::<usize>()
                        .ok()
                        .filter(|count| (1..=256).contains(count))
                        .ok_or("--max-active-rooms must be an integer from 1 to 256")?,
                )
            }
            "--data-dir" => data_dir = PathBuf::from(value),
            _ => return Err(format!("Unknown argument: {name}")),
        }
        index += 2;
    }
    run_inner::<R>(options, Some(data_dir)).await
}

/// Start a Rust Mock that binds only to the loopback address and runs the local Room directory.
pub async fn run<R: Room + Send + 'static>(options: MockOptions) -> Result<(), String> {
    run_inner::<R>(options, None).await
}

/// Validate the Scenario and project config and build the shared local state.
fn build_application<R: Room + Send + 'static>(
    options: &MockOptions,
    data_dir: Option<PathBuf>,
    limits: Limits,
) -> Result<Arc<Application<R>>, String> {
    let scenario = load_scenario(options.scenario.as_deref())?;
    if scenario.room.max_players == 0 || scenario.room.max_players as usize > limit("configuration", "players_per_room") { return Err("Scenario max_players must be from 1 to 50".into()); }
    let matching = match options.online_config.as_deref() {
        Some(path) => Matching::load(path, scenario.room.tick_rate.max(1))?,
        None => Matching::legacy(&scenario.room.match_key, scenario.room.max_players, scenario.room.tick_rate.max(1)),
    };
    let bot_count = scenario.bots.len().min(usize::from(u16::MAX)) as u16;
    for policy in matching.policies.values() {
        if policy.mode == MatchMode::Room && bot_count >= policy.capacity {
            return Err(format!("Scenario bots leave no human seat in matchKey {}", policy.match_key));
        }
    }
    let root = MockHost::new(scenario.room.room_id.clone());
    if let Some(dir) = data_dir {
        persistence::ensure_game(&dir, &scenario.room.game_id)?;
        root.game_data.lock().map_err(|_| "Local Mock data lock failed")?.enable_persistence(dir.join("game-data.json"))?;
        root.player_data.enable_persistence(dir.join("player-data.json"))?;
        root.economy.enable_persistence(dir.join("orders.json"))?;
    }
    for order in &scenario.mock_economy.orders {
        if !order.order_id.is_empty() && !order.user_id.is_empty() && !order.pay_id.is_empty() {
            root.player_data.order_or_insert(&order.order_id, &order.user_id, &order.pay_id);
        }
    }
    root.configure_managed_queues(&scenario.mock_managed_queues, true)?;
    // An unset table map reads as NotFound, the same as an empty one; only one Scenario per process sets it.
    if !scenario.mock_config_tables.is_empty() {
        let _ = MOCK_CONFIG_TABLES.set(scenario.mock_config_tables.iter()
            .map(|(name, table)| (name.clone(), table.to_string())).collect());
    }
    let shared = SharedStores {
        game_data: root.game_data.clone(),
        player_data: root.player_data.clone(),
        orders_path: root.economy.persistence_path(),
        managed_queues: scenario.mock_managed_queues.clone(),
    };
    Ok(Arc::new(Application {
        directory: Mutex::new(Directory {
            rooms: Vec::new(),
            tickets: HashMap::new(),
            ticket_history: HashMap::new(),
            ticket_history_order: std::collections::VecDeque::new(),
            ticket_sequences: HashMap::new(),
            private_creates: std::collections::VecDeque::new(),
            rooms_started: 0,
            latest_generation: 0,
            last_resource_error: Value::Null,
            deferred_pushes: Vec::new(),
        }),
        sessions: Mutex::new(HashMap::new()),
        diagnostics: Mutex::new(Diagnostics::default()),
        faults: Mutex::new(options.faults.clone()),
        trace_sequence: std::sync::atomic::AtomicU64::new(0),
        started: Instant::now(),
        scenario,
        bot_count,
        matching,
        shared,
        limits: Limits {
            max_active_rooms: options.max_active_rooms.unwrap_or(limits.max_active_rooms),
            ..limits
        },
    }))
}

async fn run_inner<R: Room + Send + 'static>(options: MockOptions, data_dir: Option<PathBuf>) -> Result<(), String> {
    if !options.bind.ip().is_loopback() {
        return Err("Room Mock may only bind to a loopback address".to_string());
    }
    let application = build_application::<R>(&options, data_dir, Limits::default())?;
    let tick_application = Arc::clone(&application);
    let tick_rate = application.matching.tick_rate.max(1);
    let tick_task = tokio::spawn(async move {
        // The pass runs at least as often as ticks are due; each Room's clock decides how many ticks run.
        let pass_ms = (1_000 / u64::from(tick_rate)).max(1);
        let mut interval = time::interval(std::time::Duration::from_millis(pass_ms));
        interval.set_missed_tick_behavior(time::MissedTickBehavior::Skip);
        loop {
            interval.tick().await;
            tick_rooms(&tick_application, Instant::now());
        }
    });
    let router = Router::new()
        .route("/health", get(health::<R>))
        .route("/config", get(config::<R>))
        .route("/ws", get(websocket::<R>))
        .with_state(Arc::clone(&application));
    let listener = TcpListener::bind(options.bind)
        .await
        .map_err(|error| format!("Room Mock failed to listen on {}: {error}", options.bind))?;
    println!(
        "{}",
        json!({"level": "info", "operation": "room_mock_start", "resource_policy":"warn", "diagnostics_url":format!("http://{}/health", options.bind), "bind": options.bind.to_string(), "room_runtime": "language_mock", "transport": "local_mock_websocket", "match_keys": application.matching.policies.keys().collect::<Vec<_>>(), "max_concurrent_rooms": application.limits.max_active_rooms})
    );
    let result = axum::serve(listener, router)
        .with_graceful_shutdown(shutdown_signal())
        .await
        .map_err(|error| format!("Room Mock server failed: {error}"));
    tick_task.abort();
    let mut directory = application.directory();
    let room_ids = directory.rooms.iter().map(|room| room.room_id.clone()).collect::<Vec<_>>();
    for room_id in room_ids {
        dispose_room(&application, &mut directory, &room_id, DisposeReason::Shutdown, None);
    }
    result
}

/// Drive every Room, run the ticks its clock has due (with online deltas and catch-up), probe checkpoints and run the scheduler.
fn tick_rooms<R: Room + Send + 'static>(application: &Arc<Application<R>>, now: Instant) {
    let mut directory = application.directory();
    let room_ids = directory.rooms.iter().map(|room| room.room_id.clone()).collect::<Vec<_>>();
    for room_id in &room_ids {
        let Some(deltas) = directory.room_mut(room_id).map(|room| room.tick_clock.due(now)) else {
            continue;
        };
        let mut deltas = deltas.into_iter();
        let first = deltas.next();
        run_room(application, &mut directory, room_id, move |cell| {
            let RoomCell { room, context, .. } = cell;
            if let Some(room) = room.as_mut() {
                drive_game_data();
                drive_game_queues();
                if let Some(delta_ms) = first {
                    room.on_tick(context, delta_ms);
                }
                drive_order_callbacks();
            }
        });
        // Catch-up ticks run one by one so a Room closed by an earlier tick receives no more.
        for delta_ms in deltas {
            if directory.room(room_id).is_none() {
                break;
            }
            run_room(application, &mut directory, room_id, move |cell| {
                let RoomCell { room, context, .. } = cell;
                if let Some(room) = room.as_mut() {
                    room.on_tick(context, delta_ms);
                    drive_order_callbacks();
                }
            });
        }
    }
    for room_id in &room_ids {
        check_room_checkpoint(application, &mut directory, room_id);
    }
    sweep_rooms(application, &mut directory, now);
}

/// Convert a public Scenario and the Room's matchKey into a RoomContext with semantics shared by both languages.
fn room_context(scenario: &ScenarioFile, room_id: &str, policy: &MatchPolicy, private: bool, tick_rate: u16, formation: Option<(&[FormedTeam], u64)>) -> RoomContext {
    let entry_kind = if formation.is_some() {
        RoomEntryKind::Matchmaking
    } else if private {
        RoomEntryKind::Private
    } else if !policy.legacy {
        if policy.mode == MatchMode::Room { RoomEntryKind::Direct } else { RoomEntryKind::Matchmaking }
    } else {
        match scenario.room.entry_kind.as_str() {
            "matchmaking" => RoomEntryKind::Matchmaking,
            "lobby" => RoomEntryKind::Lobby,
            "private" => RoomEntryKind::Private,
            "tournament" => RoomEntryKind::Tournament,
            _ => RoomEntryKind::Direct,
        }
    };
    let mut roster = scenario
        .actors
        .iter()
        .enumerate()
        .map(|(index, actor)| RoomRosterSeat {
            seat_id: actor
                .seat_id
                .clone()
                .unwrap_or_else(|| format!("seat-{}", index + 1)),
            team_id: actor
                .team_id
                .clone()
                .unwrap_or_else(|| "team-1".to_string()),
            occupant_kind: RoomOccupantKind::Human,
            user_id: Some(actor.player_id.clone()),
            bot_id: None,
        })
        .collect::<Vec<_>>();
    roster.extend(scenario.bots.iter().enumerate().map(|(index, bot)| {
        RoomRosterSeat {
            seat_id: bot
                .seat_id
                .clone()
                .unwrap_or_else(|| format!("bot-seat-{}", index + 1)),
            team_id: bot
                .team_id
                .clone()
                .unwrap_or_else(|| "team-bot".to_string()),
            occupant_kind: RoomOccupantKind::Bot,
            user_id: None,
            bot_id: Some(bot.bot_id.clone()),
        }
    }));
    if let Some((teams, generation)) = formation {
        // Team IDs are team indexes like online; Bots are platform Seats without a user.
        roster = teams
            .iter()
            .enumerate()
            .flat_map(|(team_index, team)| {
                let humans = team.player_ids.iter().map(move |player_id| RoomRosterSeat {
                    seat_id: format!("seat-{player_id}"),
                    team_id: team.team_id.clone().unwrap_or_else(|| team_index.to_string()),
                    occupant_kind: RoomOccupantKind::Human,
                    user_id: Some(player_id.clone()),
                    bot_id: None,
                });
                let bots = (0..team.bot_count).map(move |bot_index| {
                    let bot_id = format!("bot-{generation}-{team_index}-{}", bot_index + 1);
                    RoomRosterSeat {
                        seat_id: format!("bot-seat-{bot_id}"),
                        team_id: team.team_id.clone().unwrap_or_else(|| team_index.to_string()),
                        occupant_kind: RoomOccupantKind::Bot,
                        user_id: None,
                        bot_id: Some(bot_id),
                    }
                });
                humans.chain(bots)
            })
            .collect();
    }
    let match_mode = if policy.legacy { scenario.room.match_mode.as_str() } else { policy.mode.as_str() };
    RoomContext {
        room_id: room_id.to_string(),
        room_name: if policy.legacy { scenario.room.room_name.clone() } else { room_id.to_string() },
        tick_rate,
        max_players: policy.capacity,
        schema_version: 1,
        entry_kind,
        game_id: scenario.room.game_id.clone(),
        server_release_id: "local-mock".to_string(),
        activity_id: scenario.room.activity_id.clone(),
        activity_revision: 1,
        match_id: "local-match".to_string(),
        lobby_id: None,
        lobby_version: None,
        match_key: if policy.legacy { scenario.room.match_key.clone() } else { policy.match_key.clone() },
        match_mode: match match_mode {
            "pool" => cysj_room_sdk::RoomMatchMode::Pool,
            "rank_pool" => cysj_room_sdk::RoomMatchMode::RankPool,
            _ => cysj_room_sdk::RoomMatchMode::Room,
        },
        room_route: scenario.room.room_route.clone(),
        room_type: scenario.room.room_type.clone(),
        artifact_id: "local-source".to_string(),
        roster,
        launch_context_json: scenario.launch_context.to_string(),
    }
}

/// Return Mock health information that contains no gameplay payloads.
async fn health<R: Room + Send + 'static>(State(application): State<Arc<Application<R>>>) -> Json<Value> {
    let directory = application.directory();
    let clients = application.sessions.lock().map(|sessions| sessions.len()).unwrap_or_default();
    let rooms = directory
        .rooms
        .iter()
        .map(|room| json!({"room_id": room.room_id, "room_generation": room.generation, "match_key": queue_name(&application, room), "mode": room.policy.mode.as_str(), "access_kind": access_kind(room), "admission_state": admission_state(room), "capacity": room.policy.capacity, "occupied_seats": occupied(&application, room), "online_players": online_seats(room).len(), "bots": room.bot_count, "confirming": room.confirm.is_some()}))
        .collect::<Vec<_>>();
    let waiting_tickets = directory.tickets.values().filter(|record| record.status == "waiting").count();
    Json(
        json!({"status": "ok", "last_resource_error": directory.last_resource_error, "resource_diagnostics":application.diagnostics.lock().map(|d| d.report()).unwrap_or(Value::Null), "implementation": "rust-room-mock", "room_runtime": "language_mock", "transport": "local_mock_websocket", "room_id": application.scenario.room.room_id, "lifecycle": if directory.rooms.is_empty() { "idle" } else { "active" }, "active_rooms": directory.rooms.len(), "room_generation": directory.latest_generation, "remaining_rooms": application.limits.room_limit.saturating_sub(directory.rooms_started), "connected_clients": clients, "rooms": rooms, "waiting_tickets": waiting_tickets}),
    )
}

/// Return the explicit capability boundary used by clients and diagnostic tools.
async fn config<R: Room + Send + 'static>(State(application): State<Arc<Application<R>>>) -> Json<Value> {
    let limits = application.limits;
    let match_keys = application
        .matching
        .policies
        .values()
        .map(|policy| json!({"match_key": policy.match_key, "mode": policy.mode.as_str(), "capacity": policy.capacity, "public_matchmaking": policy.public_matchmaking, "create_public_room": policy.create_public_room, "private_rooms_enabled": policy.private_rooms_enabled}))
        .collect::<Vec<_>>();
    Json(
        json!({"environment": "local", "mode": "room_mock", "resource_policy":"warn", "timed_quota_headroom":1.25, "enforces_host_budgets":false, "observes_host_budgets":true, "checks_checkpoint_payload":true, "enforces_network_quotas":false, "observes_network_quotas":true, "simulates_wasm_memory":false, "simulates_cpu_fuel":false, "implementation": "rust-room-mock", "room_id": application.scenario.room.room_id, "game_id": application.scenario.room.game_id, "executes_room_source": true, "builds_wasm": false, "room_runtime": "language_mock", "transport": "local_mock_websocket", "uses_webrtc": false, "simulates_real_auth": false, "simulates_matchmaking": false, "simulates_party": false, "simulates_lobby": false, "simulates_invites": false, "provides_security_isolation": false, "lazy_room_initialization": true, "automatic_empty_room_reaping": true, "reconnect_grace_ms": limits.reconnect_grace.as_millis(), "ticket_grace_ms": limits.ticket_grace.as_millis(), "empty_room_grace_ms": limits.empty_room_grace.as_millis(), "max_sequential_rooms": limits.room_limit, "simulates_room_directory": true, "simulates_private_rooms": true, "max_concurrent_rooms": limits.max_active_rooms, "online_config_loaded": application.matching.strict, "simulates_pool_formation": application.matching.strict, "simulates_confirm": application.matching.strict, "simulates_bot_fill": application.matching.strict, "confirm_window_cap_ms": LOCAL_CONFIRM_WINDOW_CAP.as_millis(), "match_keys": match_keys}),
    )
}

/// Upgrade a local client WebSocket.
async fn websocket<R: Room + Send + 'static>(
    State(application): State<Arc<Application<R>>>,
    upgrade: WebSocketUpgrade,
) -> Response {
    upgrade.max_message_size(16 * 1024 * 1024).on_upgrade(move |socket| serve_socket(application, socket))
}

/// Drive a single client connection and trigger onDisconnect when it closes.
async fn serve_socket<R: Room + Send + 'static>(application: Arc<Application<R>>, socket: WebSocket) {
    let session_id = format!("local-session-{}", Uuid::new_v4().simple());
    let (sender, mut receiver) = mpsc::unbounded_channel();
    if let Ok(mut sessions) = application.sessions.lock() {
        sessions.insert(
            session_id.clone(),
            ClientSession {
                sender,
                player_id: String::new(),
                room_id: None,
            },
        );
    }
    let (mut output, mut input) = socket.split();
    let writer = tokio::spawn(async move {
        while let Some(message) = receiver.recv().await {
            if output.send(message).await.is_err() {
                break;
            }
        }
    });
    while let Some(Ok(message)) = input.next().await {
        let Message::Text(text) = message else {
            continue;
        };
        let response = match serde_json::from_str::<Value>(&text) {
            Ok(request) => handle_request(&application, &session_id, request),
            Err(error) => {
                error_response("", ERROR_INVALID_MESSAGE, &format!("Invalid JSON: {error}"))
            }
        };
        if !response.is_null() {
            send_value(&application, &session_id, response);
        }
        let mut directory = application.directory();
        send_deferred_pushes(&application, &mut directory);
    }
    disconnect_session(&application, &session_id);
    writer.abort();
}

/// Count Scenario bots toward capacity because online Bots occupy Seats too.
fn occupied<R>(_application: &Application<R>, room: &LocalRoom<R>) -> u16 {
    (room.seats.len().min(usize::from(u16::MAX)) as u16).saturating_add(room.bot_count)
}

fn available<R>(application: &Application<R>, room: &LocalRoom<R>) -> u16 {
    room.policy.capacity.saturating_sub(occupied(application, room))
}

fn online_seats<R>(room: &LocalRoom<R>) -> Vec<&Seat> {
    room.seats.values().filter(|seat| seat.status == SeatStatus::Online).collect()
}

fn online_session_ids<R>(room: &LocalRoom<R>) -> Vec<String> {
    online_seats(room).into_iter().map(|seat| seat.session_id.clone()).collect()
}

fn access_kind<R>(room: &LocalRoom<R>) -> &'static str {
    if room.private { "private" } else { "public" }
}

fn admission_state<R>(room: &LocalRoom<R>) -> &'static str {
    if room.released { "released" } else { "locked" }
}

fn queue_name<R>(application: &Application<R>, room: &LocalRoom<R>) -> String {
    if room.policy.legacy { application.scenario.room.match_key.clone() } else { room.policy.match_key.clone() }
}

fn seat_client(seat: &Seat) -> RoomClient {
    RoomClient {
        session_id: seat.session_id.clone(),
        user_id: seat.player_id.clone(),
        role_id: seat.player_id.clone(),
        seat_id: seat.seat_id.clone(),
        presence_epoch: seat.presence_epoch,
    }
}

/// Run a user callback on the Room thread, then dispatch the Host commands it produced.
fn run_room<R: Room + Send + 'static, T: Send + 'static>(
    application: &Arc<Application<R>>,
    directory: &mut Directory<R>,
    room_id: &str,
    job: impl FnOnce(&mut RoomCell<R>) -> T + Send + 'static,
) -> Option<T> {
    let room = directory.room(room_id)?;
    let members = room.seats.keys().cloned().collect::<Vec<_>>();
    let result = room.thread.call(move |cell| {
        cell.host.prepare_callback();
        cell.host.economy.begin_callback(members);
        let result = job(cell);
        cell.host.economy.end_callback();
        result
    });
    if result.is_none() {
        fail_room(application, directory, room_id);
        return None;
    }
    dispatch_commands(application, directory, room_id);
    result
}

/// A Room thread that panicked cannot continue; close it like an online runtime failure.
fn fail_room<R: Room + Send + 'static>(application: &Arc<Application<R>>, directory: &mut Directory<R>, room_id: &str) {
    let error = json!({"error_code": "ROOM_RUNTIME_ERROR", "resource": "callback", "used": Value::Null, "limit": Value::Null});
    eprintln!("{}", json!({"level": "error", "operation": "room_mock_resource_limit", "room_id": room_id, "error_code": "ROOM_RUNTIME_ERROR", "resource": "callback"}));
    directory.last_resource_error = error.clone();
    if let Some(room) = directory.room(room_id) {
        let mut payload = error;
        if let Value::Object(fields) = &mut payload {
            fields.insert("reason".into(), json!("runtime_error"));
            fields.insert("message".into(), json!("Local Room resource validation failed"));
        }
        let bytes = serde_json::to_vec(&payload).unwrap_or_default();
        for session_id in online_session_ids(room) {
            raw_push_envelope(application, room_id, &session_id, RoomChannel::ControlReliable, "room_closed", bytes.clone());
        }
    }
    detach_room(application, directory, room_id);
}

/// Remove a Room from the directory and release every Seat, Ticket and session binding it owned.
fn detach_room<R>(application: &Application<R>, directory: &mut Directory<R>, room_id: &str) -> Option<LocalRoom<R>> {
    if let Some(confirm) = directory.room_mut(room_id).and_then(|room| room.confirm.take()) {
        // Closed before every human arrived: end the formed Tickets and answer the joins still waiting.
        let players = directory.room(room_id).map(|room| room.seats.keys().cloned().collect::<Vec<_>>()).unwrap_or_default();
        for player_id in players {
            if directory.tickets.get(&player_id).is_some_and(|ticket| ticket.room_id.as_deref() == Some(room_id)) {
                update_ticket(application, directory, &player_id, "failed", Some("room_lost"), None);
            }
        }
        for arrival in confirm.arrivals {
            send_value(application, &arrival.session_id, room_error(&arrival.request_id, "ROOM_NOT_FOUND", "Local Room closed while waiting for other players"));
        }
    }
    let index = directory.rooms.iter().position(|room| room.room_id == room_id)?;
    let room = directory.rooms.remove(index);
    for player_id in room.seats.keys() {
        if directory.tickets.get(player_id).is_some_and(|ticket| ticket.room_id.as_deref() == Some(room_id)) {
            directory.retire_ticket(player_id);
        }
    }
    if let Ok(mut sessions) = application.sessions.lock() {
        for session in sessions.values_mut() {
            if session.room_id.as_deref() == Some(room_id) {
                session.room_id = None;
            }
        }
    }
    Some(room)
}

/// Run onDispose on the Room thread, then drop the Room and its thread.
fn dispose_room<R: Room + Send + 'static>(
    application: &Arc<Application<R>>,
    directory: &mut Directory<R>,
    room_id: &str,
    reason: DisposeReason,
    scheduler_reason: Option<&str>,
) {
    let Some(room) = detach_room(application, directory, room_id) else { return };
    let _ = room.thread.call(move |cell| {
        discard_game_data_generation();
        discard_game_queues_generation();
        cell.host.prepare_callback();
        let RoomCell { room, context, .. } = cell;
        if let Some(mut room) = room.take() {
            room.on_dispose(context, reason);
        }
    });
    let _ = room.host.drain();
    if let Some(scheduler_reason) = scheduler_reason {
        println!(
            "{}",
            json!({"level": "info", "operation": "room_mock_room_dispose", "room_id": room.room_id, "room_generation": room.generation, "reason": scheduler_reason})
        );
    }
}

/// Pick a Room ID: keep the Scenario ID while free so single-Room projects see the same ID as before.
fn next_room_id<R>(application: &Application<R>, directory: &Directory<R>, generation: u64) -> String {
    let base = &application.scenario.room.room_id;
    if directory.room(base).is_some() { format!("{base}-{generation}") } else { base.clone() }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum CreateError {
    TotalLimit,
    ActiveLimit,
    Failed,
}

/// Create a Room on demand for one matchKey and run onCreate on its own thread.
fn create_room<R: Room + Send + 'static>(
    application: &Arc<Application<R>>,
    directory: &mut Directory<R>,
    policy: &Arc<MatchPolicy>,
    private: bool,
    formation: Option<&[FormedTeam]>,
) -> Result<String, CreateError> {
    if directory.rooms_started >= application.limits.room_limit {
        return Err(CreateError::TotalLimit);
    }
    if directory.rooms.len() >= application.limits.max_active_rooms {
        return Err(CreateError::ActiveLimit);
    }
    let generation = directory.latest_generation.saturating_add(1);
    let room_id = next_room_id(application, directory, generation);
    let mut host = MockHost::with_game_data(room_id.clone(), application.shared.game_data.clone());
    host.player_data = application.shared.player_data.clone();
    host.economy.player_data = host.player_data.clone();
    if let Some(path) = application.shared.orders_path.clone()
        && let Err(error) = host.economy.enable_persistence(path)
    {
        eprintln!("{error}");
        return Err(CreateError::Failed);
    }
    if directory.rooms.is_empty() {
        host.player_data.reset_room();
    }
    if let Ok(mut state) = host.state.lock() {
        state.random_state = 0x9e37_79b9_7f4a_7c15_u64.wrapping_add(directory.rooms_started);
    }
    let host = Arc::new(host);
    let _ = host.configure_managed_queues(&application.shared.managed_queues, false);
    let context = room_context(&application.scenario, &room_id, policy, private, application.matching.tick_rate, formation.map(|teams| (teams, generation)));
    let thread = RoomThread::<R>::spawn(host.clone(), context, format!("builda-room-{generation}")).map_err(|error| {
        eprintln!("{error}");
        CreateError::Failed
    })?;
    directory.rooms_started = directory.rooms_started.saturating_add(1);
    directory.latest_generation = generation;
    directory.rooms.push(LocalRoom {
        room_id: room_id.clone(),
        generation,
        policy: policy.clone(),
        private,
        // Online Pool/RankPool Rooms are always locked and receive their whole roster from one formation.
        released: policy.mode == MatchMode::Room && !private,
        bot_count: match formation {
            Some(teams) => teams.iter().map(|team| team.bot_count).sum(),
            None => application.bot_count,
        },
        teams: formation
            .map(|teams| teams.iter().enumerate().flat_map(|(index, team)| team.player_ids.iter().map(move |player_id| (player_id.clone(), index))).collect())
            .unwrap_or_default(),
        confirm: None,
        seats: std::collections::BTreeMap::new(),
        left_players: std::collections::BTreeSet::new(),
        empty_since: None,
        last_checkpoint: Instant::now(),
        tick_clock: TickClock::new(application.matching.tick_rate, Instant::now()),
        created_at_millis: now_millis(),
        revision: 1,
        host,
        thread,
        traffic: TrafficBudget::default(),
    });
    let created = run_room(application, directory, &room_id, |cell| {
        discard_game_data_generation();
        discard_game_queues_generation();
        let mut room = R::default();
        room.on_create(&mut cell.context);
        if let Err(error) = room.load_game_queue_registrations() { log_game_queue_sync_error(error); }
        cell.room = Some(room);
    });
    if created.is_none() || directory.room(&room_id).is_none() {
        return Err(CreateError::Failed);
    }
    if let Some(room) = directory.room(&room_id) {
        println!(
            "{}",
            json!({"level": "info", "operation": "room_mock_room_start", "room_id": room_id, "room_generation": generation, "match_key": queue_name(application, room), "access_kind": access_kind(room)})
        );
    }
    Ok(room_id)
}

/// Reserve a Seat; it counts toward capacity until the reservation, the player or the Room ends.
fn reserve_seat<R>(application: &Application<R>, room: &mut LocalRoom<R>, player_id: &str) {
    room.left_players.remove(player_id);
    room.seats.insert(
        player_id.to_string(),
        Seat {
            player_id: player_id.to_string(),
            seat_id: format!("seat-{player_id}"),
            status: SeatStatus::Reserved,
            presence_epoch: 0,
            session_id: String::new(),
            reserved_until: Instant::now() + application.limits.ticket_grace,
            deadline_at: Instant::now(),
            ever_joined: false,
        },
    );
    room.empty_since = None;
    room.revision = room.revision.saturating_add(1);
}

/// Remove a Seat and the Ticket that pointed at it.
fn remove_seat<R>(application: &Application<R>, directory: &mut Directory<R>, room_id: &str, player_id: &str) -> Option<Seat> {
    let seat = directory.room_mut(room_id)?.seats.remove(player_id)?;
    if let Some(room) = directory.room_mut(room_id) {
        room.revision = room.revision.saturating_add(1);
    }
    if directory.tickets.get(player_id).is_some_and(|ticket| ticket.room_id.as_deref() == Some(room_id)) {
        directory.retire_ticket(player_id);
    }
    if let Ok(mut sessions) = application.sessions.lock() {
        for session in sessions.values_mut() {
            if session.player_id == player_id && session.room_id.as_deref() == Some(room_id) {
                session.room_id = None;
            }
        }
    }
    Some(seat)
}

/// Public Rooms that automatic Room-mode matchmaking may fill; fullest first keeps players together.
fn best_public_room<R>(application: &Application<R>, directory: &Directory<R>, policy: &Arc<MatchPolicy>) -> Option<String> {
    directory
        .rooms
        .iter()
        .filter(|room| Arc::ptr_eq(&room.policy, policy) && !room.private && room.released && available(application, room) > 0)
        .max_by(|left, right| occupied(application, left).cmp(&occupied(application, right)).then(right.generation.cmp(&left.generation)))
        .map(|room| room.room_id.clone())
}


fn seat_payload<R>(room: &LocalRoom<R>, seat: &Seat) -> Value {
    let team_index = room.teams.get(&seat.player_id).copied().unwrap_or_default();
    json!({"seat_id": seat.seat_id, "role_id": seat.player_id, "team_index": team_index, "status": seat.status.as_str(), "presence_epoch": seat.presence_epoch})
}

/// Public RoomDirectory projection; Worker routing and credentials never appear locally either.
fn directory_view<R>(application: &Application<R>, room: &LocalRoom<R>) -> Value {
    let policy = &room.policy;
    let seats = room.seats.values().map(|seat| (seat.seat_id.clone(), seat_payload(room, seat))).collect::<Map<_, _>>();
    json!({
        "room_id": room.room_id,
        "room_generation": room.generation,
        "phase": if policy.mode == MatchMode::Room || room.private { "open" } else if room.confirm.is_some() { "preparing" } else { "running" },
        "admission_state": admission_state(room),
        "access_kind": access_kind(room),
        "activity": {
            "activity_id": application.scenario.room.activity_id,
            "game_id": application.scenario.room.game_id,
            "queue_name": queue_name(application, room),
            "revision": 1,
            "mode": policy.mode.as_str(),
            "room_player_num": policy.capacity,
            "team_player_nums": if policy.factions.is_empty() { vec![policy.team_size; usize::from(policy.team_count)] } else { policy.factions.iter().map(|faction| faction.size).collect::<Vec<_>>() },
            "tick_rate": application.matching.tick_rate,
            "room_policy": {
                "public_matchmaking": policy.public_matchmaking,
                "create_public_room": policy.create_public_room,
                "private_rooms_enabled": policy.private_rooms_enabled,
            },
        },
        "capacity": policy.capacity,
        "occupied": online_seats(room).len(),
        "occupied_seats": occupied(application, room),
        "available_seats": available(application, room),
        "seats": seats,
        "created_at_millis": room.created_at_millis,
        "revision": room.revision,
        "activity_revision": 1,
        "room_revision": room.revision,
        "transport": "local",
    })
}

/// Build the Ticket snapshot the client SDKs already understand.
fn ticket_payload<R>(application: &Application<R>, directory: &Directory<R>, record: &TicketRecord) -> Value {
    let mut ticket = json!({
        "ticket_id": record.ticket_id,
        "ticket_version": record.version,
        "match_key": record.match_key,
        "mode": record.mode,
        "status": record.status,
        "activity_id": application.scenario.room.activity_id,
        "created_at_millis": record.created_at_millis,
        "match_deadline_at_millis": record.deadline_at_millis,
    });
    if let Value::Object(fields) = &mut ticket {
        if let Some(faction) = &record.faction_id { fields.insert("member_factions".into(), json!({record.player_id.clone(): faction})); }
        if let Some(reason) = record.terminal_reason {
            fields.insert("terminal_reason".into(), json!(reason));
        }
        if let Some(score) = record.score {
            fields.insert("rank_score".into(), json!(score));
        }
        if record.status == "room_ready"
            && let Some(confirm) = record.room_id.as_deref().and_then(|room_id| directory.room(room_id)).and_then(|room| room.confirm.as_ref())
        {
            fields.insert("confirm_deadline_at_millis".into(), json!(confirm.deadline_millis));
        }
        if !TERMINAL_TICKET_STATUSES.contains(&record.status)
            && record.status != "waiting"
            && let Some(room) = record.room_id.as_deref().and_then(|room_id| directory.room(room_id))
        {
            let epoch = room.seats.get(&record.player_id).map(|seat| seat.presence_epoch).unwrap_or_default();
            fields.insert(
                "assignment".into(),
                json!({
                    "assignment_id": if record.round > 1 { format!("local-assignment-{}-{}", record.player_id, record.round) } else { format!("local-assignment-{}", record.player_id) },
                    "transport": "local",
                    "match_id": "local-match",
                    "round_id": if record.round > 1 { format!("local-round-{}", record.round) } else { "local-round".to_string() },
                    "room_id": room.room_id,
                    "room_generation": room.generation,
                    "generation": room.generation,
                    "presence_epoch": epoch,
                }),
            );
        }
    }
    ticket
}

/// Change a Ticket, bump its version and push the new snapshot to its owner.
fn update_ticket<R>(application: &Application<R>, directory: &mut Directory<R>, player_id: &str, status: &'static str, terminal_reason: Option<&'static str>, room_id: Option<String>) {
    let Some(record) = directory.tickets.get_mut(player_id) else { return };
    record.status = status;
    record.terminal_reason = terminal_reason;
    record.room_id = room_id;
    record.version = record.version.saturating_add(1);
    let Some(record) = directory.tickets.get(player_id) else { return };
    let ticket = ticket_payload(application, directory, record);
    send_to_player(application, player_id, response("match_ticket_updated", ticket, ""));
}

/// Retry waiting Tickets: Room-mode placement after Rooms release or empty, Pool/RankPool formation otherwise.
fn admit_waiting_tickets<R: Room + Send + 'static>(application: &Arc<Application<R>>, directory: &mut Directory<R>) {
    let strict = application.matching.strict;
    let waiting = directory
        .tickets
        .values()
        .filter(|record| record.status == "waiting")
        .map(|record| (record.player_id.clone(), record.policy.clone(), record.allow_create, record.deadline_at_millis))
        .collect::<Vec<_>>();
    for (player_id, policy, allow_create, deadline_at_millis) in waiting {
        if now_millis() >= deadline_at_millis {
            update_ticket(application, directory, &player_id, "timeout", Some("match_deadline"), None);
            continue;
        }
        if directory.seat_room_of(&player_id).is_some() || (strict && policy.mode != MatchMode::Room) {
            continue;
        }
        let mut room_id = best_public_room(application, directory, &policy);
        if room_id.is_none() && allow_create && policy.create_public_room {
            room_id = create_room(application, directory, &policy, false, None).ok();
        }
        let Some(room_id) = room_id else { continue };
        if let Some(room) = directory.room_mut(&room_id) {
            reserve_seat(application, room, &player_id);
        }
        update_ticket(application, directory, &player_id, "room_ready", None, Some(room_id));
    }
    if strict {
        let pools = application.matching.policies.values().filter(|policy| policy.mode != MatchMode::Room).cloned().collect::<Vec<_>>();
        for policy in pools {
            form_pool_rooms(application, directory, &policy);
        }
    }
}

/// Form as many Pool/RankPool Rooms as the waiting Tickets allow; each Room then waits for every human (allMembers Confirm).
fn form_pool_rooms<R: Room + Send + 'static>(application: &Arc<Application<R>>, directory: &mut Directory<R>, policy: &Arc<MatchPolicy>) {
    loop {
        let candidates = directory
            .tickets
            .values()
            // Players may wait for a Pool Room while still in another Room; they must leave it before entering the new one.
            .filter(|record| Arc::ptr_eq(&record.policy, policy) && record.status == "waiting")
            .map(|record| Candidate { player_id: record.player_id.clone(), created_at_millis: record.created_at_millis, faction_id: record.faction_id.clone(), score: record.score.unwrap_or(0) })
            .collect::<Vec<_>>();
        let Some(teams) = form_match(policy, &candidates, now_millis()) else { return };
        let Ok(room_id) = create_room(application, directory, policy, false, Some(&teams)) else { return };
        let window = Duration::from_secs(u64::from(policy.confirm_timeout_seconds.unwrap_or(30))).min(LOCAL_CONFIRM_WINDOW_CAP);
        let deadline_millis = now_millis() + window.as_millis() as u64;
        let Some(room) = directory.room_mut(&room_id) else { return };
        room.confirm = Some(Confirm { deadline_at: Instant::now() + window, deadline_millis, arrivals: Vec::new() });
        let players = teams.iter().flat_map(|team| team.player_ids.clone()).collect::<Vec<_>>();
        for player_id in &players {
            reserve_seat(application, room, player_id);
        }
        let (humans, bots) = (room.seats.len(), room.bot_count);
        for player_id in &players {
            update_ticket(application, directory, player_id, "room_ready", None, Some(room_id.clone()));
        }
        println!(
            "{}",
            json!({"level": "info", "operation": "room_mock_match_formed", "room_id": room_id, "match_key": policy.match_key, "humans": humans, "bots": bots, "confirm_deadline_at_millis": deadline_millis})
        );
    }
}

/// Every human arrived: hand the whole roster to the Room at once, then answer the waiting joins.
fn commit_room<R: Room + Send + 'static>(application: &Arc<Application<R>>, directory: &mut Directory<R>, room_id: &str) {
    let Some(confirm) = directory.room_mut(room_id).and_then(|room| room.confirm.take()) else { return };
    for arrival in &confirm.arrivals {
        let Some(client) = directory.room_mut(room_id).and_then(|room| room.seats.get_mut(&arrival.player_id)).map(|seat| {
            seat.status = SeatStatus::Online;
            seat.ever_joined = true;
            seat_client(seat)
        }) else { continue };
        run_room(application, directory, room_id, move |cell| {
            cell.host.economy.set_caller(&client.user_id);
            let RoomCell { room, context, .. } = cell;
            if let Some(room) = room.as_mut() {
                room.on_join(context, client);
                drive_order_callbacks();
            }
        });
    }
    for arrival in &confirm.arrivals {
        let answer = if directory.room(room_id).is_some() {
            answer_joined(application, directory, room_id, &arrival.session_id, &arrival.player_id, &arrival.request_id)
        } else {
            room_error(&arrival.request_id, "ROOM_NOT_FOUND", "Local Room closed while joining")
        };
        send_value(application, &arrival.session_id, answer);
    }
    send_deferred_pushes(application, directory);
    println!("{}", json!({"level": "info", "operation": "room_mock_match_committed", "room_id": room_id, "humans": confirm.arrivals.len()}));
}

/// Confirm deadline passed: absent players' Tickets end, arrived players go back to the queue with their original age.
fn rollback_room<R: Room + Send + 'static>(application: &Arc<Application<R>>, directory: &mut Directory<R>, room_id: &str) {
    let Some(confirm) = directory.room_mut(room_id).and_then(|room| room.confirm.take()) else { return };
    let players = directory.room(room_id).map(|room| room.seats.keys().cloned().collect::<Vec<_>>()).unwrap_or_default();
    for player_id in players {
        if let Some(arrival) = confirm.arrivals.iter().find(|arrival| arrival.player_id == player_id) {
            if let Some(record) = directory.tickets.get_mut(&player_id) {
                record.round = record.round.saturating_add(1);
            }
            update_ticket(application, directory, &player_id, "waiting", None, None);
            set_session_room(application, &arrival.session_id, None);
            send_value(application, &arrival.session_id, room_error(&arrival.request_id, "MATCH_ASSIGNMENT_STALE", "Confirm timed out; the Ticket returned to the queue"));
        } else {
            update_ticket(application, directory, &player_id, "confirm_timeout", Some("confirm_deadline"), None);
        }
    }
    let generation = directory.room(room_id).map(|room| room.generation).unwrap_or_default();
    dispose_room(application, directory, room_id, DisposeReason::Shutdown, None);
    println!("{}", json!({"level": "info", "operation": "room_mock_room_dispose", "room_id": room_id, "room_generation": generation, "reason": "confirm_timeout"}));
}

/// A pending arrival that disconnects or leaves before commit no longer counts as arrived.
fn withdraw_arrival<R>(directory: &mut Directory<R>, room_id: &str, player_id: &str) -> bool {
    let Some(room) = directory.room_mut(room_id) else { return false };
    let Some(confirm) = room.confirm.as_mut() else { return false };
    confirm.arrivals.retain(|arrival| arrival.player_id != player_id);
    match room.seats.get_mut(player_id) {
        Some(seat) if seat.status == SeatStatus::Pending => {
            seat.status = SeatStatus::Reserved;
            seat.session_id.clear();
            true
        }
        _ => false,
    }
}

/// Advance reservations, reconnect windows, empty-Room grace and waiting Tickets for every Room.
fn sweep_rooms<R: Room + Send + 'static>(application: &Arc<Application<R>>, directory: &mut Directory<R>, now: Instant) {
    let room_ids = directory.rooms.iter().map(|room| room.room_id.clone()).collect::<Vec<_>>();
    for room_id in room_ids {
        if let Some(confirm) = directory.room(&room_id).and_then(|room| room.confirm.as_ref()) {
            if now >= confirm.deadline_at {
                rollback_room(application, directory, &room_id);
            }
            continue;
        }
        let expired = directory
            .room(&room_id)
            .map(|room| {
                room.seats
                    .values()
                    .filter(|seat| match seat.status {
                        SeatStatus::Reserved => seat.reserved_until <= now,
                        SeatStatus::Offline => seat.deadline_at <= now,
                        SeatStatus::Online | SeatStatus::Pending => false,
                    })
                    .map(|seat| seat.player_id.clone())
                    .collect::<Vec<_>>()
            })
            .unwrap_or_default();
        for player_id in expired {
            let Some(seat) = remove_seat(application, directory, &room_id, &player_id) else { continue };
            if seat.status == SeatStatus::Offline {
                let client = seat_client(&seat);
                run_room(application, directory, &room_id, move |cell| {
                    cell.host.economy.set_caller(&client.user_id);
                    let RoomCell { room, context, .. } = cell;
                    if let Some(room) = room.as_mut() {
                        room.on_leave(context, client, "reconnect_timeout");
                    }
                });
            }
        }
        let grace = application.limits.empty_room_grace;
        let reap = match directory.room_mut(&room_id) {
            None => false,
            Some(room) if !room.seats.is_empty() => {
                room.empty_since = None;
                false
            }
            Some(room) => match room.empty_since {
                Some(since) => now.saturating_duration_since(since) >= grace,
                None => {
                    room.empty_since = Some(now);
                    false
                }
            },
        };
        if reap {
            dispose_room(application, directory, &room_id, DisposeReason::Shutdown, Some("empty_room"));
        }
    }
    admit_waiting_tickets(application, directory);
}

/// Handle the local control protocol the client SDKs already speak.
fn handle_request<R: Room + Send + 'static>(
    application: &Arc<Application<R>>,
    session_id: &str,
    request: Value,
) -> Value {
    let request_id = request
        .get("request_id")
        .and_then(Value::as_str)
        .unwrap_or_default();
    let message_type = request
        .get("type")
        .and_then(Value::as_str)
        .unwrap_or_default();
    let payload = request
        .get("payload")
        .and_then(Value::as_object)
        .cloned()
        .unwrap_or_default();
    if let Some(injected) = consume_fault(application, message_type, request_id) {
        return injected;
    }
    if message_type == "ping" {
        return response("pong", json!({}), request_id);
    }
    if message_type == "auth" {
        return authenticate(application, session_id, &payload, request_id);
    }
    let player_id = match application
        .sessions
        .lock()
        .ok()
        .and_then(|sessions| sessions.get(session_id).map(|session| session.player_id.clone()))
    {
        Some(player_id) if !player_id.is_empty() => player_id,
        _ => {
            return auth_error_response(
                application,
                request_id,
                "not_authenticated",
                "Local authentication is required",
            );
        }
    };
    let mut directory = application.directory();
    let directory = &mut *directory;
    let caller = Caller { session_id, player_id: &player_id, request_id };
    match message_type {
        "network_clusters_get" => response("network_clusters", json!({"probe_version": 1, "clusters": []}), request_id),
        "network_quality_report_v1" => response("network_quality_report", json!({}), request_id),
        "match_join_room" | "match_join_pool" | "match_join_rank_pool"
        | "match_join_room_v2" | "match_join_pool_v2" | "match_join_rank_pool_v2" | "match_join_pool_v3" | "match_join_rank_pool_v3" => {
            admit(application, directory, &caller, message_type.trim_start_matches("match_join_").trim_end_matches("_v2").trim_end_matches("_v3"), &payload, message_type.ends_with("_v3"))
        }
        "match_ticket_get" | "match_ticket_heartbeat" => {
            let ticket_id = string(&payload, "ticket_id");
            if !directory.is_current_ticket(&player_id, &ticket_id) {
                return match directory.ticket_history.get(&ticket_id).filter(|record| record.player_id == player_id) {
                    Some(record) => response("match_ticket", ticket_payload(application, directory, record), request_id),
                    None => error_response(request_id, ERROR_LOCAL_ROOM, "Local Ticket does not exist"),
                };
            }
            if message_type == "match_ticket_heartbeat" {
                let grace = application.limits.ticket_grace;
                let room_id = directory.tickets.get(&player_id).and_then(|record| record.room_id.clone());
                if let Some(seat) = room_id.and_then(|room_id| directory.room_mut(&room_id)).and_then(|room| room.seats.get_mut(&player_id))
                    && seat.status == SeatStatus::Reserved
                {
                    seat.reserved_until = Instant::now() + grace;
                }
            }
            let record = &directory.tickets[&player_id];
            response("match_ticket", ticket_payload(application, directory, record), request_id)
        }
        "match_ticket_cancel" => cancel_ticket(application, directory, &caller, &payload),
        "room_get" => match target_room(application, directory, &caller, &payload, "room_id") {
            Some(room_id) => response("room", directory_view(application, &directory.rooms.iter().find(|room| room.room_id == room_id).expect("room exists")), request_id),
            None => room_error(request_id, "ROOM_NOT_FOUND", "Room does not exist or belongs to a different game"),
        },
        "room_list" | "room_list_v2" => list_rooms(application, directory, &caller, &payload),
        "room_private_create" => create_private_room(application, directory, &caller, &payload),
        "room_credential" => credential_response(application, directory, &caller, &payload),
        "local_room_join" => join_room(application, directory, &caller, &payload),
        "local_room_data" => room_data(application, directory, &caller, &payload),
        "local_room_leave" => leave_room(application, directory, &caller, &payload),
        value
            if value.starts_with("party_")
                || value.starts_with("lobby_")
                || value.starts_with("room_invite_") =>
        {
            error_response(
                request_id,
                ERROR_NOT_SIMULATED,
                "LOCAL_PLATFORM_API_NOT_SIMULATED: the local Mock does not simulate Party, Lobby or invites",
            )
        }
        _ => error_response(
            request_id,
            ERROR_INVALID_MESSAGE,
            "Room Mock does not support this message",
        ),
    }
}

/// The authenticated caller of one control request.
struct Caller<'a> {
    session_id: &'a str,
    player_id: &'a str,
    request_id: &'a str,
}

/// Resolve the Room a request targets; older clients without IDs use their current Room.
fn target_room<R>(application: &Application<R>, directory: &Directory<R>, caller: &Caller<'_>, payload: &Map<String, Value>, field: &str) -> Option<String> {
    let requested = [field, "room_id", "match_id"].iter().map(|name| string(payload, name)).find(|value| !value.is_empty());
    if let Some(room_id) = requested {
        return directory.room(&room_id).map(|room| room.room_id.clone());
    }
    let current = application
        .sessions
        .lock()
        .ok()
        .and_then(|sessions| sessions.get(caller.session_id).and_then(|session| session.room_id.clone()));
    current.filter(|room_id| directory.room(room_id).is_some()).or_else(|| directory.seat_room_of(caller.player_id))
}

fn clamp_retry_after_millis(remaining_millis: u64) -> u64 {
    remaining_millis.clamp(500, 300_000)
}

fn seat_busy_retry_after_millis<R>(directory: &Directory<R>, room_id: &str, player_id: &str) -> Option<u64> {
    let seat = directory.room(room_id)?.seats.get(player_id)?;
    if seat.status == SeatStatus::Offline {
        let remaining = seat.deadline_at.saturating_duration_since(Instant::now()).as_millis() as u64;
        if remaining > 0 {
            return Some(clamp_retry_after_millis(remaining));
        }
    }
    None
}

fn consume_fault<R>(application: &Application<R>, message_type: &str, request_id: &str) -> Option<Value> {
    let mut faults = application.faults.lock().ok()?;
    for rule in faults.iter_mut() {
        if rule.remaining == Some(0) {
            continue;
        }
        if rule.message_type == message_type
            || (rule.message_type == "*" && message_type != "ping" && message_type != "auth")
        {
            if let Some(remaining) = rule.remaining.as_mut() {
                *remaining = remaining.saturating_sub(1);
            }
            let mut body = Map::new();
            body.insert("code".into(), json!(rule.code));
            if let Some(code) = &rule.error_code {
                body.insert("error_code".into(), json!(code));
            }
            if let Some(reason) = &rule.auth_reason {
                body.insert("auth_reason".into(), json!(reason));
            }
            if let Some(kind) = &rule.busy_kind {
                body.insert("busy_kind".into(), json!(kind));
            }
            if let Some(reason) = &rule.conflict_reason {
                body.insert("conflict_reason".into(), json!(reason));
            }
            if let Some(retry) = rule.retry_after_millis {
                body.insert("retry_after_millis".into(), json!(retry));
            }
            body.insert("trace_id".into(), json!(application.next_trace_id()));
            body.insert("message".into(), json!(rule.message));
            return Some(response("error", Value::Object(body), request_id));
        }
    }
    None
}

fn auth_error_response<R>(application: &Application<R>, request_id: &str, auth_reason: &str, message: &str) -> Value {
    response(
        "error",
        json!({
            "code": ERROR_AUTH_REQUIRED,
            "error_code": "AUTH_REQUIRED",
            "auth_reason": auth_reason,
            "trace_id": application.next_trace_id(),
            "message": message,
        }),
        request_id,
    )
}

fn busy_room_error<R>(
    application: &Application<R>,
    request_id: &str,
    error_code: &str,
    message: &str,
    busy_kind: &str,
    retry_after_millis: Option<u64>,
) -> Value {
    let mut body = json!({
        "code": ERROR_UPSTREAM,
        "error_code": error_code,
        "busy_kind": busy_kind,
        "trace_id": application.next_trace_id(),
        "message": message,
    });
    if let (Some(retry), Value::Object(fields)) = (retry_after_millis, &mut body) {
        fields.insert("retry_after_millis".into(), json!(retry));
    }
    response("error", body, request_id)
}

fn room_error(request_id: &str, error_code: &str, message: &str) -> Value {
    response("error", json!({"code": ERROR_UPSTREAM, "error_code": error_code, "message": message}), request_id)
}

fn invalid_error(request_id: &str, message: &str, error_code: Option<&str>) -> Value {
    let mut payload = json!({"code": ERROR_PROTOCOL_INVALID, "message": message});
    if let (Some(code), Value::Object(fields)) = (error_code, &mut payload) {
        fields.insert("error_code".into(), json!(code));
    }
    response("error", payload, request_id)
}

fn limit_error(request_id: &str, error: CreateError) -> Value {
    match error {
        CreateError::ActiveLimit => error_response(request_id, ERROR_LOCAL_ROOM, "Local active Room limit reached; leave a Room or increase --max-active-rooms"),
        CreateError::TotalLimit => error_response(request_id, ERROR_LOCAL_ROOM, "Local Room limit reached; restart the Mock"),
        CreateError::Failed => room_error(request_id, "ROOM_INTERNAL", "Room failed during creation"),
    }
}

/// Room ID direct join, automatic placement, or None when the Ticket should wait.
fn place_room_mode<R: Room + Send + 'static>(
    application: &Arc<Application<R>>,
    directory: &mut Directory<R>,
    caller: &Caller<'_>,
    policy: &Arc<MatchPolicy>,
    payload: &Map<String, Value>,
) -> Result<Option<String>, Value> {
    let target = string(payload, "target_room_id");
    if !target.is_empty() {
        let Some(room) = directory.room(&target) else {
            return Err(room_error(caller.request_id, "ROOM_NOT_FOUND", "Room does not exist"));
        };
        if !(room.private || room.policy.mode == MatchMode::Room) {
            return Err(room_error(caller.request_id, "ROOM_NOT_JOINABLE", "Room does not accept Room ID admission"));
        }
        if !Arc::ptr_eq(&room.policy, policy) {
            return Err(room_error(caller.request_id, "ROOM_ADMISSION_INVALID", "Room belongs to a different matchKey"));
        }
        if available(application, room) == 0 {
            return Err(room_error(caller.request_id, "ROOM_FULL", "Room is full"));
        }
        return Ok(Some(target));
    }
    if !policy.public_matchmaking {
        return Err(invalid_error(caller.request_id, "Match Activity does not enable public matchmaking", None));
    }
    if let Some(room_id) = best_public_room(application, directory, policy) {
        return Ok(Some(room_id));
    }
    let allow_create = payload.get("allow_create").and_then(Value::as_bool).unwrap_or(true);
    if allow_create && policy.create_public_room {
        return create_room(application, directory, policy, false, None).map(Some).map_err(|error| limit_error(caller.request_id, error));
    }
    Ok(None)
}

fn admit<R: Room + Send + 'static>(
    application: &Arc<Application<R>>,
    directory: &mut Directory<R>,
    caller: &Caller<'_>,
    mode: &str,
    payload: &Map<String, Value>,
    faction_contract: bool,
) -> Value {
    let requested_key = string(payload, "match_key");
    let Some(policy) = application.matching.resolve(&requested_key) else {
        return invalid_error(caller.request_id, &format!("Match Activity does not exist: {requested_key}"), Some("MATCH_ACTIVITY_NOT_FOUND"));
    };
    let Some(mode) = MatchMode::parse(mode) else {
        return error_response(caller.request_id, ERROR_INVALID_MESSAGE, "Room Mock does not support this message");
    };
    if application.matching.strict && policy.mode != mode {
        return invalid_error(caller.request_id, &format!("matchKey {} uses {} mode", policy.match_key, policy.mode.as_str()), Some("ROOM_ADMISSION_MODE_FORBIDDEN"));
    }
    if !policy.factions.is_empty() != faction_contract { return invalid_error(caller.request_id, "Faction contract does not match the Activity", None); }
    if payload.contains_key("party_id") || payload.contains_key("member_factions") || payload.contains_key("member_rank_scores") {
        return error_response(caller.request_id, ERROR_NOT_SIMULATED, "LOCAL_PLATFORM_API_NOT_SIMULATED: Party admission requires online validation");
    }
    let faction_id = payload.get("faction_id").and_then(Value::as_str).map(str::to_string);
    if if policy.factions.is_empty() { payload.contains_key("faction_id") } else { !policy.factions.iter().any(|faction| Some(&faction.id) == faction_id.as_ref()) } {
        return invalid_error(caller.request_id, "Faction selection is invalid", None);
    }
    let idempotency_key = string(payload, "idempotency_key");
    if let Some(existing) = directory.tickets.get(caller.player_id) {
        // Only the same idempotency key with a different request conflicts; a different key while a Ticket is active is MATCH_ROLE_BUSY below.
        if existing.faction_id != faction_id && !idempotency_key.is_empty() && existing.idempotency_key == idempotency_key {
            return invalid_error(caller.request_id, "Faction selection differs from the existing admission", Some("MATCH_IDEMPOTENCY_CONFLICT"));
        }
        let same_admission = Arc::ptr_eq(&existing.policy, &policy) && existing.mode == mode.as_str() && existing.faction_id == faction_id;
        // Replays of the same Admission return the existing Ticket instead of creating a second one.
        if same_admission && !idempotency_key.is_empty() && existing.idempotency_key == idempotency_key {
            return response("match_ticket", ticket_payload(application, directory, existing), caller.request_id);
        }
        if BLOCKING_TICKET_STATUSES.contains(&existing.status) {
            if same_admission {
                return response("match_ticket", ticket_payload(application, directory, existing), caller.request_id);
            }
            let retry = clamp_retry_after_millis(existing.deadline_at_millis.saturating_sub(now_millis()));
            return busy_room_error(application, caller.request_id, "MATCH_ROLE_BUSY", "The player already has an active Ticket", "ticket", Some(retry));
        }
    }
    // A player still in a Room may queue; Room-mode placement waits until that Room is left.
    let seated_room_id = directory.seat_room_of(caller.player_id);
    let seated = seated_room_id.is_some();
    let room_mode = mode == MatchMode::Room || !application.matching.strict;
    let room_id = if seated && room_mode {
        if !string(payload, "target_room_id").is_empty() {
            let retry = seated_room_id
                .as_deref()
                .and_then(|room_id| seat_busy_retry_after_millis(directory, room_id, caller.player_id));
            return busy_room_error(application, caller.request_id, "ROOM_ROLE_BINDING_BUSY", "Leave the current Room before joining another Room by ID", "room", retry);
        }
        if !policy.public_matchmaking {
            return invalid_error(caller.request_id, "Match Activity does not enable public matchmaking", None);
        }
        None
    } else if room_mode {
        match place_room_mode(application, directory, caller, &policy, payload) {
            Ok(room_id) => room_id,
            Err(error) => return error,
        }
    } else {
        if payload.contains_key("party_id") || payload.contains_key("member_rank_scores") {
            return error_response(caller.request_id, ERROR_NOT_SIMULATED, "LOCAL_PLATFORM_API_NOT_SIMULATED: the local Mock does not simulate Party, Lobby or invites");
        }
        if let Some(score) = payload.get("rank_score")
            && score.as_u64().is_none_or(|score| score > MAX_SAFE_RANK_SCORE)
        {
            return invalid_error(caller.request_id, "rank_score must be an integer from 0 to 9007199254740991", None);
        }
        None
    };
    if let Some(room_id) = room_id.as_deref() {
        let Some(room) = directory.room_mut(room_id) else {
            return room_error(caller.request_id, "ROOM_INTERNAL", "Room failed during creation");
        };
        reserve_seat(application, room, caller.player_id);
    }
    let sequence = directory.ticket_sequences.get(caller.player_id).copied().unwrap_or(0).saturating_add(1);
    directory.ticket_sequences.insert(caller.player_id.to_string(), sequence);
    let ticket_id = if sequence == 1 { format!("local-ticket-{}", caller.player_id) } else { format!("local-ticket-{}-{sequence}", caller.player_id) };
    directory.retire_ticket(caller.player_id);
    let record = TicketRecord {
        ticket_id,
        idempotency_key,
        player_id: caller.player_id.to_string(),
        policy: policy.clone(),
        mode: mode.as_str(),
        match_key: if policy.legacy && !requested_key.is_empty() { requested_key } else { policy.match_key.clone() },
        status: if room_id.is_some() { "room_ready" } else { "waiting" },
        terminal_reason: None,
        room_id,
        version: 1,
        allow_create: payload.get("allow_create").and_then(Value::as_bool).unwrap_or(true),
        created_at_millis: now_millis(),
        deadline_at_millis: now_millis() + u64::from(policy.max_match_seconds) * 1_000,
        score: (mode == MatchMode::RankPool).then(|| payload.get("rank_score").and_then(Value::as_u64).unwrap_or(0)),
        faction_id,
        round: 1,
    };
    let ticket = ticket_payload(application, directory, &record);
    directory.tickets.insert(caller.player_id.to_string(), record);
    send_value(application, caller.session_id, response("match_ticket_updated", ticket.clone(), ""));
    if application.matching.strict && mode != MatchMode::Room {
        form_pool_rooms(application, directory, &policy);
    }
    let ticket = directory.tickets.get(caller.player_id).map(|record| ticket_payload(application, directory, record)).unwrap_or(ticket);
    response("match_ticket", ticket, caller.request_id)
}

fn cancel_ticket<R>(application: &Application<R>, directory: &mut Directory<R>, caller: &Caller<'_>, payload: &Map<String, Value>) -> Value {
    let ticket_id = string(payload, "ticket_id");
    if !directory.is_current_ticket(caller.player_id, &ticket_id) {
        return match directory.ticket_history.get(&ticket_id).filter(|record| record.player_id == caller.player_id) {
            Some(record) if record.status == "cancelled" => response("match_ticket", ticket_payload(application, directory, record), caller.request_id),
            Some(_) => room_error(caller.request_id, "MATCH_ASSIGNMENT_STALE", "Ticket has entered formation or a terminal state"),
            None => error_response(caller.request_id, ERROR_LOCAL_ROOM, "Local Ticket does not exist"),
        };
    }
    let Some(record) = directory.tickets.get(caller.player_id) else {
        return error_response(caller.request_id, ERROR_LOCAL_ROOM, "Local Ticket does not exist");
    };
    let version = payload.get("ticket_version").and_then(Value::as_u64).unwrap_or(record.version);
    if record.status == "cancelled" && version == record.version {
        return response("match_ticket", ticket_payload(application, directory, record), caller.request_id);
    }
    if version != record.version {
        return room_error(caller.request_id, "MATCH_TICKET_STALE", "Ticket version is stale");
    }
    if record.status != "waiting" {
        return room_error(caller.request_id, "MATCH_ASSIGNMENT_STALE", "Ticket has entered formation or a terminal state");
    }
    update_ticket(application, directory, caller.player_id, "cancelled", Some("client_cancelled"), None);
    response("match_ticket", ticket_payload(application, directory, &directory.tickets[caller.player_id]), caller.request_id)
}

fn list_rooms<R>(application: &Application<R>, directory: &Directory<R>, caller: &Caller<'_>, payload: &Map<String, Value>) -> Value {
    let Some(policy) = application.matching.resolve(&string(payload, "match_key")) else {
        return invalid_error(caller.request_id, "Match Activity does not exist", Some("MATCH_ACTIVITY_NOT_FOUND"));
    };
    if policy.mode != MatchMode::Room || !policy.public_matchmaking {
        return invalid_error(caller.request_id, "Match Activity does not enable public Rooms", None);
    }
    let limit = payload.get("limit").and_then(Value::as_u64).unwrap_or(20).clamp(1, 100) as usize;
    let rooms = directory
        .rooms
        .iter()
        .filter(|room| Arc::ptr_eq(&room.policy, &policy) && !room.private && room.released && available(application, room) > 0)
        .take(limit)
        .map(|room| json!({"room_id": room.room_id, "room_generation": room.generation, "phase": "open", "admission_state": admission_state(room), "capacity": room.policy.capacity, "occupied_seats": occupied(application, room), "available_seats": available(application, room), "created_at_millis": room.created_at_millis}))
        .collect::<Vec<_>>();
    response("room_list", json!({"rooms": rooms}), caller.request_id)
}

fn create_private_room<R: Room + Send + 'static>(
    application: &Arc<Application<R>>,
    directory: &mut Directory<R>,
    caller: &Caller<'_>,
    payload: &Map<String, Value>,
) -> Value {
    let key = string(payload, "idempotency_key");
    let policy = application.matching.resolve(&string(payload, "match_key"));
    let Some(policy) = policy.filter(|_| !key.trim().is_empty() && key.len() <= 128) else {
        return invalid_error(caller.request_id, "Private Room parameters are invalid", None);
    };
    if !policy.private_rooms_enabled {
        return invalid_error(caller.request_id, "Match Activity does not enable private Rooms", None);
    }
    let replay_key = format!("{}:{}:{key}", caller.player_id.len(), caller.player_id);
    let replay = directory.private_creates.iter().find(|(entry, _)| *entry == replay_key).map(|(_, room_id)| room_id.clone());
    if let Some(room) = replay.and_then(|room_id| directory.room(&room_id))
        && let Some(seat) = room.seats.get(caller.player_id)
    {
        return response("room_private_created", json!({"room": directory_view(application, room), "creator_seat": seat_payload(room, seat)}), caller.request_id);
    }
    if let Some(seated_room_id) = directory.seat_room_of(caller.player_id) {
        let retry = seat_busy_retry_after_millis(directory, &seated_room_id, caller.player_id);
        return busy_room_error(application, caller.request_id, "ROOM_ROLE_BINDING_BUSY", "The player already holds a Seat or an active Ticket", "room", retry);
    }
    if let Some(existing) = directory.tickets.get(caller.player_id).filter(|record| BLOCKING_TICKET_STATUSES.contains(&record.status)) {
        let retry = clamp_retry_after_millis(existing.deadline_at_millis.saturating_sub(now_millis()));
        return busy_room_error(application, caller.request_id, "ROOM_ROLE_BINDING_BUSY", "The player already holds a Seat or an active Ticket", "ticket", Some(retry));
    }
    let room_id = match create_room(application, directory, &policy, true, None) {
        Ok(room_id) => room_id,
        Err(error) => return limit_error(caller.request_id, error),
    };
    let Some(room) = directory.room_mut(&room_id) else {
        return room_error(caller.request_id, "ROOM_INTERNAL", "Room failed during creation");
    };
    reserve_seat(application, room, caller.player_id);
    if directory.private_creates.len() >= PRIVATE_CREATE_REPLAY_LIMIT {
        directory.private_creates.pop_front();
    }
    directory.private_creates.push_back((replay_key, room_id.clone()));
    let room = directory.room(&room_id).expect("room exists");
    response("room_private_created", json!({"room": directory_view(application, room), "creator_seat": seat_payload(room, &room.seats[caller.player_id])}), caller.request_id)
}

/// Bind a synthetic identity that is valid only within the current Mock process.
fn authenticate<R>(
    application: &Arc<Application<R>>,
    session_id: &str,
    payload: &Map<String, Value>,
    request_id: &str,
) -> Value {
    let token = string(payload, "token");
    let player_id = token.strip_prefix("local:").unwrap_or_default();
    let game_id = application.scenario.room.game_id.clone();
    if player_id.is_empty() {
        return auth_error_response(
            application,
            request_id,
            "token_invalid",
            "Local identity or game_id is invalid",
        );
    }
    if string(payload, "game_id") != game_id {
        return auth_error_response(
            application,
            request_id,
            "game_mismatch",
            "Local identity or game_id is invalid",
        );
    }
    let identity_in_use = application
        .sessions
        .lock()
        .map(|sessions| {
            sessions
                .iter()
                .any(|(id, session)| id != session_id && session.player_id == player_id)
        })
        .unwrap_or(false);
    if identity_in_use {
        return auth_error_response(
            application,
            request_id,
            "session_superseded",
            "The same local identity is already online",
        );
    }
    if let Ok(mut sessions) = application.sessions.lock()
        && let Some(session) = sessions.get_mut(session_id)
    {
        session.player_id = player_id.to_string();
    }
    response(
        "auth",
        json!({
            "user_id": player_id,
            "session_id": session_id,
            "connection_id": session_id,
            "trace_id": application.next_trace_id(),
            "game_id": game_id,
            "online_compatibility_revision": 1,
            "expires_at_unix_seconds": 0,
            "environment": "local"
        }),
        request_id,
    )
}

/// Issue synthetic local credentials only for a Seat the caller holds.
fn credential_response<R>(
    application: &Application<R>,
    directory: &mut Directory<R>,
    caller: &Caller<'_>,
    payload: &Map<String, Value>,
) -> Value {
    let grace = application.limits.ticket_grace;
    let Some(room_id) = target_room(application, directory, caller, payload, "room_id") else {
        return room_error(caller.request_id, "ROOM_SEAT_NOT_COMMITTED", "The player has no Seat in this Room");
    };
    let Some(room) = directory.room_mut(&room_id) else {
        return room_error(caller.request_id, "ROOM_SEAT_NOT_COMMITTED", "The player has no Seat in this Room");
    };
    let generation = room.generation;
    let Some(seat) = room.seats.get_mut(caller.player_id) else {
        return room_error(caller.request_id, "ROOM_SEAT_NOT_COMMITTED", "The player has no Seat in this Room");
    };
    if seat.status == SeatStatus::Reserved {
        seat.reserved_until = Instant::now() + grace;
    }
    response(
        "room_credential",
        json!({"credential": {"room_id": room_id, "room_generation": generation, "seat_id": seat.seat_id, "role_id": caller.player_id, "session_id": caller.session_id, "expires_at_millis": now_millis() + grace.as_millis() as u64, "presence_epoch": seat.presence_epoch, "transport": "local"}, "transport": "local"}),
        caller.request_id,
    )
}

/// Enter a Room through a held Seat; new identities run onJoin and disconnected identities run onReconnect.
fn join_room<R: Room + Send + 'static>(
    application: &Arc<Application<R>>,
    directory: &mut Directory<R>,
    caller: &Caller<'_>,
    payload: &Map<String, Value>,
) -> Value {
    let mut room_id = target_room(application, directory, caller, payload, "room_id");
    if room_id.is_none() && string(payload, "room_id").is_empty() && !application.matching.strict {
        // Older local flows join without a Ticket; keep placing them into the shared public Room.
        let policy = application.matching.resolve("").expect("legacy policy exists");
        room_id = match place_room_mode(application, directory, caller, &policy, &Map::new()) {
            Ok(room_id) => room_id,
            Err(error) => return error,
        };
    }
    let Some(room_id) = room_id.filter(|room_id| directory.room(room_id).is_some()) else {
        return room_error(caller.request_id, "ROOM_NOT_FOUND", "Local Room does not exist; join a Room first");
    };
    // One Seat at a time: leave the old Room (and wait for success) before entering a new one.
    if let Some(occupied_room_id) = directory.occupied_room_of(caller.player_id, &room_id) {
        let retry = seat_busy_retry_after_millis(directory, &occupied_room_id, caller.player_id);
        return busy_room_error(application, caller.request_id, "ROOM_ROLE_BINDING_BUSY", "Leave the current Room before entering another Room", "room", retry);
    }
    if !directory.room(&room_id).is_some_and(|room| room.seats.contains_key(caller.player_id)) {
        if let Some(other_room_id) = directory.seat_room_of(caller.player_id) {
            let retry = seat_busy_retry_after_millis(directory, &other_room_id, caller.player_id);
            return busy_room_error(application, caller.request_id, "ROOM_ROLE_BINDING_BUSY", "The player already holds a Seat in another Room", "room", retry);
        }
        let room = directory.room_mut(&room_id).expect("room exists");
        // An old Ticket or handle cannot bring a player back after an active leave; online rejects it too.
        if !string(payload, "room_id").is_empty() && room.left_players.contains(caller.player_id) {
            return room_error(caller.request_id, "ROOM_PRESENCE_STALE", "The player left this Room; a new Ticket is required to enter it again");
        }
        if !(room.private || room.policy.mode == MatchMode::Room) {
            return room_error(caller.request_id, "ROOM_NOT_JOINABLE", "Room does not accept Room ID admission");
        }
        if available(application, room) == 0 {
            return room_error(caller.request_id, "ROOM_FULL", "Room is full");
        }
        reserve_seat(application, room, caller.player_id);
    }
    if directory.room(&room_id).is_some_and(|room| room.confirm.is_some()) {
        // allMembers Confirm: the arrival is ConnectedPending; the Room sees nobody until every human has arrived.
        let previous_session = directory.room(&room_id).and_then(|room| room.seats.get(caller.player_id)).filter(|seat| seat.status == SeatStatus::Pending).map(|seat| seat.session_id.clone());
        if previous_session.is_some_and(|session| session != caller.session_id) {
            withdraw_arrival(directory, &room_id, caller.player_id);
        }
        let room = directory.room_mut(&room_id).expect("room exists");
        let seat = room.seats.get_mut(caller.player_id).expect("seat exists");
        seat.status = SeatStatus::Pending;
        seat.session_id = caller.session_id.to_string();
        let confirm = room.confirm.as_mut().expect("confirming room");
        confirm.arrivals.retain(|arrival| arrival.player_id != caller.player_id);
        confirm.arrivals.push(Arrival { player_id: caller.player_id.to_string(), session_id: caller.session_id.to_string(), request_id: caller.request_id.to_string() });
        let deadline_millis = confirm.deadline_millis;
        let all_arrived = room.seats.values().all(|seat| seat.status == SeatStatus::Pending);
        set_session_room(application, caller.session_id, Some(room_id.clone()));
        let pending = serde_json::to_vec(&json!({"room_id": room_id, "confirm_deadline_at_millis": deadline_millis})).unwrap_or_default();
        raw_push_envelope(application, &room_id, caller.session_id, RoomChannel::ControlReliable, "match_connection_pending", pending);
        if all_arrived {
            commit_room(application, directory, &room_id);
        }
        // The join is answered when the Room commits or the Confirm deadline rolls it back.
        return Value::Null;
    }
    let room = directory.room_mut(&room_id).expect("room exists");
    let seat = room.seats.get_mut(caller.player_id).expect("seat exists");
    let already_joined = seat.status == SeatStatus::Online && seat.session_id == caller.session_id;
    if !already_joined {
        let reconnecting = seat.ever_joined;
        if reconnecting {
            seat.presence_epoch = seat.presence_epoch.saturating_add(1);
        }
        seat.status = SeatStatus::Online;
        seat.session_id = caller.session_id.to_string();
        seat.ever_joined = true;
        let client = seat_client(seat);
        room.empty_since = None;
        room.revision = room.revision.saturating_add(1);
        set_session_room(application, caller.session_id, Some(room_id.clone()));
        run_room(application, directory, &room_id, move |cell| {
            cell.host.economy.set_caller(&client.user_id);
            let RoomCell { room, context, .. } = cell;
            if let Some(room) = room.as_mut() {
                if reconnecting {
                    room.on_reconnect(context, client);
                } else {
                    room.on_join(context, client);
                }
                drive_order_callbacks();
            }
        });
        if directory.room(&room_id).is_none() {
            return room_error(caller.request_id, "ROOM_NOT_FOUND", "Local Room closed while joining");
        }
    }
    answer_joined(application, directory, &room_id, caller.session_id, caller.player_id, caller.request_id)
}

/// Confirm the Ticket, send the current state and build the local join answer.
/// Answer the local join; the Ticket becomes `confirmed` with its push sent after this answer, as online.
fn answer_joined<R>(application: &Application<R>, directory: &mut Directory<R>, room_id: &str, session_id: &str, player_id: &str, request_id: &str) -> Value {
    set_session_room(application, session_id, Some(room_id.to_string()));
    if directory.tickets.get(player_id).is_some_and(|record| record.room_id.as_deref() == Some(room_id) && record.status == "room_ready") {
        let record = directory.tickets.get_mut(player_id).expect("ticket exists");
        record.status = "confirmed";
        record.terminal_reason = None;
        record.version = record.version.saturating_add(1);
        let record = directory.tickets.get(player_id).expect("ticket exists");
        let push = response("match_ticket_updated", ticket_payload(application, directory, record), "");
        directory.deferred_pushes.push((player_id.to_string(), push));
    }
    let Some(room) = directory.room_mut(room_id) else {
        return room_error(request_id, "ROOM_NOT_FOUND", "Local Room closed while joining");
    };
    let snapshot = room.host.snapshot();
    if !snapshot.is_null() {
        send_envelopes(application, room, &[session_id.to_string()], RoomChannel::ControlReliable, "state", serde_json::to_vec(&snapshot).unwrap_or_default());
    }
    let presence_epoch = room.seats.get(player_id).map(|seat| seat.presence_epoch).unwrap_or_default();
    response(
        "local_room_joined",
        json!({"match_id": "local-match", "room_id": room_id, "generation": room.generation, "session_id": session_id, "presence_epoch": presence_epoch, "presences": presences(room), "transport": "local"}),
        request_id,
    )
}

fn set_session_room<R>(application: &Application<R>, session_id: &str, room_id: Option<String>) {
    if let Ok(mut sessions) = application.sessions.lock()
        && let Some(session) = sessions.get_mut(session_id)
    {
        session.room_id = room_id;
    }
}

/// Hand gameplay messages to the user Room's onMessage.
fn room_data<R: Room + Send + 'static>(
    application: &Arc<Application<R>>,
    directory: &mut Directory<R>,
    caller: &Caller<'_>,
    payload: &Map<String, Value>,
) -> Value {
    let room_id = target_room(application, directory, caller, payload, "match_id");
    let client = room_id.as_deref().and_then(|room_id| directory.room(room_id)).and_then(|room| room.seats.get(caller.player_id)).filter(|seat| seat.status == SeatStatus::Online && seat.session_id == caller.session_id).map(seat_client);
    let (Some(room_id), Some(client)) = (room_id, client) else {
        return error_response(
            caller.request_id,
            ERROR_LOCAL_ROOM,
            "Current player has not joined the local Room",
        );
    };
    let frame = string(payload, "frame_base64");
    let Ok((message_type, sequence, frame_payload)) = decode_room_frame(&frame) else {
        return error_response(
            caller.request_id,
            ERROR_INVALID_MESSAGE,
            "Room binary frame is invalid",
        );
    };
    let channel = parse_channel(&string(payload, "channel"));
    if message_type == "__cysj_transport_ping" {
        if let Some(room) = directory.room_mut(&room_id) {
            send_envelopes(application, room, &[caller.session_id.to_string()], RoomChannel::ControlReliable, "__cysj_transport_pong", frame_payload);
        }
    } else {
        if let Some(room) = directory.room_mut(&room_id) {
            traffic_check(application, room, caller.player_id, "upstream", 14 + message_type.len() + frame_payload.len());
        }
        let message = RoomMessage { client, channel, message_type, payload: frame_payload, sequence };
        run_room(application, directory, &room_id, move |cell| {
            cell.host.economy.set_caller(&message.client.user_id);
            let RoomCell { room, context, .. } = cell;
            if let Some(room) = room.as_mut() {
                room.on_message(context, message);
                drive_order_callbacks();
            }
        });
    }
    response("local_room_data_sent", json!({"room_id": room_id}), caller.request_id)
}

/// Actively leave a Room and run the user's onLeave.
fn leave_room<R: Room + Send + 'static>(
    application: &Arc<Application<R>>,
    directory: &mut Directory<R>,
    caller: &Caller<'_>,
    payload: &Map<String, Value>,
) -> Value {
    let room_id = target_room(application, directory, caller, payload, "match_id");
    if let Some(confirming) = room_id.as_deref().filter(|room_id| directory.room(room_id).is_some_and(|room| room.confirm.is_some())) {
        // Leaving before every human arrived only withdraws this arrival; the Confirm deadline decides the Ticket.
        let confirming = confirming.to_string();
        withdraw_arrival(directory, &confirming, caller.player_id);
        set_session_room(application, caller.session_id, None);
        return response("local_room_left", json!({"room_id": confirming}), caller.request_id);
    }
    let owned = room_id.as_deref().and_then(|room_id| directory.room(room_id)).and_then(|room| room.seats.get(caller.player_id)).is_some_and(|seat| seat.status != SeatStatus::Online || seat.session_id == caller.session_id);
    if owned && let Some(room) = room_id.as_deref().and_then(|room_id| directory.room_mut(room_id)) {
        room.left_players.insert(caller.player_id.to_string());
    }
    if let Some(room_id) = room_id.as_deref()
        && owned
        && let Some(seat) = remove_seat(application, directory, room_id, caller.player_id)
        && seat.ever_joined
    {
        let client = seat_client(&seat);
        run_room(application, directory, room_id, move |cell| {
            cell.host.economy.set_caller(&client.user_id);
            let RoomCell { room, context, .. } = cell;
            if let Some(room) = room.as_mut() {
                room.on_leave(context, client, "client_leave");
            }
        });
    }
    set_session_room(application, caller.session_id, None);
    sweep_rooms(application, directory, Instant::now());
    let room_id = room_id.unwrap_or_else(|| string(payload, "match_id"));
    response("local_room_left", json!({"room_id": room_id}), caller.request_id)
}

/// On disconnect, keep the Seat for the reconnect window and run the user's onDisconnect.
fn disconnect_session<R: Room + Send + 'static>(application: &Arc<Application<R>>, session_id: &str) {
    let mut directory = application.directory();
    let directory = &mut *directory;
    let session = application
        .sessions
        .lock()
        .ok()
        .and_then(|mut sessions| sessions.remove(session_id));
    if let Some(session) = session
        && let Some(room_id) = session.room_id
    {
        if directory.room(&room_id).and_then(|room| room.seats.get(&session.player_id)).is_some_and(|seat| seat.session_id == session_id) {
            withdraw_arrival(directory, &room_id, &session.player_id);
        }
        let grace = application.limits.reconnect_grace;
        let client = directory.room_mut(&room_id).and_then(|room| room.seats.get_mut(&session.player_id)).filter(|seat| seat.status == SeatStatus::Online && seat.session_id == session_id).map(|seat| {
            seat.status = SeatStatus::Offline;
            seat.deadline_at = Instant::now() + grace;
            seat_client(seat)
        });
        if let Some(client) = client {
            let deadline = now_millis() as i64 + grace.as_millis() as i64;
            run_room(application, directory, &room_id, move |cell| {
                cell.host.economy.set_caller(&client.user_id);
                let RoomCell { room, context, .. } = cell;
                if let Some(room) = room.as_mut() {
                    room.on_disconnect(context, client, "control_disconnected", deadline);
                }
            });
        }
    }
    sweep_rooms(application, directory, Instant::now());
}

/// Probe the real Room checkpoint callback, without migrating or restoring a Room.
fn check_room_checkpoint<R: Room + Send + 'static>(application: &Arc<Application<R>>, directory: &mut Directory<R>, room_id: &str) {
    let Some(room) = directory.room_mut(room_id) else { return };
    if room.last_checkpoint.elapsed() < Duration::from_secs(5) {
        return;
    }
    room.last_checkpoint = Instant::now();
    run_room(application, directory, room_id, |cell| {
        let host = cell.host.clone();
        if let Ok(mut state) = host.state.lock() { state.checkpointing = true; }
        let RoomCell { room, context, .. } = cell;
        if let Some(room) = room.as_mut() {
            let result = room.on_checkpoint(context, CheckpointReason::Periodic);
            if let Ok(mut state) = host.state.lock() {
                state.checkpointing = false;
                let error = match result {
                    Ok(snapshot) => check_snapshot(snapshot.schema_version, snapshot.data.len()).err(),
                    Err(_) => Some(Violation { code:"ROOM_STATE_INVALID", resource:"checkpoint_callback", used:1, limit:0 }),
                };
                if let Some(error) = error { state.budget.warn(error); }
            }
        } else if let Ok(mut state) = host.state.lock() {
            state.checkpointing = false;
        }
    });
}

/// Dispatch Host commands produced by user callbacks of one Room.
fn dispatch_commands<R: Room + Send + 'static>(application: &Arc<Application<R>>, directory: &mut Directory<R>, room_id: &str) {
    let Some(room) = directory.room(room_id) else { return };
    let warnings = room.host.state.lock().ok().map(|mut state| std::mem::take(&mut state.budget.warnings)).unwrap_or_default();
    for error in warnings {
        resource_warning(application, &json!({"error_code":error.code, "resource":error.resource, "used":error.used, "limit":error.limit}));
    }
    let commands = room.host.drain();
    for command in commands {
        let Some(room) = directory.room_mut(room_id) else { return };
        match command {
            HostCommand::Broadcast(channel, message_type, payload) => {
                let targets = online_session_ids(room);
                send_envelopes(application, room, &targets, channel, &message_type, payload)
            }
            HostCommand::Send(channel, client_id, message_type, payload) => {
                if online_seats(room).iter().any(|seat| seat.session_id == client_id) {
                    send_envelopes(application, room, &[client_id], channel, &message_type, payload)
                }
            }
            HostCommand::SendToUser(channel, user_id, message_type, payload) => {
                let targets = online_seats(room).into_iter().filter(|seat| seat.player_id == user_id).map(|seat| seat.session_id.clone()).collect::<Vec<_>>();
                send_envelopes(application, room, &targets, channel, &message_type, payload);
            }
            HostCommand::State(payload) => {
                let targets = online_session_ids(room);
                send_envelopes(application, room, &targets, RoomChannel::ControlReliable, "state", payload)
            }
            HostCommand::StatePatch(payload) => {
                let targets = online_session_ids(room);
                send_envelopes(application, room, &targets, RoomChannel::ControlReliable, "state_patch", payload)
            }
            HostCommand::Host(payload) => {
                let targets = online_session_ids(room);
                let kind = serde_json::from_slice::<Value>(&payload).ok().and_then(|value| value.get("kind").and_then(Value::as_str).map(str::to_string)).unwrap_or_default();
                send_envelopes(application, room, &targets, RoomChannel::ControlReliable, "host_command", payload);
                set_admission(application, directory, room_id, kind == "release_room");
            }
            HostCommand::Close(_reason) => {
                let targets = online_session_ids(room);
                let closed = serde_json::to_vec(&json!({
                    "reason": "game_completed",
                    "error_code": "ROOM_CLOSED",
                    "message": "Room closed normally",
                }))
                .unwrap_or_default();
                send_envelopes(application, room, &targets, RoomChannel::ControlReliable, "room_closed", closed);
                dispose_room(application, directory, room_id, DisposeReason::Completed, None);
                return;
            }
        }
    }
}

/// Apply lock/release to discovery only where the platform allows it: public Room-mode Rooms.
fn set_admission<R: Room + Send + 'static>(application: &Arc<Application<R>>, directory: &mut Directory<R>, room_id: &str, released: bool) {
    let Some(room) = directory.room_mut(room_id) else { return };
    if room.private || room.policy.mode != MatchMode::Room {
        println!(
            "{}",
            json!({"level": "warn", "operation": "room_mock_admission_ignored", "room_id": room_id, "requested": if released { "released" } else { "locked" }, "message": "lockRoom/releaseRoom only affects public Room-mode Rooms"})
        );
        return;
    }
    room.released = released;
    if released {
        admit_waiting_tickets(application, directory);
    }
}

fn resource_warning<R>(application: &Application<R>, error: &Value) {
    if let Ok(mut diagnostics) = application.diagnostics.lock() { diagnostics.record(error, now_millis()); }
}
fn frame_warning<R>(application: &Application<R>, bytes: usize) {
    let cap = limit("room_runtime", "message_frame_bytes");
    if bytes > cap { resource_warning(application, &json!({"error_code":"ROOM_RESOURCE_BUDGET_EXCEEDED", "resource":"message_frame_bytes", "used":bytes, "limit":cap})); }
}

/// Meter complete CYR1 frames per Room; warnings never drop local gameplay traffic.
fn traffic_check<R>(application: &Application<R>, room: &mut LocalRoom<R>, player_id: &str, direction: &'static str, bytes: usize) {
    frame_warning(application, bytes);
    let active = online_seats(room).len();
    let max = usize::from(room.policy.capacity);
    if let Some(event) = room.traffic.check(player_id, direction, bytes, active, max, application.started.elapsed().as_millis() as u64) {
        resource_warning(application, &event);
    }
}

/// Observe every recipient without dropping local gameplay traffic.
fn send_envelopes<R>(application: &Application<R>, room: &mut LocalRoom<R>, targets: &[String], channel: RoomChannel, message_type: &str, payload: Vec<u8>) {
    let exempt = matches!(message_type, "room_closed" | "room_traffic_limited" | "host_command" | "__cysj_transport_pong");
    let bytes = 14 + message_type.len() + payload.len();
    frame_warning(application, bytes);
    if message_type.is_empty() || message_type.len() > 65535 { return; }
    let recipients = targets
        .iter()
        .map(|session_id| (room.seats.values().find(|seat| &seat.session_id == session_id).map(|seat| seat.player_id.clone()).unwrap_or_default(), bytes))
        .collect::<Vec<_>>();
    let active = online_seats(room).len();
    let max = usize::from(room.policy.capacity);
    let decisions = if exempt {
        vec![None; targets.len()]
    } else {
        room.traffic.egress(&recipients, active, max, application.started.elapsed().as_millis() as u64)
    };
    for (session_id, decision) in targets.iter().zip(decisions) {
        if let Some(event) = decision {
            resource_warning(application, &event);
        }
        raw_push_envelope(application, &room.room_id, session_id, channel, message_type, payload.clone());
    }
}

fn raw_push_envelope<R>(
    application: &Application<R>,
    room_id: &str,
    session_id: &str,
    channel: RoomChannel,
    message_type: &str,
    payload: Vec<u8>,
) {
    let channel = channel_name(channel);
    send_value(
        application,
        session_id,
        response(
            "local_room_message",
            json!({"room_id": room_id, "match_id": room_id, "channel": channel, "frame_base64": encode_room_frame(message_type, 0, &payload)}),
            "",
        ),
    );
}

/// Read the user Scenario; use minimal defaults when the file is missing.
fn load_scenario(path: Option<&Path>) -> Result<ScenarioFile, String> {
    match path {
        Some(path) => serde_json::from_slice(
            &std::fs::read(path)
                .map_err(|error| format!("Unable to read Scenario {}: {error}", path.display()))?,
        )
        .map_err(|error| format!("Invalid Scenario JSON: {error}")),
        None => Ok(ScenarioFile::default()),
    }
}

/// Encode a CYR1 Room binary frame carried over the local WebSocket tunnel.
fn encode_room_frame(message_type: &str, sequence: u64, payload: &[u8]) -> String {
    let type_bytes = message_type.as_bytes();
    let mut frame = Vec::with_capacity(14 + type_bytes.len() + payload.len());
    frame.extend_from_slice(b"CYR1");
    frame.extend_from_slice(&(type_bytes.len() as u16).to_be_bytes());
    frame.extend_from_slice(&sequence.to_be_bytes());
    frame.extend_from_slice(type_bytes);
    frame.extend_from_slice(payload);
    STANDARD.encode(frame)
}

/// Decode an untrusted local CYR1 Room binary frame.
fn decode_room_frame(frame_base64: &str) -> Result<(String, u64, Vec<u8>), ()> {
    let frame = STANDARD.decode(frame_base64).map_err(|_| ())?;
    if frame.len() < 14 || &frame[..4] != b"CYR1" {
        return Err(());
    }
    let type_len = u16::from_be_bytes([frame[4], frame[5]]) as usize;
    let payload_offset = 14usize
        .checked_add(type_len)
        .filter(|offset| *offset <= frame.len())
        .ok_or(())?;
    let sequence = u64::from_be_bytes(frame[6..14].try_into().map_err(|_| ())?);
    let message_type = std::str::from_utf8(&frame[14..payload_offset])
        .map_err(|_| ())?
        .to_string();
    if message_type.is_empty() {
        return Err(());
    }
    Ok((message_type, sequence, frame[payload_offset..].to_vec()))
}

/// Best-effort send of JSON text to a Session that is still online.
fn send_value<R>(application: &Application<R>, session_id: &str, value: Value) {
    if let Ok(sessions) = application.sessions.lock()
        && let Some(session) = sessions.get(session_id)
    {
        let _ = session.sender.send(Message::Text(value.to_string().into()));
    }
}

/// Deliver the pushes held back until the current response was sent.
fn send_deferred_pushes<R>(application: &Application<R>, directory: &mut Directory<R>) {
    for (player_id, push) in std::mem::take(&mut directory.deferred_pushes) {
        send_to_player(application, &player_id, push);
    }
}

/// Push to every connection of a local identity (at most one is online).
fn send_to_player<R>(application: &Application<R>, player_id: &str, value: Value) {
    if let Ok(sessions) = application.sessions.lock() {
        for session in sessions.values().filter(|session| session.player_id == player_id) {
            let _ = session.sender.send(Message::Text(value.to_string().into()));
        }
    }
}

/// Return the public Presence list of a Room's online players.
fn presences<R>(room: &LocalRoom<R>) -> Vec<Value> {
    online_seats(room).into_iter().map(|seat| json!({"user_id": seat.player_id, "session_id": seat.session_id, "username": seat.player_id, "status": "online"})).collect()
}

/// Recursively merge a public JSON state patch.
fn merge_patch(target: &mut Value, patch: &Value) {
    match (target, patch) {
        (Value::Object(target), Value::Object(patch)) => {
            for (key, value) in patch {
                merge_patch(target.entry(key.clone()).or_insert(Value::Null), value);
            }
        }
        (target, patch) => *target = patch.clone(),
    }
}

/// Parse a channel name in either the underscore form used by clients or the hyphen form used by WIT.
fn parse_channel(value: &str) -> RoomChannel {
    match value {
        "control_reliable" | "control-reliable" => RoomChannel::ControlReliable,
        "state_unreliable" | "state-unreliable" => RoomChannel::StateUnreliable,
        _ => RoomChannel::GameReliable,
    }
}

/// Return the stable underscore channel name used by client envelopes.
fn channel_name(value: RoomChannel) -> &'static str {
    match value {
        RoomChannel::ControlReliable => "control_reliable",
        RoomChannel::GameReliable => "game_reliable",
        RoomChannel::StateUnreliable => "state_unreliable",
    }
}

/// Build a standard control response envelope.
fn response(message_type: &str, payload: Value, request_id: &str) -> Value {
    json!({"type": message_type, "payload": payload, "request_id": request_id})
}

/// Build a standard local error response.
fn error_response(request_id: &str, code: i64, message: &str) -> Value {
    response(
        "error",
        json!({"code": code, "message": message}),
        request_id,
    )
}

/// Read a string field from a JSON object.
fn string(payload: &Map<String, Value>, name: &str) -> String {
    payload
        .get(name)
        .and_then(Value::as_str)
        .unwrap_or_default()
        .to_string()
}

/// Return the current Unix time in milliseconds.
fn now_millis() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis()
        .min(u64::MAX as u128) as u64
}

/// Wait for the user to terminate the Mock process.
async fn shutdown_signal() {
    let _ = tokio::signal::ctrl_c().await;
}

#[cfg(test)]
mod tests {
    use super::*;
    use cysj_room_sdk::HostValue;

    #[test]
    fn object_fresh_reads_are_accepted_without_a_local_cache() {
        let host = MockHost::new("local-room".into());
        for fresh in [false, true] {
            for request in [
                HostOperation::ObjectsGet { ns: "market".into(), key: "a".into(), fresh },
                HostOperation::ObjectsGetMany { ns: "market".into(), keys: vec!["a".into(), "a".into()], fresh },
            ] {
                let id = host.start(&request, 123).unwrap();
                match host.poll(id) {
                    HostPoll::Completed(HostValue::ObjectRead(cysj_room_sdk::HostFound::Absent { .. })) => {},
                    HostPoll::Completed(HostValue::ObjectBatch(items)) => assert_eq!(items.len(), 2),
                    _ => panic!("fresh must remain a successful local read"),
                }
                host.release(id);
            }
        }
    }

    #[test]
    fn disabled_queue_boundary_ignores_scenario_and_direct_host_calls() {
        let host = MockHost::new("local-room".to_string());
        host.configure_managed_queues(
            &MockManagedQueuesScenario {
                enabled: true,
                namespaces: vec!["queue".into()],
                messages: vec![MockManagedQueueMessageScenario {
                    namespace: "queue".into(),
                    message_id: "seeded".into(),
                    payload: Some(json!({"x": 1})),
                    payload_json_base64: None,
                    visible_until_millis: 0,
                }],
            },
            true,
        )
        .unwrap();
        let registration = HostQueueRegistration {
            namespace: "queue".into(),
            handler_id: "handler".into(),
            compat_version: 1,
        };
        assert_eq!(
            host.managed_queue_sync_registrations(&[registration]),
            Err(HostQueueSyncError::CapabilityUnavailable)
        );
        assert_eq!(host.managed_queue_sync_registrations(&[]), Ok(()));
        let enqueue = HostOperation::QueueEnqueue {
            ns: "queue".into(),
            payload_json: br#"{"x":2}"#.to_vec(),
            mutation_id: Some("mutation".into()),
            message_ttl_ms: None,
        };
        let disabled_id = host.start(&enqueue, 100).unwrap();
        assert!(matches!(host.poll(disabled_id), HostPoll::Failed(failure)
            if failure.code == "unsupported-capability"
                && failure.reason.as_deref() == Some("game_data_message_queue_disabled")
                && failure.mutation_id.as_deref() == Some("mutation")));
        assert!(host.managed_queue_claim(16).is_empty());
        assert_eq!(
            host.managed_queue_complete(HostQueueDispatchHandle(99), HostQueueReport::Success),
            Err(HostQueueCompleteError::CapabilityUnavailable)
        );
        host.managed_queue_release_dispatch(HostQueueDispatchHandle(99));
        assert_eq!(host.game_data.lock().unwrap().queue_message_count("queue"), 1);
        assert!(host.managed_queues.lock().unwrap().registrations.is_empty());

        let capabilities_id = host.start(&HostOperation::Capabilities, 100).unwrap();
        assert!(matches!(host.poll(capabilities_id), HostPoll::Completed(HostValue::Capabilities(value))
            if !value.capability_ids.iter().any(|id| id == "queue_v1")
                && value.capability_ids.iter().any(|id| id == "objects_v1")));
    }

    #[test]
    fn managed_queue_uses_shared_game_data_store_and_async_ensure() {
        let _legacy_guard = enable_message_queue_for_test();
        let host = MockHost::new("local-room".to_string());
        host.configure_managed_queues(&MockManagedQueuesScenario {
            enabled: true,
            namespaces: vec!["round-results".into()],
            messages: vec![MockManagedQueueMessageScenario {
                namespace: "round-results".into(), message_id: "stable-id".into(),
                payload: Some(json!({"fixture": true})), payload_json_base64: None, visible_until_millis: 0,
            }, MockManagedQueueMessageScenario {
                namespace: "round-results".into(), message_id: "second-id".into(),
                payload: Some(json!({"fixture": 2})), payload_json_base64: None, visible_until_millis: 0,
            }],
        }, true).unwrap();
        let registration = HostQueueRegistration { namespace: "round-results".into(), handler_id: "h1".into(), compat_version: 1 };
        let operation = HostOperation::QueueEnqueue {
            ns: "round-results".into(), payload_json: br#"{"value":7}"#.to_vec(),
            mutation_id: Some("stable-mutation".into()), message_ttl_ms: Some(60_000),
        };
        let failed = {
            let mut game = host.game_data.lock().unwrap();
            let id = game.start_mut(&operation).unwrap();
            game.poll_mut(id)
        };
        let HostPoll::Failed(failure) = failed else { panic!("expected pre-Ensure conflict") };
        assert_eq!(failure.code, "conflict");
        assert_eq!(failure.reason.as_deref(), Some("managed_queue_not_initialized"));
        assert_eq!(host.game_data.lock().unwrap().queue_message_count("round-results"), 2);
        for (operation, mutation_id) in [
            (HostOperation::QueueReceive { ns: "round-results".into(), mutation_id: Some("receive-before".into()), limit: Some(1), visibility_timeout_ms: None, wait_timeout_ms: None }, "receive-before"),
            (HostOperation::QueueAck { ns: "round-results".into(), receipt: "manual-receipt".into(), mutation_id: Some("ack-before".into()) }, "ack-before"),
        ] {
            let result = {
                let mut game = host.game_data.lock().unwrap();
                let id = game.start_mut(&operation).unwrap();
                game.poll_mut(id)
            };
            assert!(matches!(result, HostPoll::Failed(ref error)
                if error.code == "conflict" && error.reason.as_deref() == Some("managed_queue_required")
                    && error.mutation_id.as_deref() == Some(mutation_id)));
        }
        assert_eq!(host.game_data.lock().unwrap().queue_message_count("round-results"), 2);

        host.managed_queue_sync_registrations(&[registration.clone()]).unwrap();
        assert!(host.managed_queue_claim(16).is_empty());
        host.prepare_callback(); // next tick drives the asynchronous Ensure.
        let manual_receive = HostOperation::QueueReceive {
            ns: "round-results".into(), mutation_id: Some("receive-after".into()), limit: Some(1), visibility_timeout_ms: None, wait_timeout_ms: None,
        };
        let manual_ack = HostOperation::QueueAck { ns: "round-results".into(), receipt: "manual-receipt".into(), mutation_id: Some("ack-after".into()) };
        for (operation, mutation_id) in [(&manual_receive, "receive-after"), (&manual_ack, "ack-after")] {
            let result = {
                let mut game = host.game_data.lock().unwrap();
                let id = game.start_mut(operation).unwrap();
                game.poll_mut(id)
            };
            assert!(matches!(result, HostPoll::Failed(ref error)
                if error.code == "conflict" && error.reason.as_deref() == Some("managed_queue_required")
                    && error.mutation_id.as_deref() == Some(mutation_id)));
        }
        assert_eq!(host.game_data.lock().unwrap().queue_message_count("round-results"), 2);
        let first = host.managed_queue_claim(16).pop().unwrap();
        assert_eq!(first.message_id, "stable-id");
        assert!(host.managed_queue_complete(first.handle, HostQueueReport::Failed("handler_failed".into())).is_ok());
        assert!(host.managed_queue_claim(16).is_empty());
        host.game_data.lock().unwrap().set_now(first.visible_until_millis);
        let second = host.managed_queue_claim(16).pop().unwrap();
        assert_eq!(second.message_id, first.message_id);
        assert_ne!(second.handle, first.handle);
        assert!(matches!(host.managed_queue_complete(first.handle, HostQueueReport::Success),
            Err(HostQueueCompleteError::HandleUnknown | HostQueueCompleteError::HandleExpired)));
        host.managed_queue_complete(second.handle, HostQueueReport::Success).unwrap();
        let fixture_second = host.managed_queue_claim(16).pop().unwrap();
        assert_eq!(fixture_second.message_id, "second-id");
        host.managed_queue_complete(fixture_second.handle, HostQueueReport::Success).unwrap();

        // Producers remain usable after a namespace is ensured even when no
        // Room currently has a registration for it.
        host.managed_queue_sync_registrations(&[]).unwrap();
        // The normal enqueue path and the managed consumer use the same row.
        let enqueued = {
            let mut game = host.game_data.lock().unwrap();
            let id = game.start_mut(&operation).unwrap();
            game.poll_mut(id)
        };
        let HostPoll::Completed(HostValue::QueueEnqueue { message_id, replayed: false, .. }) = enqueued else { panic!("expected enqueue") };
        let replay = {
            let mut game = host.game_data.lock().unwrap();
            let id = game.start_mut(&operation).unwrap();
            game.poll_mut(id)
        };
        assert!(matches!(replay, HostPoll::Completed(HostValue::QueueEnqueue { message_id: ref replay_id, replayed: true, .. }) if replay_id == &message_id));
        let ttl_mismatch = HostOperation::QueueEnqueue {
            ns: "round-results".into(), payload_json: br#"{"value":7}"#.to_vec(),
            mutation_id: Some("stable-mutation".into()), message_ttl_ms: Some(60_001),
        };
        let ttl_mismatch = {
            let mut game = host.game_data.lock().unwrap();
            let id = game.start_mut(&ttl_mismatch).unwrap();
            game.poll_mut(id)
        };
        assert!(matches!(ttl_mismatch, HostPoll::Failed(ref error) if error.code == "idempotency-mismatch"));
        let mismatch = HostOperation::QueueEnqueue {
            ns: "round-results".into(), payload_json: br#"{"value":8}"#.to_vec(),
            mutation_id: Some("stable-mutation".into()), message_ttl_ms: Some(60_000),
        };
        let mismatch = {
            let mut game = host.game_data.lock().unwrap();
            let id = game.start_mut(&mismatch).unwrap();
            game.poll_mut(id)
        };
        assert!(matches!(mismatch, HostPoll::Failed(ref error) if error.code == "idempotency-mismatch"));
        assert!(host.managed_queue_claim(16).is_empty());
        host.managed_queue_sync_registrations(&[registration]).unwrap();
        let dispatch = host.managed_queue_claim(16).pop().unwrap();
        assert_eq!(dispatch.message_id, message_id);
        host.managed_queue_complete(dispatch.handle, HostQueueReport::Success).unwrap();
        assert_eq!(host.game_data.lock().unwrap().queue_message_count("round-results"), 0);
    }

    fn polled_ids(host: &MockHost) -> Vec<u64> {
        host.async_runtime_poll(16).events.iter().map(|event| event.operation_id).collect()
    }

    #[test]
    fn game_data_completions_reach_only_the_room_that_started_the_operation() {
        let shared = Arc::new(Mutex::new(GameDataStore::new()));
        let hosts: Vec<_> = ["room-a", "room-b", "room-c"].iter()
            .map(|room| MockHost::with_game_data((*room).into(), shared.clone())).collect();
        let requests = [
            HostOperation::CountersAdd { ns: "shared".into(), key: "visits".into(), delta: "1".into(), min: None, max: None, mutation_id: None },
            HostOperation::ObjectsGet { ns: "shared".into(), key: "a".into(), fresh: false },
            HostOperation::SortedRange { ns: "shared-index".into(), order_descending: Some(true), min_score: None, max_score: None, limit: None, cursor: None },
        ];
        let ids: Vec<u64> = hosts.iter().zip(requests.iter()).map(|(host, request)| host.start(request, 1_000).unwrap()).collect();
        for (host, id) in hosts.iter().zip(ids.iter()) {
            assert_eq!(polled_ids(host), vec![*id], "a Room must see its own completion and no other Room's");
            assert!(polled_ids(host).is_empty());
        }
        // Counter data stays shared by every Room.
        let second = hosts[1].start(&requests[0], 1_000).unwrap();
        match hosts[1].poll(second) {
            HostPoll::Completed(HostValue::CounterWrite { value, .. }) => assert_eq!(value, "2"),
            _ => panic!("shared counter add must complete"),
        }
        assert!(polled_ids(&hosts[0]).is_empty());
        assert_eq!(polled_ids(&hosts[1]), vec![second]);
    }

    #[test]
    fn game_data_notification_overflow_and_rescan_are_per_room() {
        let shared = Arc::new(Mutex::new(GameDataStore::new()));
        let busy = MockHost::with_game_data("busy".into(), shared.clone());
        let quiet = MockHost::with_game_data("quiet".into(), shared.clone());
        let read = HostOperation::ObjectsGet { ns: "shared".into(), key: "a".into(), fresh: false };
        for _ in 0..65 { busy.start(&read, 1_000).unwrap(); }
        let own = quiet.start(&read, 1_000).unwrap();
        let quiet_batch = quiet.async_runtime_poll(16);
        assert_eq!(quiet_batch.events.iter().map(|event| event.operation_id).collect::<Vec<_>>(), vec![own]);
        assert!(!quiet_batch.rescan);
        let first = busy.async_runtime_poll(32);
        assert_eq!(first.events.len(), 16);
        assert!(first.rescan, "the 65th notification must request a rescan of the busy Room only");
        let mut drained = first.events.len();
        loop {
            let batch = busy.async_runtime_poll(16);
            if batch.events.is_empty() { break; }
            drained += batch.events.len();
        }
        assert_eq!(drained, 64);
    }

    #[test]
    fn dropping_a_room_host_discards_its_game_data_operations() {
        let shared = Arc::new(Mutex::new(GameDataStore::new()));
        let staying = MockHost::with_game_data("staying".into(), shared.clone());
        let add = HostOperation::CountersAdd { ns: "shared".into(), key: "visits".into(), delta: "1".into(), min: None, max: None, mutation_id: None };
        let id = {
            let closing = MockHost::with_game_data("closing".into(), shared.clone());
            closing.start(&add, 1_000).unwrap()
        };
        assert!(matches!(staying.poll(id), HostPoll::Expired));
        let next = staying.start(&add, 1_000).unwrap();
        assert!(matches!(staying.poll(next), HostPoll::Completed(HostValue::CounterWrite { ref value, .. }) if value == "2"));
    }

    #[test]
    fn managed_definition_conflict_rejects_snapshot_atomically_across_room_hosts() {
        let _legacy_guard = enable_message_queue_for_test();
        let shared = Arc::new(Mutex::new(GameDataStore::new()));
        let first = MockHost::with_game_data("room-a".into(), shared.clone());
        let second = MockHost::with_game_data("room-b".into(), shared.clone());
        let scenario = MockManagedQueuesScenario {
            enabled: true, namespaces: vec!["q-a".into(), "q-b".into()], messages: Vec::new(),
        };
        first.configure_managed_queues(&scenario, false).unwrap();
        second.configure_managed_queues(&scenario, false).unwrap();
        first.managed_queue_sync_registrations(&[HostQueueRegistration { namespace: "q-b".into(), handler_id: "old".into(), compat_version: 1 }]).unwrap();
        first.prepare_callback();
        let rejected = second.managed_queue_sync_registrations(&[
            HostQueueRegistration { namespace: "q-a".into(), handler_id: "candidate".into(), compat_version: 1 },
            HostQueueRegistration { namespace: "q-b".into(), handler_id: "new".into(), compat_version: 1 },
        ]);
        assert_eq!(rejected, Err(HostQueueSyncError::DefinitionConflict));
        second.managed_queue_sync_registrations(&[HostQueueRegistration { namespace: "q-a".into(), handler_id: "after-reject".into(), compat_version: 1 }]).unwrap();
        second.prepare_callback();
        let game = shared.lock().unwrap();
        assert_eq!(game.managed_queue_definition("q-a"), Some(("after-reject", 1)));
        assert_eq!(game.managed_queue_definition("q-b"), Some(("old", 1)));
    }

    #[test]
    fn ensure_losing_candidate_cannot_claim_authoritative_definition_messages() {
        let _legacy_guard = enable_message_queue_for_test();
        let shared = Arc::new(Mutex::new(GameDataStore::new()));
        let host = MockHost::with_game_data("room-a".into(), shared.clone());
        host.configure_managed_queues(&MockManagedQueuesScenario {
            enabled: true, namespaces: vec!["queue".into()], messages: vec![],
        }, false).unwrap();
        shared.lock().unwrap().seed_managed_queue_message(
            "queue".into(), "stable-message".into(), br#"{}"#.to_vec(), 0,
        );
        host.managed_queue_sync_registrations(&[HostQueueRegistration {
            namespace: "queue".into(), handler_id: "h1".into(), compat_version: 1,
        }]).unwrap();
        // Simulate another Room winning the remote Ensure race after local sync.
        shared.lock().unwrap().force_managed_queue_definition("queue", "h2", 2);
        host.prepare_callback();
        assert_eq!(shared.lock().unwrap().managed_queue_definition("queue"), Some(("h2", 2)));
        assert!(host.managed_queue_claim(16).is_empty());
        assert_eq!(shared.lock().unwrap().queue_message_count("queue"), 1);
    }

    #[test]
    fn existing_manual_queue_stays_manual_when_async_ensure_conflicts() {
        let _legacy_guard = enable_message_queue_for_test();
        let host = MockHost::new("local-room".to_string());
        let manual = HostOperation::QueueEnqueue {
            ns: "manual".into(), payload_json: br#"{"x":1}"#.to_vec(), mutation_id: None, message_ttl_ms: None,
        };
        {
            let mut game = host.game_data.lock().unwrap();
            let id = game.start_mut(&manual).unwrap();
            assert!(matches!(game.poll_mut(id), HostPoll::Completed(HostValue::QueueEnqueue { .. })));
        }
        host.configure_managed_queues(&MockManagedQueuesScenario { enabled: true, namespaces: vec!["manual".into()], messages: vec![] }, false).unwrap();
        host.managed_queue_sync_registrations(&[HostQueueRegistration { namespace: "manual".into(), handler_id: "h".into(), compat_version: 1 }]).unwrap();
        host.prepare_callback();
        assert!(!host.game_data.lock().unwrap().managed_queue_is_ready("manual"));
        assert!(host.managed_queue_claim(16).is_empty());
        assert_eq!(host.game_data.lock().unwrap().queue_message_count("manual"), 1);
        let receive = HostOperation::QueueReceive { ns: "manual".into(), mutation_id: None, limit: Some(1), visibility_timeout_ms: None, wait_timeout_ms: None };
        let result = {
            let mut game = host.game_data.lock().unwrap();
            let id = game.start_mut(&receive).unwrap();
            game.poll_mut(id)
        };
        assert!(matches!(result, HostPoll::Completed(HostValue::QueueReceive { messages, .. }) if messages.len() == 1));
    }

    #[test]
    fn config_tables_are_pending_once_then_ready() {
        use cysj_room_sdk::ConfigRead;
        let scenario: ScenarioFile = serde_json::from_str(r#"{"mock_config_tables": {"items": {"a": 1}}}"#).unwrap();
        let _ = MOCK_CONFIG_TABLES.set(scenario.mock_config_tables.iter()
            .map(|(name, table)| (name.clone(), table.to_string())).collect());
        assert_eq!(mock_config_read("items"), ConfigRead::Pending);
        assert_eq!(mock_config_read("items"), ConfigRead::Ready(r#"{"a":1}"#.into()));
        assert_eq!(mock_config_read("missing"), ConfigRead::NotFound);
    }

    #[test]
    fn managed_queue_fixture_preserves_null_payload_for_invalid_payload_testing() {
        let scenario: ScenarioFile = serde_json::from_str(r#"{
          "mock_managed_queues": {"enabled": true, "namespaces": ["queue"], "messages": [
            {"namespace": "queue", "message_id": "null-payload", "payload": null}
          ]}
        }"#).unwrap();
        assert_eq!(scenario.mock_managed_queues.messages[0].payload, Some(Value::Null));
        assert_eq!(scenario.mock_managed_queues.messages[0].visible_until_millis, 0);
    }

    #[derive(Default, serde::Deserialize, serde::Serialize)]
    struct LifecycleRoom {
        joins: Vec<(String, u64)>,
        disconnects: Vec<(String, u64)>,
        reconnects: Vec<(String, u64)>,
        leaves: Vec<(String, u64)>,
        callback_times: (i64, i64),
        checkpoint_size: usize,
        threads: Vec<String>,
        context: (String, u16),
        roster_teams: Vec<String>,
        bots: usize,
        tick_deltas: Vec<u32>,
    }

    impl Room for LifecycleRoom {
        /// The test Room needs no extra creation state.
        fn on_create(&mut self, context: &mut RoomContext) {
            self.callback_times = (context.unix_time_millis(), context.unix_time_millis());
            self.threads.push(format!("{:?}", std::thread::current().id()));
            self.context = (context.match_key.clone(), context.max_players);
            self.roster_teams = context.roster.iter().map(|seat| seat.team_id.clone()).collect();
            self.bots = context.roster.iter().filter(|seat| seat.occupant_kind == RoomOccupantKind::Bot).count();
        }

        /// Record the first join and an explicit re-join after an active leave.
        fn on_join(&mut self, _context: &mut RoomContext, client: RoomClient) {
            self.threads.push(format!("{:?}", std::thread::current().id()));
            self.joins.push((client.user_id, client.presence_epoch));
        }

        /// Record an abnormal disconnect, verifying it is not mistaken for a final leave.
        fn on_disconnect(
            &mut self,
            _context: &mut RoomContext,
            client: RoomClient,
            _reason: &str,
            _reconnect_deadline_at_millis: i64,
        ) {
            self.disconnects
                .push((client.user_id, client.presence_epoch));
        }

        /// Record the new Presence epoch after reconnecting within the grace period.
        fn on_reconnect(&mut self, _context: &mut RoomContext, client: RoomClient) {
            self.reconnects
                .push((client.user_id, client.presence_epoch));
        }

        /// Record the final cleanup callback produced by an active leave.
        fn on_leave(&mut self, _context: &mut RoomContext, client: RoomClient, _reason: &str) {
            self.leaves.push((client.user_id, client.presence_epoch));
        }

        /// Lifecycle tests do not handle gameplay messages.
        fn on_message(&mut self, _context: &mut RoomContext, _message: RoomMessage) {}

        /// Record the thread every tick runs on; a "doomed" Room closes itself on its first tick.
        fn on_tick(&mut self, context: &mut RoomContext, delta_ms: u32) {
            if self.threads.len() < 64 { self.threads.push(format!("{:?}", std::thread::current().id())); }
            if self.tick_deltas.len() < 128 { self.tick_deltas.push(delta_ms); }
            if context.match_key == "doomed" {
                context.disconnect("closed_before_start");
            }
            if context.match_key == "late" {
                let ticks = LATE_ROOM_TICKS.fetch_add(1, std::sync::atomic::Ordering::SeqCst) + 1;
                if ticks == 3 { context.disconnect("closed_mid_catch_up"); }
            }
        }

        /// Lifecycle tests do not produce migration snapshots.
        fn on_checkpoint(
            &mut self,
            _context: &mut RoomContext,
            _reason: cysj_room_sdk::CheckpointReason,
        ) -> Result<cysj_room_sdk::RoomSnapshot, String> {
            Ok(cysj_room_sdk::RoomSnapshot {
                schema_version: 1,
                data: vec![0; self.checkpoint_size],
            })
        }

        /// Lifecycle tests do not restore migration snapshots.
        fn on_restore(
            &mut self,
            _context: &mut RoomContext,
            _snapshot: cysj_room_sdk::RoomSnapshot,
            _reason: cysj_room_sdk::ActivationReason,
        ) -> Result<(), String> {
            Ok(())
        }

        /// Lifecycle tests do not handle migration recovery.
        fn on_activated(
            &mut self,
            _context: &mut RoomContext,
            _reason: cysj_room_sdk::ActivationReason,
        ) {
        }

        /// Lifecycle tests do not handle process destruction.
        fn on_dispose(&mut self, _context: &mut RoomContext, _reason: DisposeReason) {}
    }

    /// Build a lifecycle test app that listens on no port and has not yet created a Room.
    fn idle_lifecycle_application() -> Arc<Application<LifecycleRoom>> {
        build_application::<LifecycleRoom>(&MockOptions::default(), None, Limits::default()).unwrap()
    }

    #[test]
    fn scenario_mock_economy_orders_seed_shared_order_records() {
        let path = std::env::temp_dir().join(format!("builda-room-mock-scenario-{}.json", Uuid::new_v4().simple()));
        std::fs::write(&path, json!({"mock_economy": {"orders": [{"orderId": "ord-1", "userId": "player-a", "payId": "gold_pickaxe"}]}}).to_string()).unwrap();
        let options = MockOptions { scenario: Some(path.clone()), ..MockOptions::default() };
        let application = build_application::<LifecycleRoom>(&options, None, Limits::default()).unwrap();
        let _ = std::fs::remove_file(path);
        let order = application.shared.player_data.order("ord-1").expect("seeded order");
        assert_eq!((order.user_id.as_str(), order.pay_id.as_str(), order.completed), ("player-a", "gold_pickaxe", false));
    }

    #[test]
    fn game_data_calls_settle_in_three_concurrently_active_rooms() {
        let application = idle_lifecycle_application();
        let policy = application.matching.resolve("").unwrap();
        let room_ids: Vec<String> = (0..3)
            .map(|_| create_room(&application, &mut application.directory(), &policy, false, None).unwrap())
            .collect();
        let results = Arc::new(Mutex::new(Vec::<String>::new()));
        for room_id in &room_ids {
            let (results, key) = (results.clone(), room_id.clone());
            // Start every Room's calls before any Room ticks, so the first Room to poll would see the others' events.
            application.directory().room(room_id).unwrap().thread.call(move |cell| {
                let data = cell.context.game_data();
                cysj_room_sdk::spawn_local(async move {
                    let outcome = async {
                        let (_, count) = data.counters("shared").add_async("visits", 1, None, None, cysj_room_sdk::WriteOptions::default()).await.map_err(|e| e.code)?;
                        data.objects("shared").set_async(&key, &json!({"room": key}), cysj_room_sdk::WriteOptions::default()).await.map_err(|e| e.code)?;
                        let read = data.objects("shared").get_async(&key, cysj_room_sdk::CallOptions::default()).await.map_err(|e| e.code)?;
                        data.sorted_index("shared-index").set_score_async(&key, count, cysj_room_sdk::WriteOptions::default()).await.map_err(|e| e.code)?;
                        let page = data.sorted_index("shared-index").range_async(Some(true), None, None, Some(10), None, cysj_room_sdk::CallOptions::default()).await.map_err(|e| e.code)?;
                        Ok::<String, String>(format!("{count}:{}:{}", matches!(read, cysj_room_sdk::ObjectRead::Found { .. }), page.items.len()))
                    }.await;
                    results.lock().unwrap().push(outcome.unwrap_or_else(|code| format!("error:{code}")));
                });
            }).unwrap();
        }
        for _ in 0..40 {
            if results.lock().unwrap().len() == 3 { break; }
            tick_rooms(&application, Instant::now());
        }
        let mut settled = results.lock().unwrap().clone();
        settled.sort();
        assert_eq!(settled.len(), 3, "every Room's Game Data calls must settle: {settled:?}");
        assert_eq!(settled.iter().map(|value| value.split(':').next().unwrap().to_string()).collect::<Vec<_>>(), vec!["1", "2", "3"]);
        assert!(settled.iter().all(|value| value.contains(":true:")));
    }

    /// Build a test app from a project config written to a temp file.
    fn configured_application(config: Value) -> Arc<Application<LifecycleRoom>> {
        let path = std::env::temp_dir().join(format!("builda-room-mock-{}.json", Uuid::new_v4().simple()));
        std::fs::write(&path, config.to_string()).unwrap();
        let options = MockOptions { online_config: Some(path.clone()), ..MockOptions::default() };
        let application = build_application::<LifecycleRoom>(&options, None, Limits::default()).unwrap();
        let _ = std::fs::remove_file(path);
        application
    }

    /// Build a lifecycle test app that has already created the first Room generation.
    fn lifecycle_application() -> (Arc<Application<LifecycleRoom>>, String) {
        let application = idle_lifecycle_application();
        let policy = application.matching.resolve("").unwrap();
        let room_id = create_room(&application, &mut application.directory(), &policy, false, None).unwrap();
        (application, room_id)
    }

    /// Read the user Room state on its own thread.
    fn with_room<T: Send + 'static>(
        application: &Arc<Application<LifecycleRoom>>,
        room_id: &str,
        read: impl FnOnce(&mut LifecycleRoom) -> T + Send + 'static,
    ) -> T {
        let directory = application.directory();
        directory.room(room_id).expect("Room should exist").thread.call(move |cell| read(cell.room.as_mut().expect("Room instance"))).unwrap()
    }

    /// Add a synthetic local connection that is not yet authenticated.
    fn add_test_session(application: &Arc<Application<LifecycleRoom>>, session_id: &str) -> mpsc::UnboundedReceiver<Message> {
        let (sender, receiver) = mpsc::unbounded_channel();
        application.sessions.lock().unwrap().insert(
            session_id.to_string(),
            ClientSession {
                sender,
                player_id: String::new(),
                room_id: None,
            },
        );
        receiver
    }

    /// Add an authenticated connection and return its push receiver.
    fn add_player(application: &Arc<Application<LifecycleRoom>>, session_id: &str, player_id: &str) -> mpsc::UnboundedReceiver<Message> {
        let receiver = add_test_session(application, session_id);
        let authenticated = request(application, session_id, "auth", json!({"token": format!("local:{player_id}"), "game_id": "local-game"}));
        assert_eq!(authenticated["type"], "auth");
        receiver
    }

    /// Send one control request through the same handler the WebSocket uses.
    fn request(application: &Arc<Application<LifecycleRoom>>, session_id: &str, message_type: &str, payload: Value) -> Value {
        let answer = handle_request(application, session_id, json!({"type": message_type, "request_id": message_type, "payload": payload}));
        send_deferred_pushes(application, &mut application.directory());
        answer
    }

    /// Put an online Seat for a player into a Room without going through Admission.
    fn seat_online(application: &Arc<Application<LifecycleRoom>>, room_id: &str, session_id: &str, player_id: &str) {
        let mut directory = application.directory();
        let room = directory.room_mut(room_id).unwrap();
        reserve_seat(application, room, player_id);
        let seat = room.seats.get_mut(player_id).unwrap();
        seat.status = SeatStatus::Online;
        seat.session_id = session_id.to_string();
        seat.ever_joined = true;
    }

    /// Read the stable error code from a standard error response.
    fn response_error_code(value: &Value) -> i64 {
        value["payload"]["code"].as_i64().unwrap_or_default()
    }

    /// Decode the next local Room push of a connection.
    fn next_room_push(receiver: &mut mpsc::UnboundedReceiver<Message>) -> (Value, String, Vec<u8>) {
        loop {
            let Message::Text(message) = receiver.try_recv().expect("a local push should be produced") else {
                panic!("local push must be a text envelope");
            };
            let envelope: Value = serde_json::from_str(message.as_str()).expect("push must be JSON");
            if envelope["type"] != "local_room_message" {
                continue;
            }
            let frame = envelope["payload"]["frame_base64"].as_str().unwrap().to_string();
            let (message_type, _, payload) = decode_room_frame(&frame).unwrap();
            return (envelope, message_type, payload);
        }
    }

    #[tokio::test]
    async fn checkpoint_warning_reaches_health_and_keeps_room_active() {
        let (application, room_id) = lifecycle_application();
        with_room(&application, &room_id, |room| room.checkpoint_size = 4194305);
        {
            let mut directory = application.directory();
            directory.room_mut(&room_id).unwrap().last_checkpoint = Instant::now() - Duration::from_secs(6);
            check_room_checkpoint(&application, &mut directory, &room_id);
        }
        let report = health(State(application.clone())).await.0;
        assert_eq!(report["lifecycle"], "active");
        assert_eq!(report["resource_diagnostics"]["warnings"][0]["resource"], "checkpoint_bytes");
        assert_eq!(report["resource_diagnostics"]["warnings"][0]["peak"], 4194305);
        let host = application.directory().room(&room_id).unwrap().host.clone();
        host.prepare_callback(); host.broadcast(RoomChannel::ControlReliable, "after", &[1]);
        assert_eq!(host.drain().len(), 1);
    }

    #[test]
    fn resource_warning_preserves_room_and_dispatches_commands() {
        let (application, room_id) = lifecycle_application();
        let host = application.directory().room(&room_id).unwrap().host.clone();
        host.prepare_callback();
        for _ in 0..257 { host.broadcast(RoomChannel::ControlReliable, "notice", &[1]); }
        assert_eq!(host.state.lock().unwrap().commands.len(), 257);
        dispatch_commands(&application, &mut application.directory(), &room_id);
        assert!(application.directory().room(&room_id).is_some());
        assert!(host.drain().is_empty());
        assert_eq!(application.directory().latest_generation, 1);
        assert_eq!(application.diagnostics.lock().unwrap().report()["has_warnings"], true);
    }

    #[test]
    fn mock_frames_and_checkpoint_side_effects_are_bounded() {
        let host = MockHost::new("r".into());
        host.prepare_callback();
        host.broadcast(RoomChannel::ControlReliable, "x", &vec![0; 65535 - 15]);
        assert!(host.state.lock().unwrap().budget.warnings.is_empty());
        host.broadcast(RoomChannel::ControlReliable, "x", &vec![0; 65535 - 14]);
        assert_eq!(host.state.lock().unwrap().budget.warnings[0].resource, "message_frame_bytes");
        assert!(decode_room_frame(&encode_room_frame("x", 0, &vec![0; 65535 - 14])).is_ok());
        let host = MockHost::new("r".into());
        host.state.lock().unwrap().checkpointing = true;
        host.lock_room();
        assert_eq!(host.state.lock().unwrap().budget.warnings[0].resource, "checkpoint_host_commands");
    }

    /// Local gameplay pushes must use the room_id adopted by the client Room handle as the match_id routing key.
    #[test]
    fn local_room_message_uses_room_id_as_client_route_key() {
        let (application, room_id) = lifecycle_application();
        let mut receiver = add_test_session(&application, "alice-1");
        seat_online(&application, &room_id, "alice-1", "alice");
        {
            let mut directory = application.directory();
            let room = directory.room_mut(&room_id).unwrap();
            send_envelopes(&application, room, &["alice-1".to_string()], RoomChannel::ControlReliable, "binary_echo", vec![0, 255, 1, 128, 127]);
        }
        let (envelope, message_type, payload) = next_room_push(&mut receiver);
        assert_eq!(envelope["payload"]["room_id"], "local-room");
        assert_eq!(envelope["payload"]["match_id"], "local-room");
        assert_eq!(message_type, "binary_echo");
        assert_eq!(payload, vec![0, 255, 1, 128, 127]);
    }

    /// The Rust Mock must prepare public time before callbacks and keep it fixed within the same callback.
    #[test]
    fn room_observes_fixed_unix_time_within_mock_callback() {
        let (application, room_id) = lifecycle_application();
        let times = with_room(&application, &room_id, |room| room.callback_times);
        assert_eq!(times.0, times.1);
        assert!(times.0 > 0);
    }

    /// The Rust Mock must converge any author-initiated close reason into the same clean terminal state as online.
    #[test]
    fn author_close_is_dispatched_as_clean_room_terminal() {
        let (application, room_id) = lifecycle_application();
        let mut receiver = add_test_session(&application, "alice-1");
        seat_online(&application, &room_id, "alice-1", "alice");
        application.directory().room(&room_id).unwrap().host.close_room("duel_over");
        dispatch_commands(&application, &mut application.directory(), &room_id);
        let (_, message_type, payload) = next_room_push(&mut receiver);
        assert_eq!(message_type, "room_closed");
        assert_eq!(
            serde_json::from_slice::<Value>(&payload).unwrap(),
            json!({
                "reason": "game_completed",
                "error_code": "ROOM_CLOSED",
                "message": "Room closed normally",
            })
        );
        assert!(application.directory().rooms.is_empty());
    }

    /// Local user logs must normalize levels, associate the Room, and safely truncate the UTF-8 body.
    #[test]
    fn local_room_log_is_structured_and_bounded() {
        let host = MockHost::new("local-room".to_string());
        let event = host
            .local_log_event("fatal", &"联".repeat(LOCAL_LOG_MAX_MESSAGE_BYTES))
            .expect("the first local log should be accepted");
        assert_eq!(event["level"], "info");
        assert_eq!(event["operation"], "user_room_log");
        assert_eq!(event["room_id"], "local-room");
        assert_eq!(event["message"], "User Room local log");
        let message = event["room_log_message"]
            .as_str()
            .expect("local log message should be a string");
        assert!(message.len() <= LOCAL_LOG_MAX_MESSAGE_BYTES);
        assert!(message.ends_with(TRUNCATED_SUFFIX));
    }

    /// Local user logs must be silently dropped when they exceed the per-Room per-second event budget.
    #[test]
    fn local_room_log_is_rate_limited() {
        let host = MockHost::new("local-room".to_string());
        for _ in 0..LOCAL_LOG_MAX_EVENTS_PER_SECOND {
            assert!(host.local_log_event("info", "bounded").is_some());
        }
        assert!(host.local_log_event("info", "dropped").is_none());
    }

    /// A private-Room Scenario must pass the strongly typed launch source to the user Room as-is.
    #[test]
    fn private_scenario_maps_to_private_entry_kind() {
        let mut scenario = ScenarioFile::default();
        scenario.room.entry_kind = "private".to_string();
        let matching = Matching::legacy("local", 8, 20);
        let policy = matching.resolve("").unwrap();
        assert_eq!(room_context(&scenario, "local-room", &policy, false, 20, None).entry_kind, RoomEntryKind::Private);
    }

    /// The Rust Mock should create the Room on the first Admission and reclaim it when the empty-Room grace period ends after the last active leave.
    #[test]
    fn scheduler_lazily_starts_and_reaps_sequential_rooms() {
        let application = idle_lifecycle_application();
        let _receiver = add_player(&application, "alice-1", "alice");
        assert!(application.directory().rooms.is_empty());
        assert_eq!(application.directory().latest_generation, 0);

        let first_ticket = request(&application, "alice-1", "match_join_room", json!({}));
        assert_eq!(first_ticket["payload"]["assignment"]["room_generation"], 1);
        let _ = request(&application, "alice-1", "local_room_join", json!({}));
        let _ = request(&application, "alice-1", "local_room_leave", json!({}));
        let now = Instant::now();
        sweep_rooms(&application, &mut application.directory(), now + EMPTY_ROOM_GRACE + Duration::from_millis(1));
        assert!(application.directory().rooms.is_empty());
        assert_eq!(application.directory().latest_generation, 1);

        let second_ticket = request(&application, "alice-1", "match_join_room", json!({}));
        assert_eq!(second_ticket["payload"]["assignment"]["room_generation"], 2);
        assert_eq!(application.directory().rooms.len(), 1);
        assert_eq!(application.directory().latest_generation, 2);
    }

    /// An abnormal disconnect keeps occupying the Room within the reconnect grace period, and only enters empty-Room reclaim after the grace period ends.
    #[test]
    fn scheduler_preserves_reconnect_grace_before_reaping() {
        let (application, _room_id) = lifecycle_application();
        let _receiver = add_player(&application, "alice-1", "alice");
        let _ = request(&application, "alice-1", "local_room_join", json!({}));
        disconnect_session(&application, "alice-1");
        sweep_rooms(&application, &mut application.directory(), Instant::now() + RECONNECT_GRACE / 2);
        assert_eq!(application.directory().rooms.len(), 1);

        let expired_at = Instant::now() + RECONNECT_GRACE + Duration::from_millis(1);
        sweep_rooms(&application, &mut application.directory(), expired_at);
        assert_eq!(application.directory().rooms.len(), 1);
        sweep_rooms(&application, &mut application.directory(), expired_at + EMPTY_ROOM_GRACE + Duration::from_millis(1));
        assert!(application.directory().rooms.is_empty());
    }

    /// A reserved Seat keeps an otherwise empty Room alive so a fresh Admission is not overridden by a stale reclaim.
    #[test]
    fn scheduler_does_not_reap_new_ticket_reservation() {
        let (application, room_id) = lifecycle_application();
        {
            let mut directory = application.directory();
            reserve_seat(&application, directory.room_mut(&room_id).unwrap(), "alice");
        }
        let later = Instant::now() + EMPTY_ROOM_GRACE * 3;
        sweep_rooms(&application, &mut application.directory(), later);
        sweep_rooms(&application, &mut application.directory(), later + EMPTY_ROOM_GRACE * 3);
        assert_eq!(application.directory().rooms.len(), 1);

        remove_seat(&application, &mut application.directory(), &room_id, "alice");
        sweep_rooms(&application, &mut application.directory(), later);
        sweep_rooms(&application, &mut application.directory(), later + EMPTY_ROOM_GRACE * 3);
        assert!(application.directory().rooms.is_empty());
    }

    /// When a player only obtained a Ticket without connecting, the Room must still be eventually reclaimed after the reservation expires.
    #[test]
    fn scheduler_reaps_expired_ticket_without_join() {
        let application = idle_lifecycle_application();
        let _receiver = add_player(&application, "alice-1", "alice");
        let _ = request(&application, "alice-1", "match_join_room", json!({}));
        let expired_at = Instant::now() + TICKET_GRACE + Duration::from_millis(1);
        sweep_rooms(&application, &mut application.directory(), expired_at);
        assert_eq!(application.directory().rooms.len(), 1);
        sweep_rooms(&application, &mut application.directory(), expired_at + EMPTY_ROOM_GRACE + Duration::from_millis(1));
        assert!(application.directory().rooms.is_empty());
    }

    #[test]
    fn faction_admission_replay_and_named_roster() {
        let application = configured_application(json!({"schemaVersion":4,"matchKeys":{"hunt":{
            "mode":"pool","factions":[{"id":"killer","size":1},{"id":"survivor","size":4}]}}}));
        let mut receivers = Vec::new();
        for id in ["killer","s1","s2","s3","s4"] { receivers.push(add_player(&application,id,id)); }
        let payload=json!({"match_key":"hunt","faction_id":"killer","idempotency_key":"first"});
        assert_eq!(request(&application,"killer","match_join_pool_v2",payload.clone())["type"],"error");
        let first=request(&application,"killer","match_join_pool_v3",payload.clone());
        assert_eq!(first["payload"]["member_factions"]["killer"],"killer");
        assert_eq!(request(&application,"killer","match_join_pool_v3",payload.clone())["payload"]["ticket_id"],first["payload"]["ticket_id"]);
        // Same idempotency key with a different faction is an idempotency conflict.
        let mut conflict=payload; conflict["faction_id"]=json!("survivor");
        let conflicted=request(&application,"killer","match_join_pool_v3",conflict.clone());
        assert_eq!(conflicted["type"],"error");
        assert_eq!(conflicted["payload"]["error_code"],"MATCH_IDEMPOTENCY_CONFLICT");
        // A different key while the Ticket is active is busy, whether or not the faction differs.
        conflict["idempotency_key"]=json!("second");
        let busy=request(&application,"killer","match_join_pool_v3",conflict);
        assert_eq!(busy["type"],"error");
        assert_eq!(busy["payload"]["error_code"],"MATCH_ROLE_BUSY");
        assert_eq!(busy["payload"]["busy_kind"],"ticket");
        assert_eq!(request(&application,"s1","match_join_pool_v3",json!({"match_key":"hunt","member_factions":{"s1":"survivor"}}))["payload"]["code"], ERROR_NOT_SIMULATED);
        let mut ready=Value::Null;
        for id in ["s1","s2","s3","s4"] { ready=request(&application,id,"match_join_pool_v3",json!({"match_key":"hunt","faction_id":"survivor","idempotency_key":id})); }
        assert_eq!(ready["payload"]["status"],"room_ready");
        let room_id=ready["payload"]["assignment"]["room_id"].as_str().unwrap();
        let directory=application.directory();
        let room=directory.room(room_id).unwrap();
        let roster=room.thread.call(|cell| cell.context.roster.clone()).unwrap();
        assert_eq!(roster.iter().filter(|entry| entry.team_id=="killer").count(),1);
        assert_eq!(roster.iter().filter(|entry| entry.team_id=="survivor").count(),4);
    }

    fn directory_config() -> Value {
        json!({"schemaVersion": 3, "tickRate": 20, "matchKeys": {
            "lobby": {"mode": "room", "teamCount": 1, "teamSize": 2, "privateRoomsEnabled": true},
            "duel": {"mode": "pool", "teamCount": 2, "teamSize": 1},
            "friends": {"mode": "room", "teamCount": 1, "teamSize": 3, "publicMatchmaking": false, "createPublicRoom": false, "privateRoomsEnabled": true}
        }})
    }

    fn enter(application: &Arc<Application<LifecycleRoom>>, session_id: &str, message_type: &str, payload: Value) -> String {
        let ticket = request(application, session_id, message_type, payload);
        assert_eq!(ticket["payload"]["status"], "room_ready", "{ticket}");
        let room_id = ticket["payload"]["assignment"]["room_id"].as_str().unwrap().to_string();
        let joined = request(application, session_id, "local_room_join", json!({"room_id": room_id}));
        assert_eq!(joined["type"], "local_room_joined", "{joined}");
        room_id
    }

    /// Ticks received by the "late" test Room, which closes itself on its third tick.
    static LATE_ROOM_TICKS: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);

    /// A Room closed by a catch-up tick receives no further ticks in that pass.
    #[test]
    fn room_closed_by_catch_up_tick_gets_no_more_ticks() {
        let application = configured_application(json!({"schemaVersion": 3, "matchKeys": {
            "late": {"mode": "room", "teamCount": 1, "teamSize": 2}
        }}));
        let _alice = add_player(&application, "a", "alice");
        let _room_id = enter(&application, "a", "match_join_room", json!({"match_key": "late"}));
        // 400 ms late at 20 Hz: five ticks are due in this pass; the Room closes itself on the third.
        tick_rooms(&application, Instant::now() + Duration::from_millis(400));
        assert!(application.directory().rooms.is_empty());
        assert_eq!(LATE_ROOM_TICKS.load(std::sync::atomic::Ordering::SeqCst), 3);
    }

    /// Like online, a 60 Hz Room receives 16/17/17 deltas whose sum follows real time, and a late pass makes up ticks.
    #[test]
    fn tick_rooms_pass_online_deltas_and_catch_up() {
        let application = configured_application(json!({"schemaVersion": 3, "tickRate": 60, "matchKeys": {
            "lobby": {"mode": "room", "teamCount": 1, "teamSize": 2}
        }}));
        let _alice = add_player(&application, "a", "alice");
        let room_id = enter(&application, "a", "match_join_room", json!({"match_key": "lobby"}));
        let start = Instant::now();
        for ms in 0..=1000 {
            tick_rooms(&application, start + Duration::from_millis(ms));
        }
        let deltas = with_room(&application, &room_id, |room| room.tick_deltas.clone());
        assert_eq!(deltas[..6], [16, 17, 17, 16, 17, 17]);
        let sum: u32 = deltas.iter().sum();
        // The Room started just before `start`, so a few extra milliseconds may already be due.
        assert!((1000..=1100).contains(&sum), "sum {sum} after 1000 ms");
        // 200 ms late: about 12 ticks are due, one pass runs at most five of them with the normal step.
        tick_rooms(&application, start + Duration::from_millis(1200));
        let after = with_room(&application, &room_id, |room| room.tick_deltas.clone());
        assert_eq!(after.len() - deltas.len(), tick_clock::MAX_TICKS_PER_PASS);
        assert!(after[deltas.len()..].iter().all(|delta| *delta == 16 || *delta == 17));
    }

    /// Several Rooms run at once, each on its own thread so SDK thread-local state never mixes between Rooms.
    #[test]
    fn directory_runs_isolated_rooms_on_dedicated_threads() {
        let application = configured_application(directory_config());
        for (session, player) in [("a", "alice"), ("b", "bob"), ("c", "carol")] {
            let _ = add_player(&application, session, player);
        }
        let first = enter(&application, "a", "match_join_room", json!({"match_key": "lobby"}));
        assert_eq!(enter(&application, "b", "match_join_room", json!({"match_key": "lobby"})), first);
        let second = enter(&application, "c", "match_join_room", json!({"match_key": "lobby"}));
        assert_ne!(first, second);
        assert_eq!(application.directory().rooms.len(), 2);
        let first_threads = with_room(&application, &first, |room| (room.threads.clone(), room.joins.len()));
        let second_threads = with_room(&application, &second, |room| (room.threads.clone(), room.joins.len()));
        assert_eq!(first_threads.1, 2);
        assert_eq!(second_threads.1, 1);
        assert!(first_threads.0.iter().all(|thread| *thread == first_threads.0[0]));
        assert!(second_threads.0.iter().all(|thread| *thread == second_threads.0[0]));
        assert_ne!(first_threads.0[0], second_threads.0[0]);
        assert_ne!(first_threads.0[0], format!("{:?}", std::thread::current().id()));
        let context = with_room(&application, &second, |room| room.context.clone());
        assert_eq!(context, ("lobby".to_string(), 2));
    }

    /// Room ID admission, private Rooms, Pool placement and Ticket cancel follow the shared local directory contract.
    #[test]
    fn directory_admission_errors_match_the_typescript_mock() {
        let application = configured_application(directory_config());
        for (session, player) in [("a", "alice"), ("b", "bob"), ("c", "carol"), ("d", "dave")] {
            let _ = add_player(&application, session, player);
        }
        let created = request(&application, "a", "room_private_create", json!({"match_key": "friends", "idempotency_key": "p1"}));
        assert_eq!(created["type"], "room_private_created", "{created}");
        let private_id = created["payload"]["room"]["room_id"].as_str().unwrap().to_string();
        assert_eq!(created["payload"]["room"]["access_kind"], "private");
        assert_eq!(created["payload"]["creator_seat"]["role_id"], "alice");
        let replay = request(&application, "a", "room_private_create", json!({"match_key": "friends", "idempotency_key": "p1"}));
        assert_eq!(replay["payload"]["room"]["room_id"], private_id.as_str());
        assert_eq!(response_error_code(&request(&application, "b", "room_list", json!({"match_key": "friends"}))), ERROR_PROTOCOL_INVALID);
        assert_eq!(response_error_code(&request(&application, "b", "match_join_room", json!({"match_key": "friends"}))), ERROR_PROTOCOL_INVALID);
        let room = request(&application, "b", "room_get", json!({"room_id": private_id}));
        assert_eq!(room["payload"]["activity"]["queue_name"], "friends");
        enter(&application, "b", "match_join_room", json!({"match_key": "friends", "target_room_id": private_id, "allow_create": false}));
        enter(&application, "c", "match_join_room", json!({"match_key": "friends", "target_room_id": private_id, "allow_create": false}));
        let full = request(&application, "d", "match_join_room", json!({"match_key": "friends", "target_room_id": private_id, "allow_create": false}));
        assert_eq!(full["payload"]["error_code"], "ROOM_FULL");
        let missing = request(&application, "d", "match_join_room", json!({"match_key": "friends", "target_room_id": "missing", "allow_create": false}));
        assert_eq!(missing["payload"]["error_code"], "ROOM_NOT_FOUND");
        let busy = request(&application, "a", "room_private_create", json!({"match_key": "lobby", "idempotency_key": "p2"}));
        assert_eq!(busy["payload"]["error_code"], "ROOM_ROLE_BINDING_BUSY");

        let waiting = request(&application, "d", "match_join_room", json!({"match_key": "lobby", "allow_create": false}));
        assert_eq!(waiting["payload"]["status"], "waiting");
        let stale = request(&application, "d", "match_ticket_cancel", json!({"ticket_id": "local-ticket-dave", "ticket_version": 9}));
        assert_eq!(stale["payload"]["error_code"], "MATCH_TICKET_STALE");
        let cancelled = request(&application, "d", "match_ticket_cancel", json!({"ticket_id": "local-ticket-dave", "ticket_version": 1}));
        assert_eq!(cancelled["payload"]["status"], "cancelled");
        assert_eq!(cancelled["payload"]["terminal_reason"], "client_cancelled");

        let wrong_mode = request(&application, "d", "match_join_room", json!({"match_key": "duel"}));
        assert_eq!(wrong_mode["payload"]["error_code"], "ROOM_ADMISSION_MODE_FORBIDDEN");
        let unknown = request(&application, "d", "match_join_pool", json!({"match_key": "unknown"}));
        assert_eq!(unknown["payload"]["error_code"], "MATCH_ACTIVITY_NOT_FOUND");
        assert_eq!(request(&application, "d", "match_join_pool", json!({"match_key": "duel"}))["payload"]["status"], "waiting");
        let _ = add_player(&application, "e", "erin");
        let formed = request(&application, "e", "match_join_pool", json!({"match_key": "duel"}));
        assert_eq!(formed["payload"]["status"], "room_ready");
        let pool = formed["payload"]["assignment"]["room_id"].as_str().unwrap().to_string();
        let pool_room = request(&application, "d", "room_get", json!({"room_id": pool}));
        assert_eq!(pool_room["payload"]["admission_state"], "locked");
        assert_eq!(pool_room["payload"]["phase"], "preparing");
        let _ = add_player(&application, "f", "frank");
        let party = request(&application, "f", "match_join_pool", json!({"match_key": "duel", "party_id": "p"}));
        assert_eq!(response_error_code(&party), ERROR_NOT_SIMULATED);
    }

    fn pool_config() -> Value {
        json!({"schemaVersion": 3, "matchKeys": {
            "duel": {"mode": "pool", "teamCount": 2, "teamSize": 1, "confirmTimeoutSeconds": 1},
            "bots": {"mode": "pool", "teamCount": 2, "teamSize": 2, "botPolicy": {"enabled": true, "defaultFillAfterSeconds": 1, "maximumFillAfterSeconds": 5, "minimumHumanPlayers": 1, "maximumBotRatio": 0.75}}
        }})
    }

    /// Collect every text push of one connection.
    fn drain(receiver: &mut mpsc::UnboundedReceiver<Message>) -> Vec<Value> {
        let mut values = Vec::new();
        while let Ok(Message::Text(text)) = receiver.try_recv() {
            values.push(serde_json::from_str(text.as_str()).unwrap());
        }
        values
    }

    /// Pool Confirm defers onJoin and the join answers until every human has arrived.
    #[test]
    fn pool_confirm_commits_the_roster_when_every_human_arrived() {
        let application = configured_application(pool_config());
        let mut alice = add_player(&application, "a", "alice");
        let mut bob = add_player(&application, "b", "bob");
        assert_eq!(request(&application, "a", "match_join_pool", json!({"match_key": "duel"}))["payload"]["status"], "waiting");
        let ready = request(&application, "b", "match_join_pool", json!({"match_key": "duel"}));
        let room_id = ready["payload"]["assignment"]["room_id"].as_str().unwrap().to_string();
        assert!(ready["payload"]["confirm_deadline_at_millis"].as_u64().unwrap() > now_millis());
        drain(&mut alice);
        assert!(request(&application, "a", "local_room_join", json!({"room_id": room_id})).is_null());
        let pushes = drain(&mut alice);
        assert!(pushes.iter().any(|push| push["type"] == "local_room_message" && decode_room_frame(push["payload"]["frame_base64"].as_str().unwrap()).unwrap().0 == "match_connection_pending"));
        assert!(!pushes.iter().any(|push| push["type"] == "local_room_joined"));
        assert!(with_room(&application, &room_id, |room| room.joins.clone()).is_empty());
        let room = request(&application, "b", "room_get", json!({"room_id": room_id}));
        assert_eq!(room["payload"]["seats"]["seat-alice"]["status"], "connected_pending");

        assert!(request(&application, "b", "local_room_join", json!({"room_id": room_id})).is_null());
        assert!(drain(&mut alice).iter().any(|push| push["type"] == "local_room_joined" && push["request_id"] == "local_room_join"));
        assert!(drain(&mut bob).iter().any(|push| push["type"] == "local_room_joined"));
        let joins = with_room(&application, &room_id, |room| room.joins.iter().map(|(user, _)| user.clone()).collect::<Vec<_>>());
        assert_eq!(joins, vec!["alice", "bob"]);
        let teams = with_room(&application, &room_id, |room| room.roster_teams.clone());
        assert_eq!(teams, vec!["0".to_string(), "1".to_string()]);
        assert_eq!(request(&application, "a", "match_ticket_get", json!({"ticket_id": "local-ticket-alice"}))["payload"]["status"], "confirmed");
    }

    /// Confirm timeout ends the absent Ticket and requeues arrived players with their original age.
    #[test]
    fn pool_confirm_timeout_requeues_arrived_players() {
        let application = configured_application(pool_config());
        let mut alice = add_player(&application, "a", "alice");
        let _bob = add_player(&application, "b", "bob");
        let _carol = add_player(&application, "c", "carol");
        let created = request(&application, "a", "match_join_pool", json!({"match_key": "duel"}))["payload"]["created_at_millis"].clone();
        let ready = request(&application, "b", "match_join_pool", json!({"match_key": "duel"}));
        let room_id = ready["payload"]["assignment"]["room_id"].as_str().unwrap().to_string();
        assert!(request(&application, "a", "local_room_join", json!({"room_id": room_id})).is_null());
        drain(&mut alice);
        sweep_rooms(&application, &mut application.directory(), Instant::now() + LOCAL_CONFIRM_WINDOW_CAP);
        let pushes = drain(&mut alice);
        assert!(pushes.iter().any(|push| push["request_id"] == "local_room_join" && push["payload"]["error_code"] == "MATCH_ASSIGNMENT_STALE"));
        let alice_ticket = request(&application, "a", "match_ticket_get", json!({"ticket_id": "local-ticket-alice"}));
        assert_eq!(alice_ticket["payload"]["status"], "waiting");
        assert_eq!(alice_ticket["payload"]["created_at_millis"], created);
        let bob_ticket = request(&application, "b", "match_ticket_get", json!({"ticket_id": "local-ticket-bob"}));
        assert_eq!(bob_ticket["payload"]["status"], "confirm_timeout");
        assert_eq!(bob_ticket["payload"]["terminal_reason"], "confirm_deadline");
        assert!(application.directory().room(&room_id).is_none());
        let next = request(&application, "c", "match_join_pool", json!({"match_key": "duel"}));
        assert_eq!(next["payload"]["status"], "room_ready");
        let alice_next = request(&application, "a", "match_ticket_get", json!({"ticket_id": "local-ticket-alice"}));
        assert_eq!(alice_next["payload"]["assignment"]["room_id"], next["payload"]["assignment"]["room_id"]);
        assert_eq!(alice_next["payload"]["assignment"]["round_id"], "local-round-2");
    }

    /// Closing one Room by its own code ends only that Room; the other Rooms keep running.
    #[test]
    fn closing_one_room_keeps_the_others_running() {
        let application = configured_application(directory_config());
        let mut alice = add_player(&application, "a", "alice");
        let _bob = add_player(&application, "b", "bob");
        let _carol = add_player(&application, "c", "carol");
        let first = enter(&application, "a", "match_join_room", json!({"match_key": "lobby"}));
        assert_eq!(enter(&application, "b", "match_join_room", json!({"match_key": "lobby"})), first);
        let second = enter(&application, "c", "match_join_room", json!({"match_key": "lobby"}));
        drain(&mut alice);
        application.directory().room(&first).unwrap().host.close_room("finished");
        dispatch_commands(&application, &mut application.directory(), &first);
        assert!(drain(&mut alice).iter().any(|push| push["type"] == "local_room_message" && decode_room_frame(push["payload"]["frame_base64"].as_str().unwrap()).unwrap().0 == "room_closed"));
        let remaining = application.directory().rooms.iter().map(|room| room.room_id.clone()).collect::<Vec<_>>();
        assert_eq!(remaining, vec![second.clone()]);
        tick_rooms(&application, Instant::now());
        assert_eq!(with_room(&application, &second, |room| room.joins.len()), 1);
        assert_eq!(request(&application, "a", "match_join_room", json!({"match_key": "lobby"}))["payload"]["status"], "room_ready");
    }

    /// A Pool Room that closes itself during Confirm answers the waiting joins at once and ends its Tickets.
    #[test]
    fn pool_room_closed_during_confirm_answers_waiting_joins() {
        let application = configured_application(json!({"schemaVersion": 3, "matchKeys": {"doomed": {"mode": "pool", "teamCount": 2, "teamSize": 1}}}));
        let mut alice = add_player(&application, "a", "alice");
        let _bob = add_player(&application, "b", "bob");
        request(&application, "a", "match_join_pool", json!({"match_key": "doomed"}));
        let ready = request(&application, "b", "match_join_pool", json!({"match_key": "doomed"}));
        let room_id = ready["payload"]["assignment"]["room_id"].as_str().unwrap().to_string();
        assert!(request(&application, "a", "local_room_join", json!({"room_id": room_id})).is_null());
        drain(&mut alice);
        // The first tick is due one interval (50 ms at the default 20 Hz) after the Room starts.
        tick_rooms(&application, Instant::now() + Duration::from_millis(50));
        assert!(application.directory().rooms.is_empty());
        assert!(drain(&mut alice).iter().any(|push| push["request_id"] == "local_room_join" && push["payload"]["error_code"] == "ROOM_NOT_FOUND"));
        for (session, player) in [("a", "alice"), ("b", "bob")] {
            let ticket = request(&application, session, "match_ticket_get", json!({"ticket_id": format!("local-ticket-{player}")}));
            assert_eq!(ticket["payload"]["status"], "failed");
            assert_eq!(ticket["payload"]["terminal_reason"], "room_lost");
        }
    }

    /// The confirmed push follows the join answer, and an old Ticket cannot re-enter a Room after leaving.
    #[test]
    fn confirmed_push_follows_join_and_left_player_needs_new_ticket() {
        let application = configured_application(json!({"schemaVersion": 3, "matchKeys": {"lobby": {"mode": "room", "teamCount": 1, "teamSize": 2}}}));
        let mut alice = add_player(&application, "a", "alice");
        let _bob = add_player(&application, "b", "bob");
        let ticket = request(&application, "a", "match_join_room", json!({"match_key": "lobby", "idempotency_key": "c1"}));
        let lobby = ticket["payload"]["assignment"]["room_id"].as_str().unwrap().to_string();
        drain(&mut alice);
        // Online the Ticket is confirmed only after the join: nothing is pushed before the answer leaves.
        let joined = handle_request(&application, "a", json!({"type": "local_room_join", "request_id": "join", "payload": {"room_id": lobby}}));
        assert_eq!(joined["type"], "local_room_joined");
        assert!(!drain(&mut alice).iter().any(|push| push["type"] == "match_ticket_updated"));
        send_deferred_pushes(&application, &mut application.directory());
        assert!(drain(&mut alice).iter().any(|push| push["type"] == "match_ticket_updated" && push["payload"]["status"] == "confirmed"));
        assert_eq!(enter(&application, "b", "match_join_room", json!({"match_key": "lobby", "idempotency_key": "c2"})), lobby);

        assert_eq!(request(&application, "a", "local_room_leave", json!({"match_id": lobby}))["type"], "local_room_left");
        let stale = request(&application, "a", "local_room_join", json!({"room_id": lobby}));
        assert_eq!(stale["payload"]["error_code"], "ROOM_PRESENCE_STALE", "{stale}");
        assert!(!application.directory().room(&lobby).unwrap().seats.contains_key("alice"));
        // A new Admission reserves a new Seat, and the player may enter again.
        assert_eq!(enter(&application, "a", "match_join_room", json!({"match_key": "lobby", "idempotency_key": "c3"})), lobby);
    }

    /// Players queue for a battle from a lobby Room, switch after RoomReady, and return to a lobby afterwards.
    #[test]
    fn lobby_battle_lobby_flow() {
        let application = configured_application(json!({"schemaVersion": 3, "matchKeys": {
            "plaza": {"mode": "room", "teamCount": 1, "teamSize": 10},
            "battle": {"mode": "pool", "teamCount": 2, "teamSize": 1, "confirmTimeoutSeconds": 10}
        }}));
        let mut alice = add_player(&application, "a", "alice");
        let mut bob = add_player(&application, "b", "bob");
        let plaza = enter(&application, "a", "match_join_room", json!({"match_key": "plaza", "idempotency_key": "a1"}));
        assert_eq!(enter(&application, "b", "match_join_room", json!({"match_key": "plaza", "idempotency_key": "b1"})), plaza);

        assert_eq!(request(&application, "a", "match_join_pool", json!({"match_key": "battle", "idempotency_key": "a2"}))["payload"]["status"], "waiting");
        let ready = request(&application, "b", "match_join_pool", json!({"match_key": "battle", "idempotency_key": "b2"}));
        assert_eq!(ready["payload"]["status"], "room_ready");
        assert_eq!(ready["payload"]["ticket_id"], "local-ticket-bob-2");
        let battle = ready["payload"]["assignment"]["room_id"].as_str().unwrap().to_string();
        assert_ne!(battle, plaza);
        let early = request(&application, "a", "local_room_join", json!({"room_id": battle}));
        assert_eq!(early["payload"]["error_code"], "ROOM_ROLE_BINDING_BUSY");
        assert_eq!(request(&application, "a", "match_ticket_get", json!({"ticket_id": "local-ticket-alice"}))["payload"]["status"], "confirmed");

        for (session, receiver) in [("a", &mut alice), ("b", &mut bob)] {
            assert_eq!(request(&application, session, "local_room_leave", json!({"match_id": plaza}))["type"], "local_room_left");
            drain(receiver);
        }
        assert!(request(&application, "a", "local_room_join", json!({"room_id": battle})).is_null());
        assert!(request(&application, "b", "local_room_join", json!({"room_id": battle})).is_null());
        assert!(drain(&mut alice).iter().any(|push| push["type"] == "local_room_joined"));
        assert_eq!(with_room(&application, &battle, |room| room.joins.len()), 2);

        request(&application, "a", "local_room_leave", json!({"match_id": battle}));
        request(&application, "b", "local_room_leave", json!({"match_id": battle}));
        let later = Instant::now() + EMPTY_ROOM_GRACE * 3;
        sweep_rooms(&application, &mut application.directory(), later);
        sweep_rooms(&application, &mut application.directory(), later + EMPTY_ROOM_GRACE * 3);
        assert!(application.directory().room(&battle).is_none());
        let next = enter(&application, "a", "match_join_room", json!({"match_key": "plaza", "idempotency_key": "a3"}));
        assert_eq!(enter(&application, "b", "match_join_room", json!({"match_key": "plaza", "idempotency_key": "b3"})), next);
    }

    /// A Room-mode Ticket created inside another Room is placed only after that Room is left.
    #[test]
    fn room_ticket_waits_until_the_old_room_is_left() {
        let application = configured_application(directory_config());
        let _alice = add_player(&application, "a", "alice");
        let lobby = enter(&application, "a", "match_join_room", json!({"match_key": "lobby", "idempotency_key": "l1"}));
        let waiting = request(&application, "a", "match_join_room", json!({"match_key": "lobby", "idempotency_key": "l2"}));
        assert_eq!(waiting["payload"]["status"], "waiting");
        let replay = request(&application, "a", "match_join_room", json!({"match_key": "lobby", "idempotency_key": "l2"}));
        assert_eq!(replay["payload"]["ticket_id"], waiting["payload"]["ticket_id"]);
        request(&application, "a", "local_room_leave", json!({"match_id": lobby}));
        let ticket = request(&application, "a", "match_ticket_get", json!({"ticket_id": waiting["payload"]["ticket_id"]}));
        assert_eq!(ticket["payload"]["status"], "room_ready");
    }

    /// Bot fill waits for the configured delay, then a single human commits a Room with Bots.
    #[test]
    fn pool_bot_fill_after_delay() {
        let application = configured_application(pool_config());
        let mut alice = add_player(&application, "a", "alice");
        assert_eq!(request(&application, "a", "match_join_pool", json!({"match_key": "bots"}))["payload"]["status"], "waiting");
        sweep_rooms(&application, &mut application.directory(), Instant::now());
        assert!(application.directory().rooms.is_empty());
        application.directory().tickets.get_mut("alice").unwrap().created_at_millis -= 1_000;
        sweep_rooms(&application, &mut application.directory(), Instant::now());
        let ticket = request(&application, "a", "match_ticket_get", json!({"ticket_id": "local-ticket-alice"}));
        assert_eq!(ticket["payload"]["status"], "room_ready");
        let room_id = ticket["payload"]["assignment"]["room_id"].as_str().unwrap().to_string();
        assert!(request(&application, "a", "local_room_join", json!({"room_id": room_id})).is_null());
        assert!(drain(&mut alice).iter().any(|push| push["type"] == "local_room_joined"));
        assert_eq!(with_room(&application, &room_id, |room| room.bots), 3);
        let health = application.directory().room(&room_id).map(|room| room.bot_count).unwrap();
        assert_eq!(health, 3);
    }

    /// lockRoom hides a public Room from listing and automatic placement; releaseRoom admits waiting Tickets again.
    #[test]
    fn lock_and_release_control_discovery_and_waiting_tickets() {
        let application = configured_application(json!({"schemaVersion": 3, "matchKeys": {"lobby": {"mode": "room", "teamCount": 1, "teamSize": 4}}}));
        for (session, player) in [("a", "alice"), ("b", "bob")] {
            let _ = add_player(&application, session, player);
        }
        let first = enter(&application, "a", "match_join_room", json!({"match_key": "lobby"}));
        let listed = request(&application, "b", "room_list", json!({"match_key": "lobby"}));
        assert_eq!(listed["payload"]["rooms"][0]["room_id"], first.as_str());
        application.directory().room(&first).unwrap().host.lock_room();
        dispatch_commands(&application, &mut application.directory(), &first);
        assert_eq!(request(&application, "b", "room_list", json!({"match_key": "lobby"}))["payload"]["rooms"], json!([]));
        let waiting = request(&application, "b", "match_join_room", json!({"match_key": "lobby", "allow_create": false}));
        assert_eq!(waiting["payload"]["status"], "waiting");
        application.directory().room(&first).unwrap().host.release_room();
        dispatch_commands(&application, &mut application.directory(), &first);
        let ticket = request(&application, "b", "match_ticket_get", json!({"ticket_id": "local-ticket-bob"}));
        assert_eq!(ticket["payload"]["status"], "room_ready");
        assert_eq!(ticket["payload"]["assignment"]["room_id"], first.as_str());
    }

    /// Project config validation uses the deploy tool's rules.
    #[test]
    fn online_config_validation_matches_deploy_rules() {
        for (match_keys, message) in [
            (json!({"big": {"mode": "room", "teamCount": 2, "teamSize": 26}}), "capacity must not exceed 50"),
            (json!({"pool": {"mode": "pool", "teamCount": 2, "teamSize": 1, "createPublicRoom": true}}), "only room mode may create public Rooms"),
            (json!({"odd": {"mode": "battle", "teamCount": 1, "teamSize": 2}}), "mode must be room, pool, or rank_pool"),
        ] {
            let path = std::env::temp_dir().join(format!("builda-room-mock-{}.json", Uuid::new_v4().simple()));
            std::fs::write(&path, json!({"schemaVersion": 3, "matchKeys": match_keys}).to_string()).unwrap();
            let error = Matching::load(&path, 20).err().unwrap();
            let _ = std::fs::remove_file(path);
            assert!(error.contains(message), "{error}");
        }
    }

    /// Local MockHost simulates allowed delivery + fulfill apply for closed-loop checks.
    #[test]
    fn mock_host_simulates_do_order_and_fulfill() {
        use std::sync::atomic::{AtomicBool, Ordering};
        let host = Arc::new(MockHost::new("local-room".to_string()));
        host.economy.set_active_user_id("alice");
        install_room_host(host.clone());
        let saw_allowed = Arc::new(AtomicBool::new(false));
        let flag = Arc::clone(&saw_allowed);
        cysj_room_sdk::do_order("ord-1", move |result| {
            let cysj_room_sdk::OrderDeliveryResult::Allowed(order) = result else {
                panic!("expected allowed");
            };
            assert_eq!(order.pay_id, "ord-1");
            flag.store(true, Ordering::SeqCst);
            cysj_room_sdk::fulfill(&[
                cysj_room_sdk::cloud_data_bindings::builda::cloud::types::CloudWriteRequestV1 {
                    role_id: "alice".into(),
                    key: "coins".into(),
                    operation: cysj_room_sdk::cloud_data_bindings::builda::cloud::types::CloudOperation::Increment,
                    value: None,
                    delta: Some(100),
                    schema_id: String::new(),
                    schema_version: 0,
                },
            ])
            .expect("fulfill in allowed window");
        })
        .expect("do_order start");
        drive_order_callbacks();
        assert!(saw_allowed.load(Ordering::SeqCst));
        assert!(host.economy.debug_completed("ord-1"));
        assert_eq!(host.economy.debug_int64("alice", "coins"), Some(100));
        let saw_again = Arc::new(AtomicBool::new(false));
        let flag = Arc::clone(&saw_again);
        cysj_room_sdk::do_order("ord-1", move |result| {
            flag.store(
                matches!(result, cysj_room_sdk::OrderDeliveryResult::AlreadyDelivered),
                Ordering::SeqCst,
            );
        })
        .expect("replay do_order");
        drive_order_callbacks();
        assert!(saw_again.load(Ordering::SeqCst));
        assert_eq!(host.economy.debug_int64("alice", "coins"), Some(100));
    }

    /// The Rust Mock must distinguish active leaves from abnormal reconnects and isolate different players' Tickets.
    #[test]
    fn lifecycle_rejects_invalid_order_and_preserves_reconnect_epoch() {
        let (application, room_id) = lifecycle_application();
        let _receiver = add_test_session(&application, "alice-1");

        let join_before_auth = request(&application, "alice-1", "local_room_join", json!({}));
        assert_eq!(response_error_code(&join_before_auth), ERROR_AUTH_REQUIRED);

        let authenticated = request(&application, "alice-1", "auth", json!({"token": "local:alice", "game_id": "local-game"}));
        assert_eq!(authenticated["type"], "auth");

        let data_before_join = request(&application, "alice-1", "local_room_data", json!({"channel": "game_reliable", "frame_base64": encode_room_frame("move", 0, b"{}")}));
        assert_eq!(response_error_code(&data_before_join), ERROR_LOCAL_ROOM);

        let foreign_ticket = request(&application, "alice-1", "match_ticket_get", json!({"ticket_id": "local-ticket-bob"}));
        assert_eq!(response_error_code(&foreign_ticket), ERROR_LOCAL_ROOM);

        let first_join = request(&application, "alice-1", "local_room_join", json!({}));
        assert_eq!(first_join["payload"]["presence_epoch"], 0);

        let left = request(&application, "alice-1", "local_room_leave", json!({}));
        assert_eq!(left["type"], "local_room_left");
        let data_after_leave = request(&application, "alice-1", "local_room_data", json!({"frame_base64": encode_room_frame("move", 0, b"{}")}));
        assert_eq!(response_error_code(&data_after_leave), ERROR_LOCAL_ROOM);

        let explicit_rejoin = request(&application, "alice-1", "local_room_join", json!({}));
        assert_eq!(explicit_rejoin["payload"]["presence_epoch"], 0);
        disconnect_session(&application, "alice-1");

        let _receiver = add_player(&application, "alice-2", "alice");
        let reconnected = request(&application, "alice-2", "local_room_join", json!({}));
        assert_eq!(reconnected["payload"]["presence_epoch"], 1);

        let (joins, leaves, disconnects, reconnects) = with_room(&application, &room_id, |room| (room.joins.clone(), room.leaves.clone(), room.disconnects.clone(), room.reconnects.clone()));
        assert_eq!(joins, vec![("alice".to_string(), 0), ("alice".to_string(), 0)]);
        assert_eq!(leaves, vec![("alice".to_string(), 0)]);
        assert_eq!(disconnects, vec![("alice".to_string(), 0)]);
        assert_eq!(reconnects, vec![("alice".to_string(), 1)]);
    }

    #[test]
    fn error_diagnostics_and_fault_injection_contract() {
        let dir = std::env::temp_dir().join(format!("rust-mock-diag-{}", Uuid::new_v4()));
        std::fs::create_dir_all(&dir).unwrap();
        let config_path = dir.join("builda.online.json");
        std::fs::write(
            &config_path,
            json!({
                "schemaVersion": 3,
                "tickRate": 20,
                "matchKeys": {
                    "quick_pool": { "mode": "pool", "teamCount": 2, "teamSize": 1, "maxMatchSeconds": 60 },
                    "duel_room": { "mode": "room", "teamCount": 1, "teamSize": 2, "publicMatchmaking": true, "createPublicRoom": true, "privateRoomsEnabled": true }
                }
            })
            .to_string(),
        )
        .unwrap();
        let options = MockOptions {
            online_config: Some(config_path),
            ..MockOptions::default()
        };
        let application = build_application::<LifecycleRoom>(&options, None, Limits::default()).unwrap();
        let _r1 = add_test_session(&application, "s1");
        let _r2 = add_test_session(&application, "s2");

        let unauth = request(&application, "s1", "room_get", json!({"room_id": "r1"}));
        assert_eq!(response_error_code(&unauth), ERROR_AUTH_REQUIRED);
        assert_eq!(unauth["payload"]["error_code"], "AUTH_REQUIRED");
        assert_eq!(unauth["payload"]["auth_reason"], "not_authenticated");

        let mismatch = request(&application, "s1", "auth", json!({"token": "local:p1", "game_id": "other"}));
        assert_eq!(mismatch["payload"]["auth_reason"], "game_mismatch");

        let ok = request(&application, "s1", "auth", json!({"token": "local:p1", "game_id": "local-game"}));
        assert_eq!(ok["type"], "auth");
        assert_eq!(ok["payload"]["connection_id"], "s1");
        assert!(ok["payload"]["trace_id"].as_str().unwrap().starts_with("local-trace-"));

        let dup = request(&application, "s2", "auth", json!({"token": "local:p1", "game_id": "local-game"}));
        assert_eq!(dup["payload"]["auth_reason"], "session_superseded");

        let ticket = request(&application, "s1", "match_join_pool_v2", json!({"match_key": "quick_pool", "idempotency_key": "k1"}));
        assert_eq!(ticket["type"], "match_ticket");
        let busy = request(&application, "s1", "match_join_room_v2", json!({"match_key": "duel_room", "idempotency_key": "k2"}));
        assert_eq!(busy["payload"]["error_code"], "MATCH_ROLE_BUSY");
        assert_eq!(busy["payload"]["busy_kind"], "ticket");
        assert!(busy["payload"]["retry_after_millis"].as_u64().unwrap() >= 500);

        let priv_busy = request(&application, "s1", "room_private_create", json!({"match_key": "duel_room", "idempotency_key": "p1"}));
        assert_eq!(priv_busy["payload"]["error_code"], "ROOM_ROLE_BINDING_BUSY");
        assert_eq!(priv_busy["payload"]["busy_kind"], "ticket");

        let _ = request(&application, "s1", "match_ticket_cancel", json!({
            "ticket_id": ticket["payload"]["ticket_id"],
            "ticket_version": ticket["payload"]["ticket_version"]
        }));
        let created = request(&application, "s1", "room_private_create", json!({"match_key": "duel_room", "idempotency_key": "p2"}));
        let room_id = created["payload"]["room"]["room_id"].as_str().unwrap().to_string();
        let _ = request(&application, "s1", "local_room_join", json!({"room_id": room_id}));
        let online_busy = request(&application, "s1", "room_private_create", json!({"match_key": "duel_room", "idempotency_key": "p3"}));
        assert_eq!(online_busy["payload"]["busy_kind"], "room");
        assert!(online_busy["payload"].get("retry_after_millis").is_none());

        disconnect_session(&application, "s1");
        let _r3 = add_test_session(&application, "s3");
        let _ = request(&application, "s3", "auth", json!({"token": "local:p1", "game_id": "local-game"}));
        let grace_busy = request(&application, "s3", "room_private_create", json!({"match_key": "duel_room", "idempotency_key": "p4"}));
        assert_eq!(grace_busy["payload"]["busy_kind"], "room");
        assert!(grace_busy["payload"]["retry_after_millis"].as_u64().unwrap() >= 500);

        let fault_app = build_application::<LifecycleRoom>(&MockOptions {
            faults: vec![
                MockFaultRule {
                    message_type: "auth".into(),
                    code: 2001,
                    error_code: Some("AUTH_REQUIRED".into()),
                    message: "Expired".into(),
                    auth_reason: Some("token_expired".into()),
                    busy_kind: None,
                    conflict_reason: None,
                    retry_after_millis: None,
                    remaining: Some(1),
                },
                MockFaultRule {
                    message_type: "room_get".into(),
                    code: 2003,
                    error_code: None,
                    message: "Unsupported".into(),
                    auth_reason: None,
                    busy_kind: None,
                    conflict_reason: None,
                    retry_after_millis: None,
                    remaining: Some(1),
                },
                MockFaultRule {
                    message_type: "party_join".into(),
                    code: 2002,
                    error_code: Some("MATCH_PARTY_CONFLICT".into()),
                    message: "Full".into(),
                    auth_reason: None,
                    busy_kind: None,
                    conflict_reason: Some("party_full".into()),
                    retry_after_millis: None,
                    remaining: Some(1),
                },
            ],
            ..MockOptions::default()
        }, None, Limits::default()).unwrap();
        let _rf = add_test_session(&fault_app, "sf");
        let f_auth = request(&fault_app, "sf", "auth", json!({"token": "local:p1", "game_id": "local-game"}));
        assert_eq!(f_auth["payload"]["auth_reason"], "token_expired");
        let f_auth_ok = request(&fault_app, "sf", "auth", json!({"token": "local:p1", "game_id": "local-game"}));
        assert_eq!(f_auth_ok["type"], "auth");
        let f_ver = request(&fault_app, "sf", "room_get", json!({"room_id": "r1"}));
        assert_eq!(f_ver["payload"]["code"], 2003);
        let f_party = request(&fault_app, "sf", "party_join", json!({"party_id": "party-1"}));
        assert_eq!(f_party["payload"]["conflict_reason"], "party_full");
        let _ = std::fs::remove_dir_all(&dir);
    }
}
