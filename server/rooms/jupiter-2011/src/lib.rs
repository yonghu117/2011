//! Builda Online authoritative Room for《2011 木星事件：黑匣子》(Jupiter Incident 2011: Black Box).
//!
//! Cooperative 5-player horror FPS. The Room is the single authority over phase flow,
//! difficulty, class assignment, Key monster simulation, damage/death, station tasks,
//! blackout repair, guard countdown and the 20-puzzle escape sequence. Clients send input
//! intents (movement / shooting / task / minigame answer / votes) and render the authoritative
//! state the Room publishes. Movement is client-reported but bounds + speed validated; a
//! casual-coop trust model is accepted (tampering can forge movement or guesses but cannot
//! fake HP, deaths, task order, escape answers, or settlement).

use std::collections::BTreeMap;

use cysj_room_sdk::{
    ActivationReason, CheckpointReason, DisposeReason, Room, RoomClient, RoomContext, RoomMessage,
    RoomOccupantKind, RoomSnapshot,
};
use serde::{Deserialize, Serialize};

// ─────────────────────────────────────────────────────────────────────────────
// Message protocol (shared 1:1 with the Unity client; see Assets/Scripts/Core/JupiterConfig.cs)
// ─────────────────────────────────────────────────────────────────────────────
const OP_SELECT_CLASS: &str = "2";
const OP_VOTE_SKIP: &str = "3";
const OP_SET_DIFFICULTY: &str = "4";
const OP_TASK_INTERACT: &str = "5";
const OP_MINIGAME_SUBMIT: &str = "6";
const OP_SHOOT: &str = "7";
const OP_MOVE: &str = "8";
const OP_REVIVE: &str = "9";
const OP_MARK_KEY: &str = "10";
const OP_SWITCH_WEAPON: &str = "11";

const OP_GAME_STARTED: &str = "101";
const OP_PHASE: &str = "102";
const OP_HIT: &str = "103";
const OP_KEY_SPAWNED: &str = "104";
const OP_KEY_DIED: &str = "105";
const OP_SKIP_VOTE: &str = "106";
const OP_SKIP_RESULT: &str = "107";
const OP_TASK_DONE: &str = "108";
const OP_MINIGAME_RESULT: &str = "109";
const OP_SETTLEMENT: &str = "110";
const OP_CLASS_TAKEN: &str = "111";
const OP_PLAYER_DOWN: &str = "112";
const OP_PLAYER_REVIVED: &str = "113";
const OP_ERROR: &str = "114";

// ─────────────────────────────────────────────────────────────────────────────
// Phases
// ─────────────────────────────────────────────────────────────────────────────
const PHASE_LOBBY: u8 = 0;
const PHASE_BLACKBOX: u8 = 1;
const PHASE_CLASS: u8 = 2;
const PHASE_LAUNCH: u8 = 3;
const PHASE_STATION: u8 = 4;
const PHASE_BLACKOUT: u8 = 5;
const PHASE_GUARD: u8 = 6;
const PHASE_ESCAPE: u8 = 7;
const PHASE_SETTLED: u8 = 8;

// Timings (ms)
const LOBBY_START_DELAY_MS: i64 = 5_000;
const BLACKBOX_DURATION_MS: i64 = 90_000;
const LAUNCH_DURATION_MS: i64 = 180_000;
const STATION_DURATION_MS: i64 = 300_000;
const GUARD_DURATION_MS: i64 = 60_000;
const ESCAPE_DURATION_MS: i64 = 240_000;
const SETTLE_CLOSE_DELAY_MS: i64 = 5_000;
const STATE_SYNC_INTERVAL_MS: i64 = 250;
const KEY_WAVE_INTERVAL_MS: i64 = 4_000;
const REVIVE_WINDOW_MS: i64 = 5_000;
const MARK_DURATION_MS: i64 = 20_000;
const MARK_COOLDOWN_MS: i64 = 15_000;
const MAX_KEYS: usize = 12;
const MAX_PLAYERS: usize = 5;
const WORLD_HALF_EXTENT: f32 = 80.0;
const MAX_PLAYER_SPEED_M_PER_S: f32 = 8.0;

// ─────────────────────────────────────────────────────────────────────────────
// Weapon table (index 0..6; matches client)
// ─────────────────────────────────────────────────────────────────────────────
#[derive(Clone, Copy)]
struct WeaponSpec {
    damage: i16,
    interval_ms: i64,
    mag: u32,
    reserve: u32,
    range: f32,
}

const WEAPONS: [WeaponSpec; 7] = [
    WeaponSpec { damage: 34, interval_ms: 120, mag: 30, reserve: 150, range: 60.0 }, // 0 rifle
    WeaponSpec { damage: 22, interval_ms: 75, mag: 40, reserve: 200, range: 30.0 },  // 1 smg
    WeaponSpec { damage: 8, interval_ms: 900, mag: 6, reserve: 48, range: 12.0 },    // 2 shotgun
    WeaponSpec { damage: 25, interval_ms: 250, mag: 12, reserve: 60, range: 40.0 },  // 3 pistol
    WeaponSpec { damage: 28, interval_ms: 60, mag: 200, reserve: 200, range: 50.0 }, // 4 gatling
    WeaponSpec { damage: 0, interval_ms: 800, mag: 10, reserve: 30, range: 12.0 },   // 5 taser
    WeaponSpec { damage: 15, interval_ms: 1500, mag: 1, reserve: 6, range: 20.0 },   // 6 flare
];

// ─────────────────────────────────────────────────────────────────────────────
// State types
// ─────────────────────────────────────────────────────────────────────────────
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase")]
struct PlayerState {
    nickname: String,
    class_id: i8,
    hp: i16,
    max_hp: i16,
    alive: bool,
    downed: bool,
    online: bool,
    x: f32,
    z: f32,
    rot_y: f32,
    weapon_primary: u8,
    weapon_secondary: u8,
    ammo: u32,
    reserve: u32,
    kills: u32,
    tasks_done: u32,
    revivable_until_ms: i64,
    last_shoot_ms: i64,
    mark_cd_until_ms: i64,
    last_move_seq: u64,
    last_shoot_seq: u64,
    last_task_seq: u64,
    last_submit_seq: u64,
    class_seq: u64,
    skip_seq: u64,
    switch_seq: u64,
    occupant_kind: String,
    joined_at_ms: i64,
    time_alive_ms: i64,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase")]
struct KeyState {
    id: u32,
    x: f32,
    z: f32,
    hp: i16,
    max_hp: i16,
    elite: bool,
    state: u8, // 0 idle, 1 chase, 2 attack, 3 dead (removed)
    target_id: String,
    attack_cd_ms: i64,
    wander_x: f32,
    wander_z: f32,
    mark_until_ms: i64,
    mark_by: String,
    stun_until_ms: i64,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase")]
struct Settlement {
    success: bool,
    reason: String,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase")]
struct PlayerStats {
    nickname: String,
    class_id: i8,
    kills: u32,
    tasks_done: u32,
    survived: bool,
    time_alive_ms: i64,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase")]
struct GameState {
    phase: u8,
    host_id: String,
    difficulty: u8,
    started_at_ms: i64,
    countdown_ms: i64,
    blackbox_remaining_ms: i64,
    guard_remaining_ms: i64,
    escape_countdown_ms: i64,
    escape_progress: u8,
    escape_seed: u64,
    skip_yes: u32,
    skip_no: u32,
    tasks: [bool; 5],
    blackout_step: u8,
    next_key_id: u32,
    key_wave_acc_ms: i64,
    state_sync_acc_ms: i64,
    close_countdown_ms: i64,
    settlement: Option<Settlement>,
    players: BTreeMap<String, PlayerState>,
    keys: BTreeMap<u32, KeyState>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct SelectClassIntent {
    class_id: u8,
    seq: u64,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct VoteSkipIntent {
    agree: bool,
    seq: u64,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct SetDifficultyIntent {
    difficulty: u8,
    seq: u64,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct TaskInteractIntent {
    task_id: u8,
    seq: u64,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct MinigameSubmitIntent {
    answer: i32,
    seq: u64,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct ShootIntent {
    key_id: u32,
    weapon: u8,
    seq: u64,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct MoveIntent {
    x: f32,
    z: f32,
    rot_y: f32,
    seq: u64,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct ReviveIntent {
    target_id: String,
    seq: u64,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct MarkKeyIntent {
    key_id: u32,
    seq: u64,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct SwitchWeaponIntent {
    slot: u8,
    weapon: u8,
    seq: u64,
}

// ─────────────────────────────────────────────────────────────────────────────
// Deterministic PRNG (xorshift64*) shared with the client so escape answers are
// reproducible from `escape_seed` on both sides.
// ─────────────────────────────────────────────────────────────────────────────
struct SharedRng(u64);

impl SharedRng {
    fn new(seed: u64) -> Self {
        Self(if seed == 0 { 0x9E3779B97F4A7C15 } else { seed })
    }
    fn next_u32(&mut self) -> u32 {
        let mut x = self.0;
        x ^= x >> 12;
        x ^= x << 25;
        x ^= x >> 27;
        self.0 = x;
        (x.wrapping_mul(0x2545F4914F6CDD1D) >> 32) as u32
    }
    fn range(&mut self, n: u32) -> i32 {
        (self.next_u32() % n.max(1)) as i32
    }
}

// ─────────────────────────────────────────────────────────────────────────────
// Room
// ─────────────────────────────────────────────────────────────────────────────
#[derive(Default, Serialize, Deserialize)]
pub struct GameRoom {
    state: GameState,
}

impl Room for GameRoom {
    fn on_create(&mut self, context: &mut RoomContext) {
        self.state.phase = PHASE_LOBBY;
        self.state.started_at_ms = context.unix_time_millis();
        self.state.countdown_ms = LOBBY_START_DELAY_MS;
        self.state.blackbox_remaining_ms = BLACKBOX_DURATION_MS;
        self.state.guard_remaining_ms = GUARD_DURATION_MS;
        self.state.escape_countdown_ms = ESCAPE_DURATION_MS;
        self.state.difficulty = 1;
        self.state.next_key_id = 1;
        self.state.state_sync_acc_ms = STATE_SYNC_INTERVAL_MS;

        for seat in &context.roster {
            if seat.occupant_kind == RoomOccupantKind::Human {
                if let Some(uid) = seat.user_id.as_deref() {
                    if self.state.host_id.is_empty() {
                        self.state.host_id = uid.to_string();
                    }
                }
            }
        }
        for seat in &context.roster {
            if seat.occupant_kind != RoomOccupantKind::Bot {
                continue;
            }
            let Some(bot_id) = seat.bot_id.as_deref() else {
                continue;
            };
            let uid = format!("bot:{bot_id}");
            self.state.players.insert(
                uid.clone(),
                PlayerState {
                    nickname: "AI".to_string(),
                    class_id: -1,
                    hp: 3,
                    max_hp: 3,
                    alive: true,
                    online: true,
                    occupant_kind: "bot".to_string(),
                    joined_at_ms: context.unix_time_millis(),
                    ..PlayerState::default()
                },
            );
            if self.state.host_id.is_empty() {
                self.state.host_id = uid;
            }
        }
        self.publish_state(context);
        context.log(
            "info",
            &format!(
                "room_created match_key={} roster={}",
                context.match_key,
                context.roster.len()
            ),
        );
    }

    fn on_join(&mut self, context: &mut RoomContext, client: RoomClient) {
        let now = context.unix_time_millis();
        let previous = self.state.players.get(&client.user_id).cloned().unwrap_or_default();
        let is_new = previous.joined_at_ms == 0;
        let entry = self.state.players.entry(client.user_id.clone()).or_default();
        *entry = PlayerState {
            nickname: previous.nickname,
            class_id: previous.class_id,
            hp: if previous.max_hp > 0 { previous.hp } else { 3 },
            max_hp: if previous.max_hp > 0 { previous.max_hp } else { 3 },
            alive: previous.alive || (!previous.online && previous.occupant_kind.is_empty()),
            downed: previous.downed,
            online: true,
            // New humans spawn at the outdoor launch site (matching the client layout).
            x: if is_new { 0.0 } else { previous.x },
            z: if is_new { -60.0 } else { previous.z },
            rot_y: previous.rot_y,
            weapon_primary: previous.weapon_primary,
            weapon_secondary: previous.weapon_secondary,
            ammo: previous.ammo,
            reserve: previous.reserve,
            kills: previous.kills,
            tasks_done: previous.tasks_done,
            revivable_until_ms: previous.revivable_until_ms,
            last_shoot_ms: previous.last_shoot_ms,
            mark_cd_until_ms: previous.mark_cd_until_ms,
            last_move_seq: previous.last_move_seq,
            last_shoot_seq: previous.last_shoot_seq,
            last_task_seq: previous.last_task_seq,
            last_submit_seq: previous.last_submit_seq,
            class_seq: previous.class_seq,
            skip_seq: previous.skip_seq,
            switch_seq: previous.switch_seq,
            occupant_kind: "human".to_string(),
            joined_at_ms: if is_new { now } else { previous.joined_at_ms },
            time_alive_ms: previous.time_alive_ms,
        };
        if self.state.host_id.is_empty() {
            self.state.host_id = client.user_id.clone();
        }
        self.apply_difficulty_health();
        self.publish_state(context);
        context.log("info", &format!("player_joined id={}", client.user_id));
    }

    fn on_disconnect(
        &mut self,
        context: &mut RoomContext,
        client: RoomClient,
        _reason: &str,
        _reconnect_deadline_at_millis: i64,
    ) {
        if let Some(player) = self.state.players.get_mut(&client.user_id) {
            player.online = false;
            self.publish_state(context);
        }
    }

    fn on_reconnect(&mut self, context: &mut RoomContext, client: RoomClient) {
        if self.state.players.contains_key(&client.user_id) {
            if let Some(player) = self.state.players.get_mut(&client.user_id) {
                player.online = true;
            }
            self.publish_state(context);
        } else {
            self.on_join(context, client);
        }
    }

    fn on_leave(&mut self, context: &mut RoomContext, client: RoomClient, _reason: &str) {
        if let Some(player) = self.state.players.get_mut(&client.user_id) {
            player.online = false;
        }
        if !self.state.players.values().any(|p| p.occupant_kind == "human" && p.online)
            && self.state.close_countdown_ms == 0
        {
            self.state.close_countdown_ms = SETTLE_CLOSE_DELAY_MS;
        }
        self.publish_state(context);
    }

    fn on_message(&mut self, context: &mut RoomContext, message: RoomMessage) {
        match message.message_type.as_str() {
            OP_SELECT_CLASS => self.handle_select_class(context, &message),
            OP_VOTE_SKIP => self.handle_vote_skip(context, &message),
            OP_SET_DIFFICULTY => self.handle_set_difficulty(context, &message),
            OP_TASK_INTERACT => self.handle_task_interact(context, &message),
            OP_MINIGAME_SUBMIT => self.handle_minigame_submit(context, &message),
            OP_SHOOT => self.handle_shoot(context, &message),
            OP_MOVE => self.handle_move(context, &message),
            OP_REVIVE => self.handle_revive(context, &message),
            OP_MARK_KEY => self.handle_mark_key(context, &message),
            OP_SWITCH_WEAPON => self.handle_switch_weapon(context, &message),
            _ => {}
        }
    }

    fn on_tick(&mut self, context: &mut RoomContext, delta_ms: u32) {
        let d = delta_ms as i64;

        if self.state.close_countdown_ms > 0 {
            self.state.close_countdown_ms = self.state.close_countdown_ms.saturating_sub(d);
            if self.state.close_countdown_ms <= 0 {
                context.disconnect("game_completed");
                return;
            }
            return;
        }

        let now = context.unix_time_millis();

        // Alive time + downed bleed-out.
        {
            let mut downed_deaths: Vec<String> = Vec::new();
            for (id, player) in self.state.players.iter_mut() {
                if player.alive && !player.downed {
                    player.time_alive_ms += d;
                }
                if player.downed && now > player.revivable_until_ms {
                    player.downed = false;
                    player.alive = false;
                    downed_deaths.push(id.clone());
                }
            }
            for id in downed_deaths {
                let _ = context.broadcast_json(
                    OP_PLAYER_DOWN,
                    &serde_json::json!({"userId": id, "dead": true}),
                );
            }
            if self
                .state
                .players
                .values()
                .filter(|p| p.occupant_kind == "human")
                .all(|p| !p.alive)
            {
                self.finish(context, false, "all_dead");
                return;
            }
        }

        let phase = self.state.phase;
        match phase {
            PHASE_LOBBY => self.tick_lobby(context, d),
            PHASE_BLACKBOX => self.tick_blackbox(context, d),
            PHASE_CLASS => self.tick_class(context),
            PHASE_LAUNCH => self.tick_launch(context, d),
            PHASE_STATION => self.tick_station(context, d),
            PHASE_BLACKOUT => self.tick_blackout(context, d),
            PHASE_GUARD => self.tick_guard(context, d),
            PHASE_ESCAPE => self.tick_escape(context, d),
            _ => {}
        }

        if matches!(
            self.state.phase,
            PHASE_STATION | PHASE_BLACKOUT | PHASE_GUARD | PHASE_ESCAPE
        ) {
            self.tick_keys(context, d);
        }

        self.state.state_sync_acc_ms += d;
        if self.state.state_sync_acc_ms >= STATE_SYNC_INTERVAL_MS {
            self.state.state_sync_acc_ms = 0;
            self.publish_state(context);
        }
    }

    fn on_checkpoint(
        &mut self,
        _context: &mut RoomContext,
        _reason: CheckpointReason,
    ) -> Result<RoomSnapshot, String> {
        RoomSnapshot::json(1, &self.state).map_err(|error| error.to_string())
    }

    fn on_restore(
        &mut self,
        _context: &mut RoomContext,
        snapshot: RoomSnapshot,
        _reason: ActivationReason,
    ) -> Result<(), String> {
        if snapshot.schema_version != 1 {
            return Err(format!("unsupported snapshot schema: {}", snapshot.schema_version));
        }
        self.state = snapshot.decode_json().map_err(|error| error.to_string())?;
        Ok(())
    }

    fn on_activated(&mut self, _context: &mut RoomContext, _reason: ActivationReason) {}

    fn on_dispose(&mut self, _context: &mut RoomContext, _reason: DisposeReason) {}
}

// ─────────────────────────────────────────────────────────────────────────────
// Phase ticks
// ─────────────────────────────────────────────────────────────────────────────
impl GameRoom {
    fn tick_lobby(&mut self, context: &mut RoomContext, d: i64) {
        let humans = self.human_count();
        let online = self.humans_online();
        if humans >= 1 && online >= humans && self.state.players.len() >= MAX_PLAYERS.min(self.expected_total()) {
            self.state.countdown_ms = self.state.countdown_ms.saturating_sub(d);
            if self.state.countdown_ms <= 0 {
                self.enter_phase(context, PHASE_BLACKBOX);
            }
        } else {
            self.state.countdown_ms = LOBBY_START_DELAY_MS;
        }
    }

    fn tick_blackbox(&mut self, context: &mut RoomContext, d: i64) {
        self.state.blackbox_remaining_ms = self.state.blackbox_remaining_ms.saturating_sub(d);
        if self.state.blackbox_remaining_ms <= 0 {
            self.enter_phase(context, PHASE_CLASS);
        }
    }

    fn tick_class(&mut self, context: &mut RoomContext) {
        // Bots auto-pick an unclaimed class so the game can proceed without human-only picks.
        self.auto_pick_bots();
        let all_picked = self.state.players.values().filter(|p| p.alive).all(|p| p.class_id >= 0);
        let humans = self.human_count().max(1);
        if all_picked && self.humans_online() >= humans.min(MAX_PLAYERS) {
            self.enter_phase(context, PHASE_LAUNCH);
        }
    }

    fn auto_pick_bots(&mut self) {
        let taken: Vec<i8> = self.state.players.values().filter_map(|p| {
            if p.class_id >= 0 { Some(p.class_id) } else { None }
        }).collect();
        for player in self.state.players.values_mut() {
            if player.occupant_kind != "bot" || player.class_id >= 0 {
                continue;
            }
            for c in 0..5i8 {
                if !taken.contains(&c) {
                    player.class_id = c;
                    break;
                }
            }
        }
    }

    fn tick_launch(&mut self, context: &mut RoomContext, d: i64) {
        self.state.countdown_ms = self.state.countdown_ms.saturating_sub(d);
        if self.state.countdown_ms <= 0 {
            self.enter_phase(context, PHASE_STATION);
        }
    }

    fn tick_station(&mut self, context: &mut RoomContext, d: i64) {
        self.state.countdown_ms = self.state.countdown_ms.saturating_sub(d);
        if self.state.countdown_ms <= 0 {
            self.finish(context, false, "station_timeout");
        }
    }

    fn tick_blackout(&mut self, context: &mut RoomContext, d: i64) {
        self.state.countdown_ms = self.state.countdown_ms.saturating_sub(d);
        if self.state.countdown_ms <= 0 {
            self.finish(context, false, "blackout_timeout");
        }
    }

    fn tick_guard(&mut self, context: &mut RoomContext, d: i64) {
        self.state.guard_remaining_ms = self.state.guard_remaining_ms.saturating_sub(d);
        self.state.key_wave_acc_ms += d;
        if self.state.key_wave_acc_ms >= KEY_WAVE_INTERVAL_MS {
            self.state.key_wave_acc_ms = 0;
            self.spawn_wave(context, 2);
        }
        if self.state.guard_remaining_ms <= 0 {
            self.enter_phase(context, PHASE_ESCAPE);
        }
    }

    fn tick_escape(&mut self, context: &mut RoomContext, d: i64) {
        self.state.escape_countdown_ms = self.state.escape_countdown_ms.saturating_sub(d);
        self.state.key_wave_acc_ms += d;
        if self.state.key_wave_acc_ms >= KEY_WAVE_INTERVAL_MS {
            self.state.key_wave_acc_ms = 0;
            self.spawn_wave(context, 1);
        }
        if self.state.escape_countdown_ms <= 0 {
            self.finish(context, false, "escape_timeout");
        }
    }

    fn expected_total(&self) -> usize {
        MAX_PLAYERS
    }

    fn human_count(&self) -> usize {
        self.state
            .players
            .values()
            .filter(|p| p.occupant_kind == "human")
            .count()
    }

    fn humans_online(&self) -> usize {
        self.state
            .players
            .values()
            .filter(|p| p.occupant_kind == "human" && p.online)
            .count()
    }
}

// ─────────────────────────────────────────────────────────────────────────────
// Phase transitions & settlement
// ─────────────────────────────────────────────────────────────────────────────
impl GameRoom {
    fn enter_phase(&mut self, context: &mut RoomContext, phase: u8) {
        if self.state.phase == phase {
            return;
        }
        self.state.phase = phase;
        self.state.state_sync_acc_ms = STATE_SYNC_INTERVAL_MS;
        match phase {
            PHASE_BLACKBOX => {
                self.state.blackbox_remaining_ms = BLACKBOX_DURATION_MS;
                self.state.skip_yes = 0;
                self.state.skip_no = 0;
            }
            PHASE_LAUNCH => {
                self.state.countdown_ms = LAUNCH_DURATION_MS;
                for player in self.state.players.values_mut() {
                    self.grant_starting_weapon(player);
                }
            }
            PHASE_STATION => {
                self.state.countdown_ms = STATION_DURATION_MS;
                self.state.tasks = [false; 5];
            }
            PHASE_BLACKOUT => {
                self.state.countdown_ms = 120_000;
                self.state.blackout_step = 0;
                self.spawn_key(context, false);
                self.spawn_key(context, false);
            }
            PHASE_GUARD => {
                self.state.guard_remaining_ms = GUARD_DURATION_MS;
                self.state.key_wave_acc_ms = 0;
                self.spawn_wave(context, 3);
            }
            PHASE_ESCAPE => {
                self.state.escape_countdown_ms = ESCAPE_DURATION_MS;
                self.state.escape_progress = 0;
                self.state.escape_seed = context.random_u64();
                self.state.key_wave_acc_ms = 0;
                self.spawn_wave(context, 3);
            }
            _ => {}
        }
        self.publish_state(context);
        let _ = context.broadcast_json(
            OP_PHASE,
            &serde_json::json!({ "phase": phase, "difficulty": self.state.difficulty }),
        );
        context.log("info", &format!("phase_changed phase={phase}"));
    }

    fn finish(&mut self, context: &mut RoomContext, success: bool, reason: &str) {
        if self.state.phase == PHASE_SETTLED {
            return;
        }
        self.state.phase = PHASE_SETTLED;
        self.state.settlement = Some(Settlement {
            success,
            reason: reason.to_string(),
        });
        self.state.close_countdown_ms = SETTLE_CLOSE_DELAY_MS;
        self.publish_state(context);

        let stats: BTreeMap<String, PlayerStats> = self
            .state
            .players
            .iter()
            .map(|(id, p)| {
                (
                    id.clone(),
                    PlayerStats {
                        nickname: p.nickname.clone(),
                        class_id: p.class_id,
                        kills: p.kills,
                        tasks_done: p.tasks_done,
                        survived: success && p.alive,
                        time_alive_ms: p.time_alive_ms,
                    },
                )
            })
            .collect();
        let _ = context.broadcast_json(
            OP_SETTLEMENT,
            &serde_json::json!({
                "success": success,
                "reason": reason,
                "difficulty": self.state.difficulty,
                "stats": stats,
            }),
        );
        context.log("info", &format!("settlement success={success} reason={reason}"));
    }
}

// ─────────────────────────────────────────────────────────────────────────────
// Handlers
// ─────────────────────────────────────────────────────────────────────────────
impl GameRoom {
    fn handle_select_class(&mut self, context: &mut RoomContext, message: &RoomMessage) {
        if self.state.phase != PHASE_CLASS {
            return;
        }
        let Ok(intent) = message.json::<SelectClassIntent>() else {
            return;
        };
        if intent.class_id >= 5 {
            return;
        }
        let Some(player) = self.state.players.get_mut(&message.client.user_id) else {
            return;
        };
        if !player.online || intent.seq <= player.class_seq {
            return;
        }
        player.class_seq = intent.seq;
        if self
            .state
            .players
            .values()
            .any(|p| p.class_id == intent.class_id as i8)
        {
            let _ = message.client.send_json(
                OP_ERROR,
                &serde_json::json!({"code": "CLASS_TAKEN", "classId": intent.class_id}),
            );
            return;
        }
        player.class_id = intent.class_id as i8;
        self.publish_state(context);
        let _ = context.broadcast_json(
            OP_CLASS_TAKEN,
            &serde_json::json!({"classId": intent.class_id, "userId": message.client.user_id}),
        );
    }

    fn handle_vote_skip(&mut self, context: &mut RoomContext, message: &RoomMessage) {
        if self.state.phase != PHASE_BLACKBOX {
            return;
        }
        if self.state.blackbox_remaining_ms > BLACKBOX_DURATION_MS - 10_000 {
            return;
        }
        let Ok(intent) = message.json::<VoteSkipIntent>() else {
            return;
        };
        let Some(player) = self.state.players.get_mut(&message.client.user_id) else {
            return;
        };
        if !player.online || intent.seq <= player.skip_seq {
            return;
        }
        player.skip_seq = intent.seq;
        self.state.skip_yes = 0;
        self.state.skip_no = 0;
        for p in self.state.players.values() {
            // Disconnected players and AI teammates count as "agree" (they have no vote).
            if !p.online || p.occupant_kind == "bot" {
                self.state.skip_yes += 1;
            }
        }
        if intent.agree {
            self.state.skip_yes += 1;
        } else {
            self.state.skip_no += 1;
        }
        let total = self.state.players.len() as u32;
        let _ = context.broadcast_json(
            OP_SKIP_VOTE,
            &serde_json::json!({
                "yes": self.state.skip_yes,
                "no": self.state.skip_no,
                "total": total,
            }),
        );
        if self.state.skip_yes >= total {
            self.state.skip_yes = 0;
            self.state.skip_no = 0;
            let _ = context.broadcast_json(OP_SKIP_RESULT, &serde_json::json!({"skipped": true}));
            self.enter_phase(context, PHASE_CLASS);
        }
    }

    fn handle_set_difficulty(&mut self, context: &mut RoomContext, message: &RoomMessage) {
        if self.state.phase != PHASE_LOBBY {
            return;
        }
        if message.client.user_id != self.state.host_id {
            return;
        }
        let Ok(intent) = message.json::<SetDifficultyIntent>() else {
            return;
        };
        if intent.difficulty >= 4 {
            return;
        }
        self.state.difficulty = intent.difficulty;
        self.apply_difficulty_health();
        self.publish_state(context);
    }

    fn handle_task_interact(&mut self, context: &mut RoomContext, message: &RoomMessage) {
        if self.state.phase == PHASE_BLACKOUT {
            self.handle_blackout_step(context, message);
            return;
        }
        if self.state.phase != PHASE_STATION {
            return;
        }
        let Ok(intent) = message.json::<TaskInteractIntent>() else {
            return;
        };
        if intent.task_id >= 5 {
            return;
        }
        let Some(player) = self.state.players.get_mut(&message.client.user_id) else {
            return;
        };
        if !player.online || !player.alive || player.downed || intent.seq <= player.last_task_seq {
            return;
        }
        player.last_task_seq = intent.seq;
        let idx = intent.task_id as usize;
        if self.state.tasks[idx] {
            return;
        }
        if !self.state.tasks[..idx].iter().all(|t| *t) {
            return;
        }
        self.state.tasks[idx] = true;
        player.tasks_done += 1;

        let _ = context.broadcast_json(
            OP_TASK_DONE,
            &serde_json::json!({"taskId": idx, "userId": message.client.user_id}),
        );
        if idx == 2 {
            self.spawn_key(context, false);
        }
        if self.state.tasks.iter().all(|t| *t) {
            self.enter_phase(context, PHASE_BLACKOUT);
        }
        self.publish_state(context);
    }

    /// Blackout repair: 3 switches then a fuse, in order (steps 0..3).
    fn handle_blackout_step(&mut self, context: &mut RoomContext, message: &RoomMessage) {
        let Ok(intent) = message.json::<TaskInteractIntent>() else {
            return;
        };
        if intent.task_id as usize != self.state.blackout_step as usize {
            return;
        }
        let Some(player) = self.state.players.get_mut(&message.client.user_id) else {
            return;
        };
        if !player.online || !player.alive || player.downed || intent.seq <= player.last_task_seq {
            return;
        }
        player.last_task_seq = intent.seq;
        self.state.blackout_step += 1;
        let _ = context.broadcast_json(
            OP_TASK_DONE,
            &serde_json::json!({"taskId": 100 + self.state.blackout_step, "userId": message.client.user_id}),
        );
        if self.state.blackout_step >= 4 {
            self.enter_phase(context, PHASE_GUARD);
        } else {
            self.publish_state(context);
        }
    }

    fn handle_minigame_submit(&mut self, context: &mut RoomContext, message: &RoomMessage) {
        if self.state.phase != PHASE_ESCAPE {
            return;
        }
        let Ok(intent) = message.json::<MinigameSubmitIntent>() else {
            return;
        };
        let Some(player) = self.state.players.get_mut(&message.client.user_id) else {
            return;
        };
        if !player.online || !player.alive || player.downed || intent.seq <= player.last_submit_seq {
            return;
        }
        player.last_submit_seq = intent.seq;

        let idx = self.state.escape_progress as usize;
        if idx >= 20 {
            return;
        }
        let expected = escape_answer(self.state.escape_seed, idx);
        if intent.answer != expected {
            let _ = message.client.send_json(
                OP_MINIGAME_RESULT,
                &serde_json::json!({"index": idx, "correct": false, "progress": self.state.escape_progress}),
            );
            return;
        }
        self.state.escape_progress += 1;
        let _ = context.broadcast_json(
            OP_MINIGAME_RESULT,
            &serde_json::json!({"index": idx, "correct": true, "progress": self.state.escape_progress}),
        );
        if self.state.escape_progress >= 20 {
            self.finish(context, true, "evacuated");
        } else {
            self.publish_state(context);
        }
    }

    fn handle_shoot(&mut self, context: &mut RoomContext, message: &RoomMessage) {
        if !matches!(
            self.state.phase,
            PHASE_STATION | PHASE_BLACKOUT | PHASE_GUARD | PHASE_ESCAPE
        ) {
            return;
        }
        let Ok(intent) = message.json::<ShootIntent>() else {
            return;
        };
        if intent.weapon >= 7 {
            return;
        }
        let now = context.unix_time_millis();
        let spec = WEAPONS[intent.weapon as usize];

        // Validation phase (immutable borrows).
        let mut key_hp: i16 = 0;
        let mut key_elite = false;
        {
            let Some(player) = self.state.players.get(&message.client.user_id) else {
                return;
            };
            if !player.online || !player.alive || player.downed || intent.seq <= player.last_shoot_seq {
                return;
            }
            if now < player.last_shoot_ms + spec.interval_ms || player.ammo == 0 {
                return;
            }
            let Some(key) = self.state.keys.get(&intent.key_id) else {
                return;
            };
            if key.hp <= 0 {
                return;
            }
            let dx = key.x - player.x;
            let dz = key.z - player.z;
            if (dx * dx + dz * dz).sqrt() > spec.range {
                return;
            }
            key_hp = key.hp;
            key_elite = key.elite;
        }

        // Apply phase (mutable borrows).
        let shooter_id = message.client.user_id.clone();
        {
            let player = self.state.players.get_mut(&shooter_id).expect("player checked");
            player.last_shoot_ms = now;
            player.last_shoot_seq = intent.seq;
            player.ammo = player.ammo.saturating_sub(1);
        }

        let mut total = spec.damage as i32;
        if intent.weapon == 2 {
            total *= 8;
        }
        if intent.weapon == 5 {
            if let Some(key) = self.state.keys.get_mut(&intent.key_id) {
                key.stun_until_ms = now + 2000;
            }
            let _ = context.broadcast_json(
                OP_HIT,
                &serde_json::json!({
                    "keyId": intent.key_id, "damage": 0, "hp": key_hp, "killed": false,
                    "shooterId": shooter_id, "stun": true,
                }),
            );
            return;
        }

        let mut killed = false;
        let mut new_hp = key_hp;
        if let Some(key) = self.state.keys.get_mut(&intent.key_id) {
            key.hp = (key.hp as i32 - total).max(0) as i16;
            new_hp = key.hp;
            if key.hp <= 0 {
                key.state = 3;
                killed = true;
            }
        }
        if killed {
            if let Some(player) = self.state.players.get_mut(&shooter_id) {
                player.kills += 1;
            }
            let _ = context.broadcast_json(
                OP_KEY_DIED,
                &serde_json::json!({"keyId": intent.key_id, "killerId": shooter_id, "elite": key_elite}),
            );
        }
        let _ = context.broadcast_json(
            OP_HIT,
            &serde_json::json!({
                "keyId": intent.key_id, "damage": total, "hp": new_hp, "killed": killed,
                "shooterId": shooter_id, "stun": false,
            }),
        );
        self.publish_state(context);
    }

    fn handle_move(&mut self, _context: &mut RoomContext, message: &RoomMessage) {
        let Ok(intent) = message.json::<MoveIntent>() else {
            return;
        };
        let Some(player) = self.state.players.get_mut(&message.client.user_id) else {
            return;
        };
        if !player.online || intent.seq <= player.last_move_seq {
            return;
        }
        if !intent.x.is_finite()
            || !intent.z.is_finite()
            || !intent.rot_y.is_finite()
            || intent.x.abs() > WORLD_HALF_EXTENT
            || intent.z.abs() > WORLD_HALF_EXTENT
        {
            return;
        }
        let dx = intent.x - player.x;
        let dz = intent.z - player.z;
        let max_step = MAX_PLAYER_SPEED_M_PER_S * 0.5;
        if (dx * dx + dz * dz).sqrt() > max_step {
            return;
        }
        player.last_move_seq = intent.seq;
        player.x = intent.x;
        player.z = intent.z;
        player.rot_y = intent.rot_y;
    }

    fn handle_revive(&mut self, context: &mut RoomContext, message: &RoomMessage) {
        let Ok(intent) = message.json::<ReviveIntent>() else {
            return;
        };
        let now = context.unix_time_millis();
        let Some(reviver) = self.state.players.get(&message.client.user_id) else {
            return;
        };
        if !reviver.online || !reviver.alive || reviver.downed {
            return;
        }
        let Some(target) = self.state.players.get_mut(&intent.target_id) else {
            return;
        };
        if !target.downed || target.alive || now > target.revivable_until_ms {
            return;
        }
        target.downed = false;
        target.alive = true;
        target.hp = (target.max_hp / 2).max(1);
        target.revivable_until_ms = 0;
        let _ = context.broadcast_json(
            OP_PLAYER_REVIVED,
            &serde_json::json!({"userId": intent.target_id}),
        );
        self.publish_state(context);
    }

    fn handle_mark_key(&mut self, context: &mut RoomContext, message: &RoomMessage) {
        let Ok(intent) = message.json::<MarkKeyIntent>() else {
            return;
        };
        let now = context.unix_time_millis();
        let Some(player) = self.state.players.get_mut(&message.client.user_id) else {
            return;
        };
        if !player.online || !player.alive || player.downed || player.class_id != 4 {
            return;
        }
        if now < player.mark_cd_until_ms {
            return;
        }
        let Some(key) = self.state.keys.get_mut(&intent.key_id) else {
            return;
        };
        if key.hp <= 0 {
            return;
        }
        player.mark_cd_until_ms = now + MARK_COOLDOWN_MS;
        key.mark_until_ms = now + MARK_DURATION_MS;
        key.mark_by = message.client.user_id.clone();
        self.publish_state(context);
    }

    fn handle_switch_weapon(&mut self, _context: &mut RoomContext, message: &RoomMessage) {
        let Ok(intent) = message.json::<SwitchWeaponIntent>() else {
            return;
        };
        if intent.weapon >= 7 || intent.slot > 1 {
            return;
        }
        let Some(player) = self.state.players.get_mut(&message.client.user_id) else {
            return;
        };
        if !player.online || intent.seq <= player.switch_seq {
            return;
        }
        player.switch_seq = intent.seq;
        let spec = WEAPONS[intent.weapon as usize];
        if intent.slot == 0 {
            player.weapon_primary = intent.weapon;
        } else {
            player.weapon_secondary = intent.weapon;
        }
        player.ammo = spec.mag;
        player.reserve = (spec.reserve as f32 * self.ammo_multiplier()) as u32;
        self.publish_state(context);
    }
}

// ─────────────────────────────────────────────────────────────────────────────
// Difficulty & weapons
// ─────────────────────────────────────────────────────────────────────────────
impl GameRoom {
    fn apply_difficulty_health(&mut self) {
        for player in self.state.players.values_mut() {
            player.max_hp = match self.state.difficulty {
                0 => 5,
                1 | 2 => 3,
                _ => 2,
            };
            if player.alive && !player.downed {
                player.hp = player.max_hp;
            }
        }
    }

    fn ammo_multiplier(&self) -> f32 {
        match self.state.difficulty {
            0 => 1.5,
            2 => 0.7,
            3 => 0.5,
            _ => 1.0,
        }
    }

    fn key_speed(&self) -> f32 {
        match self.state.difficulty {
            0 => 2.0,
            1 => 3.0,
            2 => 4.2,
            _ => 5.5,
        }
    }

    fn key_hp(&self, elite: bool) -> i16 {
        if elite {
            300
        } else {
            (100.0
                * match self.state.difficulty {
                    0 => 0.6,
                    3 => 1.4,
                    _ => 1.0,
                }) as i16
        }
    }

    fn grant_starting_weapon(&mut self, player: &mut PlayerState) {
        let primary = match player.class_id {
            0 => 0u8,
            1 => 3u8,
            2 => 2u8,
            3 => 1u8,
            4 => 3u8,
            _ => 3u8,
        };
        player.weapon_primary = primary;
        player.weapon_secondary = 3;
        let spec = WEAPONS[primary as usize];
        player.ammo = spec.mag;
        player.reserve = (spec.reserve as f32 * self.ammo_multiplier()) as u32;
    }
}

// ─────────────────────────────────────────────────────────────────────────────
// Key simulation & spawning
// ─────────────────────────────────────────────────────────────────────────────
impl GameRoom {
    fn spawn_key(&mut self, context: &mut RoomContext, elite: bool) {
        if self.state.keys.len() >= MAX_KEYS {
            return;
        }
        let id = self.state.next_key_id;
        self.state.next_key_id = self.state.next_key_id.wrapping_add(1).max(1);
        let (x, z) = self.random_vent(context);
        let max_hp = self.key_hp(elite);
        self.state.keys.insert(
            id,
            KeyState {
                id,
                x,
                z,
                hp: max_hp,
                max_hp,
                elite,
                state: 0,
                wander_x: x,
                wander_z: z,
                ..KeyState::default()
            },
        );
        let _ = context.broadcast_json(
            OP_KEY_SPAWNED,
            &serde_json::json!({"keyId": id, "elite": elite, "x": x, "z": z}),
        );
    }

    fn spawn_wave(&mut self, context: &mut RoomContext, count: usize) {
        let room = MAX_KEYS.saturating_sub(self.state.keys.len());
        let n = count.min(room);
        for i in 0..n {
            self.spawn_key(context, i == 0 && self.state.difficulty >= 2);
        }
    }

    fn random_vent(&mut self, context: &mut RoomContext) -> (f32, f32) {
        let r = context.random_u64();
        let angle = (r % 360) as f32 * 0.0174533;
        let radius = 20.0 + ((r >> 8) % 40) as f32;
        (radius * angle.cos(), radius * angle.sin())
    }

    fn tick_keys(&mut self, context: &mut RoomContext, d: i64) {
        let now = context.unix_time_millis();
        let speed = self.key_speed();
        let dt = d as f32 / 1000.0;

        let mut dead: Vec<u32> = Vec::new();
        let mut attacks: Vec<(String, i16)> = Vec::new();

        {
            let keys = &mut self.state.keys;
            let players = &self.state.players;
            for (id, key) in keys.iter_mut() {
                if key.hp <= 0 {
                    dead.push(*id);
                    continue;
                }
                if key.stun_until_ms > now {
                    continue;
                }
                let mut best: Option<(String, f32, f32, f32)> = None;
                for (pid, p) in players.iter() {
                    if !p.online || !p.alive || p.downed {
                        continue;
                    }
                    let dx = p.x - key.x;
                    let dz = p.z - key.z;
                    let dist = (dx * dx + dz * dz).sqrt();
                    if best.as_ref().map_or(true, |b| dist < b.3) {
                        best = Some((pid.clone(), p.x, p.z, dist));
                    }
                }
                match best {
                    Some((pid, tx, tz, dist)) => {
                        key.target_id = pid;
                        key.state = 1;
                        if dist > 1.4 {
                            let dx = tx - key.x;
                            let dz = tz - key.z;
                            let len = (dx * dx + dz * dz).sqrt().max(0.0001);
                            key.x += dx / len * speed * dt;
                            key.z += dz / len * speed * dt;
                        } else {
                            key.state = 2;
                            if now >= key.attack_cd_ms {
                                key.attack_cd_ms = now + 1000;
                                attacks.push((key.target_id.clone(), if key.elite { 2 } else { 1 }));
                            }
                        }
                    }
                    None => {
                        key.state = 0;
                        let close = (key.wander_x - key.x).abs() < 0.5
                            && (key.wander_z - key.z).abs() < 0.5;
                        if close {
                            key.wander_x = (key.x + ((context.random_u64() % 30) as f32 - 15.0))
                                .clamp(-WORLD_HALF_EXTENT, WORLD_HALF_EXTENT);
                            key.wander_z = (key.z + ((context.random_u64() % 30) as f32 - 15.0))
                                .clamp(-WORLD_HALF_EXTENT, WORLD_HALF_EXTENT);
                        }
                        let dx = key.wander_x - key.x;
                        let dz = key.wander_z - key.z;
                        let len = (dx * dx + dz * dz).sqrt().max(0.0001);
                        key.x += dx / len * speed * 0.5 * dt;
                        key.z += dz / len * speed * 0.5 * dt;
                    }
                }
                key.x = key.x.clamp(-WORLD_HALF_EXTENT, WORLD_HALF_EXTENT);
                key.z = key.z.clamp(-WORLD_HALF_EXTENT, WORLD_HALF_EXTENT);
            }
        }

        for id in dead {
            self.state.keys.remove(&id);
        }
        for (target_id, dmg) in attacks {
            self.apply_damage(context, &target_id, dmg);
        }
    }

    fn apply_damage(&mut self, context: &mut RoomContext, target_id: &str, dmg: i16) {
        let now = context.unix_time_millis();
        {
            let Some(player) = self.state.players.get_mut(target_id) else {
                return;
            };
            if !player.alive || player.downed {
                return;
            }
            player.hp = (player.hp - dmg).max(0);
            if player.hp <= 0 {
                player.downed = true;
                player.revivable_until_ms = now + REVIVE_WINDOW_MS;
                let _ = context.broadcast_json(
                    OP_PLAYER_DOWN,
                    &serde_json::json!({"userId": target_id, "revivableMs": REVIVE_WINDOW_MS}),
                );
            }
        }
        self.publish_state(context);
    }
}

// ─────────────────────────────────────────────────────────────────────────────
// Output helpers
// ─────────────────────────────────────────────────────────────────────────────
impl GameRoom {
    fn publish_state(&mut self, context: &mut RoomContext) {
        let _ = context.set_state(&self.state);
    }
}

// ─────────────────────────────────────────────────────────────────────────────
// Escape answers (deterministic, shared with client)
// ─────────────────────────────────────────────────────────────────────────────
fn escape_answer(seed: u64, index: usize) -> i32 {
    let mut rng = SharedRng::new(seed);
    for _ in 0..index {
        let _ = rng.next_u32();
    }
    let ranges: [u32; 20] = [
        36, 100, 4, 4, 8, 5, 100, 8, 100, 100, 8, 100, 5, 5, 4, 100, 8, 4, 4, 9999,
    ];
    let range = ranges[index.min(ranges.len() - 1)];
    if index == 19 {
        let mut v: i32 = 0;
        for _ in 0..12 {
            v = v.wrapping_mul(10).wrapping_add(rng.range(10));
        }
        return v.abs();
    }
    rng.range(range)
}

#[cfg(not(feature = "local-mock"))]
cysj_room_sdk::export_room!(GameRoom);
