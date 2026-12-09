//! Local matchKey table read from the project's builda.online.json, using the deploy tool's defaults.
use std::{collections::BTreeMap, path::Path, sync::Arc};

use serde_json::Value;

const MAX_ROOM_CAPACITY: u16 = 50;
const DEFAULT_MAX_MATCH_SECONDS: u32 = 30 * 60;

/// One RankPool window stage: from `wait_seconds` of the oldest wait, scores may differ by `max_score_diff`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct RankStage {
    pub(crate) wait_seconds: u32,
    pub(crate) max_score_diff: u64,
}

/// Bot fill policy frozen per matchKey.
#[derive(Debug, Clone, Copy, PartialEq)]
pub(crate) struct BotPolicy {
    pub(crate) enabled: bool,
    pub(crate) default_fill_after_seconds: Option<u32>,
    pub(crate) minimum_human_players: u16,
    pub(crate) maximum_bot_ratio: f64,
}

impl BotPolicy {
    const DISABLED: Self = Self { enabled: false, default_fill_after_seconds: None, minimum_human_players: 1, maximum_bot_ratio: 0.0 };
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum MatchMode {
    Room,
    Pool,
    RankPool,
}

impl MatchMode {
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::Room => "room",
            Self::Pool => "pool",
            Self::RankPool => "rank_pool",
        }
    }

    pub(crate) fn parse(value: &str) -> Option<Self> {
        match value {
            "room" => Some(Self::Room),
            "pool" => Some(Self::Pool),
            "rank_pool" => Some(Self::RankPool),
            _ => None,
        }
    }
}

#[derive(Debug, Clone)]
pub(crate) struct Faction { pub(crate) id: String, pub(crate) size: u16 }

/// The frozen local view of one matchKey; only fields the local Room directory uses are kept.
#[derive(Debug)]
pub(crate) struct MatchPolicy {
    pub(crate) match_key: String,
    pub(crate) mode: MatchMode,
    pub(crate) factions: Vec<Faction>,
    pub(crate) team_count: u16,
    pub(crate) team_size: u16,
    pub(crate) capacity: u16,
    pub(crate) public_matchmaking: bool,
    pub(crate) create_public_room: bool,
    pub(crate) private_rooms_enabled: bool,
    pub(crate) legacy: bool,
    pub(crate) max_match_seconds: u32,
    pub(crate) confirm_timeout_seconds: Option<u32>,
    pub(crate) max_score_diff: Option<u64>,
    pub(crate) expansion_stages: Vec<RankStage>,
    pub(crate) bot_policy: BotPolicy,
}

impl MatchPolicy {
    /// The RankPool score window in effect after the oldest candidate has waited this long.
    pub(crate) fn rank_score_diff_at(&self, waited_millis: u64) -> u64 {
        self.expansion_stages
            .iter()
            .rev()
            .find(|stage| u64::from(stage.wait_seconds) * 1_000 <= waited_millis)
            .map(|stage| stage.max_score_diff)
            .or(self.max_score_diff)
            .unwrap_or(0)
    }
}

/// All matchKeys of the local game. Without a project config every key maps to one Scenario-derived policy.
pub(crate) struct Matching {
    pub(crate) strict: bool,
    pub(crate) tick_rate: u16,
    pub(crate) policies: BTreeMap<String, Arc<MatchPolicy>>,
}

impl Matching {
    /// Keep the historical single-policy behavior when no project config is given.
    pub(crate) fn legacy(match_key: &str, max_players: u16, tick_rate: u16) -> Self {
        let policy = Arc::new(MatchPolicy {
            match_key: match_key.to_string(),
            mode: MatchMode::Room,
            factions: Vec::new(),
            team_count: 1,
            team_size: max_players,
            capacity: max_players,
            public_matchmaking: true,
            create_public_room: true,
            private_rooms_enabled: true,
            legacy: true,
            max_match_seconds: DEFAULT_MAX_MATCH_SECONDS,
            confirm_timeout_seconds: None,
            max_score_diff: None,
            expansion_stages: Vec::new(),
            bot_policy: BotPolicy::DISABLED,
        });
        Self { strict: false, tick_rate, policies: BTreeMap::from([(match_key.to_string(), policy)]) }
    }

    /// Read builda.online.json and validate it with the same rules the deploy tool applies.
    pub(crate) fn load(path: &Path, fallback_tick_rate: u16) -> Result<Self, String> {
        let text = std::fs::read(path).map_err(|error| format!("Unable to read online config {}: {error}", path.display()))?;
        let value: Value = serde_json::from_slice(&text).map_err(|error| format!("Unable to read online config {}: {error}", path.display()))?;
        let raw = value
            .get("matchKeys")
            .and_then(Value::as_object)
            .filter(|keys| !keys.is_empty() && keys.len() <= 64)
            .ok_or("builda.online.json matchKeys must be an object with 1 to 64 entries")?;
        let tick_rate = match value.get("tickRate") {
            None => fallback_tick_rate,
            Some(rate) => rate
                .as_u64()
                .filter(|rate| (1..=240).contains(rate))
                .ok_or("builda.online.json tickRate must be from 1 to 240")? as u16,
        };
        let mut policies = BTreeMap::new();
        for (match_key, entry) in raw {
            if entry.get("factions").is_some() && value.get("schemaVersion").and_then(Value::as_u64) != Some(4) {
                return Err("Factions require schemaVersion 4".into());
            }
            policies.insert(match_key.clone(), Arc::new(parse_policy(match_key, entry)?));
        }
        Ok(Self { strict: true, tick_rate, policies })
    }

    /// Resolve a requested matchKey; the legacy table accepts any key.
    pub(crate) fn resolve(&self, match_key: &str) -> Option<Arc<MatchPolicy>> {
        if self.strict {
            self.policies.get(match_key).cloned()
        } else {
            self.policies.values().next().cloned()
        }
    }
}

fn valid_token(value: &str) -> bool {
    !value.is_empty() && value.len() <= 64 && value.bytes().all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'.' | b'_' | b'-'))
}

fn positive(entry: &serde_json::Map<String, Value>, name: &str, match_key: &str) -> Result<u16, String> {
    entry
        .get(name)
        .and_then(Value::as_u64)
        .filter(|value| *value >= 1 && *value <= u64::from(u16::MAX))
        .map(|value| value as u16)
        .ok_or_else(|| format!("matchKeys.{match_key}.{name} must be a positive integer"))
}

fn boolean(entry: &serde_json::Map<String, Value>, name: &str, fallback: bool, match_key: &str) -> Result<bool, String> {
    match entry.get(name) {
        None => Ok(fallback),
        Some(Value::Bool(value)) => Ok(*value),
        Some(_) => Err(format!("matchKeys.{match_key}.{name} must be a boolean")),
    }
}

fn integer(entry: &serde_json::Map<String, Value>, name: &str, fallback: i64, label: &str) -> Result<i64, String> {
    match entry.get(name) {
        None | Some(Value::Null) => Ok(fallback),
        Some(value) => value.as_i64().filter(|_| value.is_i64() || value.is_u64()).ok_or_else(|| format!("{label}.{name} must be an integer")),
    }
}

/// RankPool window stages: explicit stages or the deploy tool's bounded three-stage default.
fn rank_stages(entry: &serde_json::Map<String, Value>, mode: MatchMode, max_score_diff: u64, max_match_seconds: u32, label: &str) -> Result<Vec<RankStage>, String> {
    let value = entry.get("expansionStages").filter(|value| !value.is_null());
    if mode != MatchMode::RankPool {
        if value.is_some_and(|value| value.as_array().is_none_or(|items| !items.is_empty())) {
            return Err(format!("{label}: only rank_pool may configure expansionStages"));
        }
        return Ok(Vec::new());
    }
    let Some(value) = value else {
        let mut stages = vec![(0_u32, (max_score_diff / 4).max(1))];
        if max_match_seconds > 2 && max_score_diff > stages[0].1 + 1 {
            let previous = stages[0].1;
            stages.push(((max_match_seconds / 3).max(1), (previous + 1).max(max_score_diff / 2)));
        }
        let final_wait = max_match_seconds * 2 / 3;
        let last = *stages.last().expect("one stage");
        if max_score_diff > last.1 && final_wait > last.0 {
            stages.push((final_wait, max_score_diff));
        } else if max_score_diff != last.1 {
            let index = stages.len() - 1;
            stages[index] = (last.0, max_score_diff);
        }
        return Ok(stages.into_iter().map(|(wait_seconds, max_score_diff)| RankStage { wait_seconds, max_score_diff }).collect());
    };
    let items = value.as_array().filter(|items| !items.is_empty() && items.len() <= 16).ok_or_else(|| format!("{label}.expansionStages must be an array with 1 to 16 entries"))?;
    let mut stages = Vec::new();
    for (index, item) in items.iter().enumerate() {
        let item = item.as_object().ok_or_else(|| format!("{label}.expansionStages[{index}] must be an object"))?;
        let wait_seconds = integer(item, "waitSeconds", -1, label)?;
        let score_diff = integer(item, "maxScoreDiff", -1, label)?;
        if wait_seconds < 0 || score_diff <= 0 || wait_seconds > i64::from(u32::MAX) {
            return Err(format!("{label}.expansionStages[{index}] needs waitSeconds >= 0 and a positive maxScoreDiff"));
        }
        stages.push(RankStage { wait_seconds: wait_seconds as u32, max_score_diff: score_diff as u64 });
    }
    if stages[0].wait_seconds != 0 {
        return Err(format!("{label}: the first expansion-stage waitSeconds must be 0"));
    }
    if stages.windows(2).any(|pair| pair[0].wait_seconds >= pair[1].wait_seconds || pair[0].max_score_diff >= pair[1].max_score_diff) {
        return Err(format!("{label}: expansion stage waitSeconds and maxScoreDiff must be strictly increasing"));
    }
    let last = stages[stages.len() - 1];
    if last.max_score_diff != max_score_diff {
        return Err(format!("{label}: the final expansion stage must reach maxScoreDiff"));
    }
    if last.wait_seconds >= max_match_seconds {
        return Err(format!("{label}: expansion stages must complete before maxMatchSeconds"));
    }
    Ok(stages)
}

/// Bot fill policy with the deploy tool's validation.
fn bot_policy(value: Option<&Value>, capacity: u16, label: &str) -> Result<BotPolicy, String> {
    let Some(value) = value.filter(|value| !value.is_null()) else { return Ok(BotPolicy::DISABLED) };
    let entry = value.as_object().ok_or_else(|| format!("{label}.botPolicy must be an object"))?;
    let bot_label = format!("{label}.botPolicy");
    let enabled = match entry.get("enabled") {
        None => false,
        Some(Value::Bool(value)) => *value,
        Some(_) => return Err(format!("{bot_label}.enabled must be a boolean")),
    };
    let default_fill = match entry.get("defaultFillAfterSeconds") {
        None | Some(Value::Null) => None,
        Some(value) => Some(value.as_u64().filter(|value| *value <= u64::from(u32::MAX)).ok_or_else(|| format!("{bot_label}.defaultFillAfterSeconds must be a non-negative integer or null"))? as u32),
    };
    let minimum_fill = integer(entry, "minimumFillAfterSeconds", 0, &bot_label)?;
    let maximum_fill = integer(entry, "maximumFillAfterSeconds", 0, &bot_label)?;
    let minimum_humans = integer(entry, "minimumHumanPlayers", 1, &bot_label)?;
    let maximum_ratio = match entry.get("maximumBotRatio") {
        None => 0.0,
        Some(Value::Number(value)) => value.as_f64().unwrap_or(f64::NAN),
        Some(_) => return Err(format!("{bot_label}.maximumBotRatio must be a number")),
    };
    if enabled {
        let Some(default_fill) = default_fill else {
            return Err(format!("{bot_label}.defaultFillAfterSeconds is required when botPolicy.enabled is true"));
        };
        if minimum_fill < 0 || minimum_fill > maximum_fill || i64::from(default_fill) < minimum_fill || i64::from(default_fill) > maximum_fill {
            return Err(format!("{bot_label} fill-delay range is invalid"));
        }
        if minimum_humans <= 0 || minimum_humans >= i64::from(capacity) {
            return Err(format!("{bot_label}.minimumHumanPlayers exceeds Room capacity"));
        }
        if !(1.0 / f64::from(capacity) <= maximum_ratio && maximum_ratio < 1.0) {
            return Err(format!("{bot_label}.maximumBotRatio must allow at least one bot and be less than 1"));
        }
    } else if default_fill.is_some() {
        return Err(format!("{bot_label}.defaultFillAfterSeconds cannot be set when botPolicy is disabled"));
    }
    Ok(BotPolicy {
        enabled,
        default_fill_after_seconds: default_fill,
        minimum_human_players: minimum_humans.clamp(1, i64::from(u16::MAX)) as u16,
        maximum_bot_ratio: maximum_ratio,
    })
}

fn parse_policy(match_key: &str, entry: &Value) -> Result<MatchPolicy, String> {
    if !valid_token(match_key) {
        return Err(format!("Invalid matchKey: {match_key}"));
    }
    let entry = entry.as_object().ok_or_else(|| format!("matchKeys.{match_key} must be an object"))?;
    let mode = entry
        .get("mode")
        .and_then(Value::as_str)
        .and_then(MatchMode::parse)
        .ok_or_else(|| format!("matchKeys.{match_key}.mode must be room, pool, or rank_pool"))?;
    let mut factions = Vec::new();
    if let Some(raw) = entry.get("factions") {
        if entry.contains_key("teamCount") || entry.contains_key("teamSize") || mode == MatchMode::Room
            || entry.get("privateRoomsEnabled") == Some(&Value::Bool(true))
            || entry.get("lobbyPolicy").and_then(|value| value.get("enabled")) == Some(&Value::Bool(true)) {
            return Err("Factions require public Pool or RankPool without legacy dimensions, Lobby or private Rooms".into());
        }
        // Omitted means same_faction, matching the publishing tool's default for solo-only layouts.
        if !matches!(entry.get("partyFactionPolicy").map(Value::as_str), None | Some(Some("same_faction" | "mixed"))) {
            return Err("partyFactionPolicy must be same_faction or mixed".into());
        }
        let values = raw.as_array().filter(|values| !values.is_empty() && values.len() <= 50).ok_or("factions must contain 1 to 50 entries")?;
        for value in values {
            let value = value.as_object().filter(|value| value.len() == 2 && value.contains_key("id") && value.contains_key("size")).ok_or("Faction needs only id and size")?;
            let id = value.get("id").and_then(Value::as_str).ok_or("Faction ID must be a string")?;
            if id.is_empty() || id.len() > 64 || !id.bytes().all(|byte| byte.is_ascii_alphanumeric() || byte == b'_' || byte == b'-') || factions.iter().any(|faction: &Faction| faction.id == id) {
                return Err("Invalid or duplicate faction ID".into());
            }
            factions.push(Faction { id: id.into(), size: positive(value, "size", match_key)? });
        }
    } else if entry.contains_key("partyFactionPolicy") { return Err("partyFactionPolicy requires factions".into()); }
    let team_count = if factions.is_empty() { positive(entry, "teamCount", match_key)? } else { 0 };
    let team_size = if factions.is_empty() { positive(entry, "teamSize", match_key)? } else { 0 };
    let capacity = if factions.is_empty() { u32::from(team_count) * u32::from(team_size) } else { factions.iter().map(|faction| u32::from(faction.size)).sum() };
    if capacity > u32::from(MAX_ROOM_CAPACITY) {
        return Err(format!("matchKeys.{match_key} Room capacity must not exceed {MAX_ROOM_CAPACITY} players"));
    }
    let public_matchmaking = boolean(entry, "publicMatchmaking", true, match_key)?;
    let create_public_room = boolean(entry, "createPublicRoom", mode == MatchMode::Room, match_key)?;
    let private_rooms_enabled = boolean(entry, "privateRoomsEnabled", false, match_key)?;
    if mode != MatchMode::Room && create_public_room {
        return Err(format!("matchKeys.{match_key}: only room mode may create public Rooms"));
    }
    if create_public_room && !public_matchmaking {
        return Err(format!("matchKeys.{match_key}: createPublicRoom requires publicMatchmaking"));
    }
    if mode != MatchMode::Room && !public_matchmaking {
        return Err(format!("matchKeys.{match_key}: pool and rank_pool require publicMatchmaking"));
    }
    let label = format!("matchKeys.{match_key}");
    let max_score_diff = match entry.get("maxScoreDiff") {
        None | Some(Value::Null) => None,
        Some(value) => Some(value.as_u64().ok_or_else(|| format!("{label}.maxScoreDiff must be a non-negative integer"))?),
    };
    if mode == MatchMode::RankPool && max_score_diff.unwrap_or(0) == 0 {
        return Err(format!("{label}: rank_pool requires a positive integer maxScoreDiff"));
    }
    if mode != MatchMode::RankPool && max_score_diff.is_some() {
        return Err(format!("{label}: only rank_pool may configure maxScoreDiff"));
    }
    let max_match_seconds = integer(entry, "maxMatchSeconds", i64::from(DEFAULT_MAX_MATCH_SECONDS), &label)?;
    if !(1..=86_400).contains(&max_match_seconds) {
        return Err(format!("{label}.maxMatchSeconds must be between 1 and 86400"));
    }
    let max_match_seconds = max_match_seconds as u32;
    let expansion_stages = rank_stages(entry, mode, max_score_diff.unwrap_or(0), max_match_seconds, &label)?;
    let confirm_timeout_seconds = if mode == MatchMode::Room {
        if entry.get("confirmTimeoutSeconds").is_some_and(|value| !value.is_null()) {
            return Err(format!("{label}: room mode has no Confirm phase and cannot configure confirmTimeoutSeconds"));
        }
        None
    } else {
        let value = integer(entry, "confirmTimeoutSeconds", 30, &label)?;
        if !(1..=60).contains(&value) {
            return Err(format!("{label}: pool and rank_pool confirmTimeoutSeconds must be between 1 and 60"));
        }
        Some(value as u32)
    };
    Ok(MatchPolicy {
        match_key: match_key.to_string(),
        mode,
        factions,
        team_count,
        team_size,
        capacity: capacity as u16,
        public_matchmaking,
        create_public_room,
        private_rooms_enabled,
        legacy: false,
        max_match_seconds,
        confirm_timeout_seconds,
        max_score_diff,
        expansion_stages,
        bot_policy: bot_policy(entry.get("botPolicy"), capacity as u16, &label)?,
    })
}
