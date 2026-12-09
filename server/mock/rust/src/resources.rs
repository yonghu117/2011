use std::{collections::HashMap, sync::OnceLock};
use serde_json::{Value, json};

pub fn limit(group: &str, name: &str) -> usize {
    static LIMITS: OnceLock<Value> = OnceLock::new();
    let limits = LIMITS.get_or_init(|| serde_json::from_str(include_str!(concat!(env!("OUT_DIR"), "/resource-limits.json"))).expect("Invalid resource contract"));
    limits[group][name].as_u64().expect("Missing resource contract field") as usize
}

#[derive(Clone, Debug)]
pub struct Violation {
    pub code: &'static str,
    pub resource: &'static str,
    pub used: usize,
    pub limit: usize,
}

#[derive(Default)]
pub struct HostBudget {
    pub warnings: Vec<Violation>,
    commands: usize,
    bytes: usize,
    window_bytes: usize,
    window_start: u64,
}

impl HostBudget {
    pub fn warn(&mut self, warning: Violation) {
        if let Some(old) = self.warnings.iter_mut().find(|old| old.resource == warning.resource) { old.used = old.used.max(warning.used); }
        else if self.warnings.len() < 16 { self.warnings.push(warning); }
    }
    pub fn begin(&mut self) { self.commands = 0; self.bytes = 0; }
    pub fn charge(&mut self, bytes: usize, now: u64) -> bool {
        if now.saturating_sub(self.window_start) >= 1000 {
            self.window_start = now; self.window_bytes = 0;
        }
        for (code, resource, used, cap) in [
            ("ROOM_RESOURCE_BUDGET_EXCEEDED", "host_output_per_callback", self.bytes.saturating_add(bytes), limit("room_runtime", "host_output_bytes_per_callback")),
            ("ROOM_RESOURCE_BUDGET_EXCEEDED", "host_output_per_second", self.window_bytes.saturating_add(bytes), limit("room_runtime", "host_output_bytes_per_second") * 5 / 4),
            ("ROOM_COMMAND_LIMIT_EXCEEDED", "host_commands_per_callback", self.commands + 1, limit("room_runtime", "host_commands_per_callback")),
        ] {
            if used > cap { self.warn(Violation { code, resource, used, limit: cap }); }
        }
        self.commands += 1; self.bytes += bytes; self.window_bytes += bytes; true
    }
}

pub fn check_snapshot(schema: u32, bytes: usize) -> Result<(), Violation> {
    if schema == 0 || schema as usize > limit("configuration", "snapshot_schema_version") { return Err(Violation { code: "ROOM_STATE_INVALID", resource: "checkpoint_schema", used: schema as usize, limit: limit("configuration", "snapshot_schema_version") }); }
    let cap = limit("room_runtime", "checkpoint_bytes");
    if bytes > cap { return Err(Violation { code: "ROOM_RESOURCE_BUDGET_EXCEEDED", resource: "checkpoint_bytes", used: bytes, limit: cap }); }
    Ok(())
}

struct Window { buckets: [usize; 51], index: usize, start: u64, last: u64 }
impl Window {
    fn new(now: u64) -> Self { Self { buckets: [0; 51], index: 0, start: now, last: now } }
    fn check(&mut self, now: u64, bytes: usize, rate: usize) -> Option<(usize, usize, usize)> {
        self.last = now;
        let elapsed = now.saturating_sub(self.start);
        if elapsed >= 5100 { self.buckets = [0; 51]; self.index = 0; self.start = now; }
        else {
            let steps = elapsed / 100;
            for _ in 0..steps { self.index = (self.index + 1) % 51; self.buckets[self.index] = 0; }
            self.start += steps * 100;
        }
        let short: usize = (0..11).map(|i| self.buckets[(self.index + 51 - i) % 51]).sum();
        let long: usize = self.buckets.iter().sum();
        if short.saturating_add(bytes) > rate * 2 { Some((short, rate * 2, 1000)) }
        else if long.saturating_add(bytes) > rate * 5 { Some((long, rate * 5, 5000)) } else { None }
    }
    fn add(&mut self, bytes: usize) { self.buckets[self.index] += bytes; }
}

#[derive(Default)]
pub struct TrafficBudget {
    windows: HashMap<(Option<String>, &'static str), Window>,
    notices: HashMap<(Option<String>, &'static str), u64>,
}
impl TrafficBudget {
    pub fn egress(&mut self, recipients: &[(String, usize)], active: usize, max: usize, now: u64) -> Vec<Option<Value>> {
        self.windows.retain(|_, w| now.saturating_sub(w.last) <= 6000);
        let rate = limit("room_network", "downstream_bytes_per_second") * 5 / 4; let effective = (active + 1).min(max).max(1);
        let total = recipients.iter().map(|(_, bytes)| bytes).sum();
        let room = self.windows.entry((None, "downstream")).or_insert_with(|| Window::new(now));
        let room_failure = room.check(now, total, rate * effective);
        room.add(total);
        recipients.iter().map(|(user, bytes)| {
            let personal = self.windows.entry((Some(user.clone()), "downstream")).or_insert_with(|| Window::new(now));
            let user_failure = personal.check(now, *bytes, rate);
            personal.add(*bytes);
            user_failure.or(room_failure).map(|(used, cap, window)| self.notice(if user_failure.is_some() { Some(user.clone()) } else { None }, if user_failure.is_some() { *bytes } else { total }, used, cap, window, effective, now))
        }).collect()
    }
    fn notice(&mut self, user: Option<String>, bytes: usize, used: usize, cap: usize, window: usize, effective: usize, now: u64) -> Value {
        let key = (user.clone(), "downstream");
        let notify = self.notices.get(&key).is_none_or(|last| now.saturating_sub(*last) >= 1000);
        if notify { self.notices.insert(key, now); }
        json!({"error_code":"ROOM_BANDWIDTH_LIMIT_EXCEEDED", "scope":if user.is_some() {"user"} else {"room"}, "direction":"downstream", "action":"warning", "observed_bytes":used, "attempted_bytes":bytes, "limit_bytes":cap, "window_millis":window, "effective_users":effective, "limit_bytes_per_second":cap / (window / 1000), "notify":notify})
    }
    pub fn check(&mut self, user: &str, direction: &'static str, bytes: usize, active: usize, max: usize, now: u64) -> Option<Value> {
        self.windows.retain(|_, w| now.saturating_sub(w.last) <= 6000);
        self.notices.retain(|_, last| now.saturating_sub(*last) < 6000);
        let rate = if direction == "upstream" { limit("room_network", "upstream_bytes_per_second") * 5 / 4 } else { limit("room_network", "downstream_bytes_per_second") * 5 / 4 };
        let effective = (active + 1).min(max).max(1);
        let user_key = (Some(user.to_string()), direction);
        let room_key = (None, direction);
        let user_failure = self.windows.entry(user_key.clone()).or_insert_with(|| Window::new(now)).check(now, bytes, rate);
        let room_failure = self.windows.entry(room_key.clone()).or_insert_with(|| Window::new(now)).check(now, bytes, rate * effective);
        if let Some(w) = self.windows.get_mut(&user_key) { w.add(bytes); }
        if let Some(w) = self.windows.get_mut(&room_key) { w.add(bytes); }
        if let Some((used, cap, window)) = user_failure.or(room_failure) {
            let key = if user_failure.is_some() { user_key } else { room_key };
            let notify = self.notices.get(&key).is_none_or(|last| now.saturating_sub(*last) >= 1000);
            if notify { self.notices.insert(key, now); }
            Some(json!({"error_code":"ROOM_BANDWIDTH_LIMIT_EXCEEDED", "scope":if user_failure.is_some() {"user"} else {"room"}, "direction":direction, "action":"warning", "observed_bytes":used, "attempted_bytes":bytes, "limit_bytes":cap, "window_millis":window, "effective_users":effective, "limit_bytes_per_second":cap / (window / 1000), "notify":notify}))
        } else {
            None
        }
    }
}


#[derive(Default)]
pub struct Diagnostics { entries: std::collections::BTreeMap<String, Value> }
impl Diagnostics {
    pub fn record(&mut self, error: &Value, now: u64) {
        let resource = error["resource"].as_str().map(str::to_string).unwrap_or_else(|| format!("bandwidth_{}_{}", error["scope"].as_str().unwrap_or("room"), error["direction"].as_str().unwrap_or("upstream")));
        let used = error["used"].as_u64().unwrap_or_else(|| error["observed_bytes"].as_u64().unwrap_or(0) + error["attempted_bytes"].as_u64().unwrap_or(0));
        let threshold = error["limit"].as_u64().or(error["limit_bytes"].as_u64()).unwrap_or(0);
        let timed = resource == "host_output_per_second" || resource.starts_with("bandwidth_");
        let key = format!("{}:{}", resource, error["window_millis"]);
        if self.entries.len() >= 64 && !self.entries.contains_key(&key) { return; }
        let entry = self.entries.entry(key).or_insert_with(|| json!({"resource":resource, "error_code":error["error_code"], "count":0, "peak":0, "online_limit":if timed { threshold * 4 / 5 } else { threshold }, "warning_threshold":threshold, "window_millis":error["window_millis"], "first_seen_ms":now}));
        entry["count"] = json!(entry["count"].as_u64().unwrap_or(0) + 1);
        entry["peak"] = json!(entry["peak"].as_u64().unwrap_or(0).max(used));
        entry["last_seen_ms"] = json!(now);
        if entry["last_print_ms"].as_u64().is_none_or(|last| now.saturating_sub(last) >= 1000) {
            eprintln!("{}", json!({"level":"warn", "operation":"room_mock_resource_warning", "mode":"warn", "warning":entry}));
            entry["last_print_ms"] = json!(now);
        }
    }
    pub fn report(&self) -> Value {
        let warnings: Vec<Value> = self.entries.values().cloned().map(|mut entry| { entry.as_object_mut().unwrap().remove("last_print_ms"); entry }).collect();
        json!({"mode":"warn", "has_warnings":!warnings.is_empty(), "warnings":warnings})
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn host_limits_warn_without_rejecting_commands() {
        let mut budget = HostBudget::default();
        for _ in 0..256 { assert!(budget.charge(0, 0)); }
        assert!(budget.warnings.is_empty());
        assert!(budget.charge(0, 0));
        assert_eq!(budget.warnings[0].resource, "host_commands_per_callback");
        budget.begin(); assert!(budget.charge(0, 1000));
    }
    #[test]
    fn checkpoints_have_exact_limits() {
        assert!(check_snapshot(1, 4194304).is_ok());
        assert!(check_snapshot(1, 4194305).is_err());
        assert!(check_snapshot(65536, 0).is_err());
    }
    #[test]
    fn traffic_has_headroom_and_counts_overage() {
        let mut traffic = TrafficBudget::default();
        assert!(traffic.check("a", "upstream", 51200, 1, 5, 0).is_none());
        assert_eq!(traffic.check("a", "upstream", 1, 1, 5, 0).unwrap()["action"], "warning");
        assert_eq!(traffic.check("a", "upstream", 1, 1, 5, 0).unwrap()["observed_bytes"], 51201);
        assert!(traffic.check("a", "upstream", 1, 1, 5, 5100).is_none());
        let mut traffic = TrafficBudget::default();
        let results = traffic.egress(&[("a".into(), 204800), ("a".into(), 1)], 1, 5, 0);
        assert!(results[0].is_none()); assert!(results[1].is_some());
    }
    #[test]
    fn diagnostics_are_persistent_bounded_and_payload_free() {
        let mut diagnostics = Diagnostics::default();
        for i in 0..100 { diagnostics.record(&json!({"resource":"host_output_per_second", "error_code":"ROOM_RESOURCE_BUDGET_EXCEEDED", "used":5242881+i, "limit":5242880, "payload":"secret"}), i); }
        let report = diagnostics.report();
        assert_eq!(report["warnings"][0]["count"], 100);
        assert_eq!(report["warnings"][0]["online_limit"], 4194304);
        assert!(!report.to_string().contains("secret"));
    }
}
