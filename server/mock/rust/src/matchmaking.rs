//! Local Pool/RankPool formation for single-player Tickets, following the public rules: oldest Tickets first, exact
//! team capacity, RankPool score windows that widen with the oldest wait, and Bot fill after the configured delay.
//! It is deterministic and bounded, and it is not the online algorithm.
use std::collections::HashSet;

use crate::match_policy::{MatchMode, MatchPolicy};

const BOT_RATIO_TOLERANCE: f64 = 1e-12;
const MAX_CANDIDATES: usize = 256;

#[derive(Debug, Clone)]
pub(crate) struct Candidate {
    pub(crate) player_id: String,
    pub(crate) created_at_millis: u64,
    pub(crate) score: u64,
    pub(crate) faction_id: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct FormedTeam {
    pub(crate) player_ids: Vec<String>,
    pub(crate) bot_count: u16,
    pub(crate) team_id: Option<String>,
}

/// Return the teams of one Room when the waiting Tickets allow a match now.
pub(crate) fn form_match(policy: &MatchPolicy, tickets: &[Candidate], now_millis: u64) -> Option<Vec<FormedTeam>> {
    if !policy.factions.is_empty() { return form_factions(policy, tickets, now_millis); }
    let mut order = tickets.to_vec();
    order.sort_by(|left, right| left.created_at_millis.cmp(&right.created_at_millis).then_with(|| left.player_id.cmp(&right.player_id)));
    order.truncate(MAX_CANDIDATES);
    let oldest = order.first()?.created_at_millis;
    let waited = now_millis.saturating_sub(oldest);
    let window = (policy.mode == MatchMode::RankPool).then(|| policy.rank_score_diff_at(waited));
    let capacity = usize::from(policy.capacity);
    if let Some(selected) = pick_players(&order, capacity, window) {
        return Some(assign_teams(policy, &selected));
    }
    let bots = policy.bot_policy;
    let fill_after = bots.default_fill_after_seconds?;
    if !bots.enabled || waited < u64::from(fill_after) * 1_000 {
        return None;
    }
    let maximum_bots = (1..capacity)
        .filter(|count| *count as f64 / capacity as f64 <= bots.maximum_bot_ratio + BOT_RATIO_TOLERANCE)
        .max()?;
    let minimum_humans = usize::from(bots.minimum_human_players).max(capacity - maximum_bots);
    (minimum_humans..capacity)
        .rev()
        .find_map(|humans| pick_players(&order, humans, window))
        .map(|selected| assign_teams(policy, &selected))
}

/// Choose `count` Tickets, preferring older ones, whose score spread fits the window.
fn pick_players(order: &[Candidate], count: usize, window: Option<u64>) -> Option<Vec<Candidate>> {
    if count == 0 || order.len() < count {
        return None;
    }
    (0..=order.len() - count).find_map(|anchor| {
        let mut chosen = vec![order[anchor].clone()];
        let mut failed = HashSet::new();
        let score = order[anchor].score;
        extend(order, anchor + 1, count - 1, score, score, window, &mut chosen, &mut failed).then_some(chosen)
    })
}

/// Include-first depth search with a failure memo, so older Tickets are kept whenever a full set still exists.
#[allow(clippy::too_many_arguments)]
fn extend(
    order: &[Candidate],
    position: usize,
    need: usize,
    minimum: u64,
    maximum: u64,
    window: Option<u64>,
    chosen: &mut Vec<Candidate>,
    failed: &mut HashSet<(usize, usize, u64, u64)>,
) -> bool {
    if need == 0 {
        return true;
    }
    if order.len().saturating_sub(position) < need {
        return false;
    }
    let key = (position, need, minimum, maximum);
    if failed.contains(&key) {
        return false;
    }
    let ticket = &order[position];
    let next_minimum = minimum.min(ticket.score);
    let next_maximum = maximum.max(ticket.score);
    if window.is_none_or(|limit| next_maximum - next_minimum <= limit) {
        chosen.push(ticket.clone());
        if extend(order, position + 1, need - 1, next_minimum, next_maximum, window, chosen, failed) {
            return true;
        }
        chosen.pop();
    }
    if extend(order, position + 1, need, minimum, maximum, window, chosen, failed) {
        return true;
    }
    failed.insert(key);
    false
}

/// Pool keeps arrival order team by team; full RankPool rosters balance team average scores. Bots fill what is left.
fn assign_teams(policy: &MatchPolicy, selected: &[Candidate]) -> Vec<FormedTeam> {
    let size = usize::from(policy.team_size);
    let mut teams: Vec<Vec<&Candidate>> = vec![Vec::new(); usize::from(policy.team_count)];
    if policy.mode == MatchMode::RankPool && selected.len() == usize::from(policy.capacity) {
        let mut by_score = selected.iter().collect::<Vec<_>>();
        by_score.sort_by(|left, right| right.score.cmp(&left.score).then_with(|| left.player_id.cmp(&right.player_id)));
        let average = |team: &Vec<&Candidate>| if team.is_empty() { f64::NEG_INFINITY } else { team.iter().map(|ticket| ticket.score as f64).sum::<f64>() / team.len() as f64 };
        for ticket in by_score {
            let mut best: Option<usize> = None;
            for index in 0..teams.len() {
                if teams[index].len() >= size {
                    continue;
                }
                if best.is_none_or(|current| average(&teams[index]) < average(&teams[current])) {
                    best = Some(index);
                }
            }
            if let Some(index) = best {
                teams[index].push(ticket);
            }
        }
    } else {
        for ticket in selected {
            if let Some(team) = teams.iter_mut().find(|team| team.len() < size) {
                team.push(ticket);
            }
        }
    }
    teams
        .into_iter()
        .map(|team| FormedTeam {
            team_id: None,
            bot_count: (size - team.len()) as u16,
            player_ids: team.into_iter().map(|ticket| ticket.player_id.clone()).collect(),
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::match_policy::{BotPolicy, RankStage};

    fn policy(mode: MatchMode, team_count: u16, team_size: u16) -> MatchPolicy {
        MatchPolicy {
            match_key: "k".into(),
            mode,
            factions: Vec::new(),
            team_count,
            team_size,
            capacity: team_count * team_size,
            public_matchmaking: true,
            create_public_room: false,
            private_rooms_enabled: false,
            legacy: false,
            max_match_seconds: 60,
            confirm_timeout_seconds: Some(30),
            max_score_diff: None,
            expansion_stages: Vec::new(),
            bot_policy: BotPolicy { enabled: false, default_fill_after_seconds: None, minimum_human_players: 1, maximum_bot_ratio: 0.0 },
        }
    }

    fn ticket(player_id: &str, created_at_millis: u64, score: u64) -> Candidate {
        Candidate { player_id: player_id.into(), created_at_millis, score, faction_id: None }
    }

    #[test]
    fn pool_takes_oldest_tickets_in_arrival_order() {
        let teams = form_match(&policy(MatchMode::Pool, 2, 2), &[ticket("e", 5, 0), ticket("a", 1, 0), ticket("c", 3, 0), ticket("b", 2, 0), ticket("d", 4, 0)], 10).unwrap();
        assert_eq!(teams[0].player_ids, vec!["a", "b"]);
        assert_eq!(teams[1].player_ids, vec!["c", "d"]);
        assert!(form_match(&policy(MatchMode::Pool, 2, 2), &[ticket("a", 1, 0)], 10).is_none());
    }

    #[test]
    fn rank_pool_backtracks_and_widens_and_balances() {
        let mut rank = policy(MatchMode::RankPool, 3, 1);
        rank.max_score_diff = Some(50);
        rank.expansion_stages = vec![RankStage { wait_seconds: 0, max_score_diff: 50 }];
        let teams = form_match(&rank, &[ticket("a", 1, 100), ticket("b", 2, 130), ticket("c", 3, 70), ticket("d", 4, 75)], 10).unwrap();
        let mut players = teams.into_iter().flat_map(|team| team.player_ids).collect::<Vec<_>>();
        players.sort();
        assert_eq!(players, vec!["a", "c", "d"]);

        let mut ladder = policy(MatchMode::RankPool, 2, 1);
        ladder.max_score_diff = Some(400);
        ladder.expansion_stages = vec![RankStage { wait_seconds: 0, max_score_diff: 100 }, RankStage { wait_seconds: 10, max_score_diff: 400 }];
        let waiting = [ticket("a", 0, 1000), ticket("b", 1, 1300)];
        assert!(form_match(&ladder, &waiting, 5_000).is_none());
        assert!(form_match(&ladder, &waiting, 10_000).is_some());

        let mut squad = policy(MatchMode::RankPool, 2, 2);
        squad.max_score_diff = Some(400);
        squad.expansion_stages = vec![RankStage { wait_seconds: 0, max_score_diff: 400 }];
        let teams = form_match(&squad, &[ticket("e", 1, 400), ticket("f", 2, 300), ticket("g", 3, 200), ticket("h", 4, 100)], 10).unwrap();
        let mut grouped = teams.into_iter().map(|mut team| { team.player_ids.sort(); team.player_ids }).collect::<Vec<_>>();
        grouped.sort();
        assert_eq!(grouped, vec![vec!["e", "h"], vec!["f", "g"]]);
    }

    #[test]
    fn bot_fill_waits_and_respects_ratio() {
        let mut bots = policy(MatchMode::Pool, 2, 2);
        bots.bot_policy = BotPolicy { enabled: true, default_fill_after_seconds: Some(2), minimum_human_players: 1, maximum_bot_ratio: 0.5 };
        assert!(form_match(&bots, &[ticket("a", 0, 0)], 5_000).is_none());
        assert!(form_match(&bots, &[ticket("a", 0, 0), ticket("b", 1, 0)], 1_000).is_none());
        let teams = form_match(&bots, &[ticket("a", 0, 0), ticket("b", 1, 0)], 2_000).unwrap();
        assert_eq!(teams.iter().map(|team| team.bot_count).sum::<u16>(), 2);
    }
}

/// Enumerate bounded score windows for solo faction Tickets; Bot deficits retain their named Team.
fn form_factions(policy: &MatchPolicy, tickets: &[Candidate], now: u64) -> Option<Vec<FormedTeam>> {
    let mut ordered = tickets.iter().collect::<Vec<_>>();
    ordered.sort_by(|a,b| a.created_at_millis.cmp(&b.created_at_millis).then_with(|| a.player_id.cmp(&b.player_id)));
    let waited = now.saturating_sub(ordered.first()?.created_at_millis);
    let order = policy.factions.iter().flat_map(|faction| ordered.iter().copied()
        .filter(|ticket| ticket.faction_id.as_deref() == Some(faction.id.as_str()))
        .take(512 * usize::from(faction.size) / usize::from(policy.capacity))).collect::<Vec<_>>();
    let window = (policy.mode == MatchMode::RankPool).then(|| policy.rank_score_diff_at(waited));
    let bots = policy.bot_policy;
    let bot_ready = bots.enabled && bots.default_fill_after_seconds.is_some_and(|delay| waited >= u64::from(delay) * 1000);
    let anchors = if window.is_some() { order.iter().map(|ticket| ticket.score).collect::<std::collections::BTreeSet<_>>() } else { std::collections::BTreeSet::from([0]) };
    let mut best = None;
    let mut best_count = 0;
    for minimum in anchors {
        let teams = policy.factions.iter().map(|faction| {
            let player_ids = order.iter().filter(|ticket| ticket.faction_id.as_deref() == Some(faction.id.as_str())
                && window.is_none_or(|limit| ticket.score >= minimum && ticket.score - minimum <= limit))
                .take(usize::from(faction.size)).map(|ticket| ticket.player_id.clone()).collect::<Vec<_>>();
            FormedTeam { team_id: Some(faction.id.clone()), bot_count: faction.size - player_ids.len() as u16, player_ids }
        }).collect::<Vec<_>>();
        let count = teams.iter().map(|team| team.player_ids.len()).sum::<usize>();
        if count != usize::from(policy.capacity) && (!bot_ready || count < usize::from(bots.minimum_human_players)
            || (usize::from(policy.capacity) - count) as f64 / f64::from(policy.capacity) > bots.maximum_bot_ratio + BOT_RATIO_TOLERANCE) { continue; }
        if count > best_count { best_count = count; best = Some(teams); }
    }
    best
}
