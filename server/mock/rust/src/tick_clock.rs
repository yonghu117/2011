//! Local tick schedule matching online `on_tick(delta_ms)` timing.
//!
//! Tick n is due at `anchor + n / tick_rate` seconds; its delta is the difference of whole cumulative milliseconds,
//! so 60 Hz passes 16, 17, 17 and adds up to exactly 1000 per second.

use std::time::{Duration, Instant};

/// Lag older than this is skipped instead of being made up.
pub(crate) const MAX_TICK_LAG: Duration = Duration::from_secs(1);
/// At most this many ticks run for one Room in one scheduler pass (one due tick plus catch-up).
pub(crate) const MAX_TICKS_PER_PASS: usize = 5;

/// Whole milliseconds elapsed after `index` ticks at `rate`.
fn cumulative_millis(rate: u64, index: u64) -> u64 {
    (u128::from(index) * 1000 / u128::from(rate)).min(u128::from(u64::MAX)) as u64
}

/// Delta in milliseconds passed to tick number `index` (1-based) at `rate`.
pub(crate) fn tick_delta_ms(rate: u16, index: u64) -> u32 {
    let rate = u64::from(rate.clamp(1, 1000));
    let delta = cumulative_millis(rate, index) - cumulative_millis(rate, index.saturating_sub(1));
    u32::try_from(delta).unwrap_or(u32::MAX).max(1)
}

/// Per-Room tick clock; the first tick is due one interval after the Room starts.
#[derive(Clone, Debug)]
pub(crate) struct TickClock {
    rate: u16,
    anchor: Instant,
    index: u64,
}

impl TickClock {
    pub(crate) fn new(tick_rate: u16, start: Instant) -> Self {
        Self { rate: tick_rate.clamp(1, 1000), anchor: start, index: 1 }
    }

    /// Return the deltas of the ticks due at `now`, skipping lag beyond `MAX_TICK_LAG`.
    pub(crate) fn due(&mut self, now: Instant) -> Vec<u32> {
        if let Some(oldest_kept) = now.checked_sub(MAX_TICK_LAG) {
            let first_kept = self.first_index_at_or_after(oldest_kept);
            if first_kept > self.index {
                self.index = first_kept;
            }
        }
        let mut deltas = Vec::new();
        while deltas.len() < MAX_TICKS_PER_PASS && self.deadline(self.index) <= now {
            deltas.push(tick_delta_ms(self.rate, self.index));
            self.index += 1;
        }
        deltas
    }

    fn deadline(&self, index: u64) -> Instant {
        let nanos = u128::from(index) * 1_000_000_000 / u128::from(self.rate);
        self.anchor + Duration::from_nanos(nanos.min(u128::from(u64::MAX)) as u64)
    }

    /// Smallest n whose deadline is not earlier than `at`.
    fn first_index_at_or_after(&self, at: Instant) -> u64 {
        let Some(elapsed) = at.checked_duration_since(self.anchor) else {
            return 0;
        };
        let index = (elapsed.as_nanos() * u128::from(self.rate)).div_ceil(1_000_000_000);
        u64::try_from(index).unwrap_or(u64::MAX)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Collect every delta by stepping the clock forward 1 ms at a time, as a fast scheduler pass would.
    fn deltas_over(rate: u16, duration_ms: u64) -> Vec<u32> {
        let start = Instant::now();
        let mut clock = TickClock::new(rate, start);
        (0..=duration_ms).flat_map(|ms| clock.due(start + Duration::from_millis(ms))).collect()
    }

    #[test]
    fn sixty_hz_alternates_and_sums_to_one_second() {
        assert_eq!((1..=6).map(|index| tick_delta_ms(60, index)).collect::<Vec<_>>(), vec![16, 17, 17, 16, 17, 17]);
        let deltas = deltas_over(60, 1000);
        assert_eq!(deltas.len(), 60);
        assert_eq!(deltas.iter().map(|delta| u64::from(*delta)).sum::<u64>(), 1000);
    }

    #[test]
    fn every_rate_keeps_up_with_real_time() {
        assert!(deltas_over(20, 3000).iter().all(|delta| *delta == 50));
        for rate in [1_u16, 7, 20, 30, 60, 144, 240] {
            let deltas = deltas_over(rate, 5000);
            assert_eq!(deltas.len(), usize::from(rate) * 5, "rate {rate}");
            assert_eq!(deltas.iter().map(|delta| u64::from(*delta)).sum::<u64>(), 5000, "rate {rate}");
        }
    }

    #[test]
    fn late_pass_makes_up_ticks_with_the_normal_step() {
        let start = Instant::now();
        let at = |ms: u64| start + Duration::from_millis(ms);
        let mut clock = TickClock::new(20, start);
        assert!(clock.due(at(49)).is_empty());
        assert_eq!(clock.due(at(50)), vec![50]);
        assert_eq!(clock.due(at(400)), vec![50; MAX_TICKS_PER_PASS]);
        assert_eq!(clock.due(at(401)), vec![50, 50]);
        assert!(clock.due(at(402)).is_empty());
    }

    #[test]
    fn lag_beyond_one_second_is_skipped() {
        let start = Instant::now();
        let mut clock = TickClock::new(20, start);
        let made: Vec<u32> = (5000..=6000).flat_map(|ms| clock.due(start + Duration::from_millis(ms))).collect();
        let total: u32 = made.iter().sum();
        assert!((2000..=2050).contains(&total), "made up {total} ms");
        assert!(made.len() <= 41, "ran {} ticks", made.len());
    }
}
