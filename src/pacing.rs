//! Token bucket that paces outgoing lines, so a burst is delayed rather than tripping the server's flood limit.

use std::time::Duration;

use tokio::time::Instant;

pub struct SendPacer {
    burst: u32,
    refill_interval: Duration,
    tokens: u32,
    refilled_at: Instant,
}

impl SendPacer {
    /// Allows `burst` lines at once, then one more per `refill_interval`.
    pub fn new(burst: u32, refill_interval: Duration, now: Instant) -> Self {
        Self {
            burst,
            refill_interval,
            tokens: burst,
            refilled_at: now,
        }
    }

    /// When the next line may be written: `now` if one is allowed already.
    pub fn ready_at(&self, now: Instant) -> Instant {
        if self.tokens_at(now) > 0 {
            now
        } else {
            self.refilled_at + self.refill_interval
        }
    }

    /// Records a line written at `now`.
    pub fn consume(&mut self, now: Instant) {
        self.refill(now);
        self.tokens = self.tokens.saturating_sub(1);
    }

    fn tokens_at(&self, now: Instant) -> u32 {
        self.tokens
            .saturating_add(self.earned_by(now))
            .min(self.burst)
    }

    fn refill(&mut self, now: Instant) {
        let earned = self.earned_by(now);
        if earned == 0 {
            return;
        }
        self.tokens = self.tokens.saturating_add(earned).min(self.burst);
        self.refilled_at = if self.tokens == self.burst {
            now
        } else {
            self.refilled_at + self.refill_interval * earned
        };
    }

    fn earned_by(&self, now: Instant) -> u32 {
        let elapsed = now.saturating_duration_since(self.refilled_at);
        u32::try_from(elapsed.as_nanos() / self.refill_interval.as_nanos()).unwrap_or(u32::MAX)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const INTERVAL: Duration = Duration::from_millis(100);

    fn consume_times(pacer: &mut SendPacer, times: u32, now: Instant) {
        for _ in 0..times {
            pacer.consume(now);
        }
    }

    #[test]
    fn allows_a_full_burst_at_once() {
        let start = Instant::now();
        let mut pacer = SendPacer::new(3, INTERVAL, start);
        consume_times(&mut pacer, 2, start);
        assert_eq!(pacer.ready_at(start), start);
    }

    #[test]
    fn delays_the_line_after_the_burst_until_a_token_is_earned() {
        let start = Instant::now();
        let mut pacer = SendPacer::new(3, INTERVAL, start);
        consume_times(&mut pacer, 3, start);
        assert_eq!(pacer.ready_at(start), start + INTERVAL);
    }

    #[test]
    fn earns_one_token_per_interval() {
        let start = Instant::now();
        let mut pacer = SendPacer::new(3, INTERVAL, start);
        consume_times(&mut pacer, 3, start);
        let later = start + INTERVAL;
        pacer.consume(later);
        assert_eq!(pacer.ready_at(later), later + INTERVAL);
    }

    #[test]
    fn idle_time_refills_no_more_than_the_burst() {
        let start = Instant::now();
        let mut pacer = SendPacer::new(2, INTERVAL, start);
        consume_times(&mut pacer, 2, start);
        let much_later = start + INTERVAL * 100;
        consume_times(&mut pacer, 2, much_later);
        assert_eq!(pacer.ready_at(much_later), much_later + INTERVAL);
    }
}
