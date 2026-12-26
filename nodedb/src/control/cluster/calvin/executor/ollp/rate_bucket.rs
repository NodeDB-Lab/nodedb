// SPDX-License-Identifier: BUSL-1.1

//! Sliding-window rate counter for per-tenant OLLP budgets.
//!
//! `RateBucket` tracks event timestamps in a `VecDeque<Instant>` and
//! counts how many events fall within the trailing `window` duration.
//!
//! `Instant::now()` is used here for the rate window (observability /
//! off-WAL path only).

use std::collections::VecDeque;
use std::time::{Duration, Instant};

/// A sliding-window event counter.
pub struct RateBucket {
    /// Recent event timestamps, front = oldest, back = newest.
    events: VecDeque<Instant>,
    /// Width of the sliding window.
    window: Duration,
    /// Maximum events within the window before the budget is exceeded.
    capacity: usize,
}

impl RateBucket {
    /// Create a new `RateBucket`.
    pub fn new(capacity: usize, window: Duration) -> Self {
        Self {
            events: VecDeque::new(),
            window,
            capacity,
        }
    }

    /// Record one event at `Instant::now()`, or return `true` when the window
    /// already holds `capacity` events. A refused event is not recorded, so
    /// refusals never extend the refusal.
    ///
    /// `Instant::now()` — observability/off-WAL path only.
    pub fn record_and_check(&mut self) -> bool {
        // no-determinism: OLLP rate-limiter observability, not Calvin WAL data
        let now = Instant::now();
        self.evict_old(now);
        if self.events.len() >= self.capacity {
            return true;
        }
        self.events.push_back(now);
        false
    }

    /// Current count of events within the window.
    pub fn count(&self) -> usize {
        self.events.len()
    }

    fn evict_old(&mut self, now: Instant) {
        while let Some(&front) = self.events.front() {
            if now.duration_since(front) > self.window {
                self.events.pop_front();
            } else {
                break;
            }
        }
    }
}

#[cfg(test)]
#[path = "rate_bucket_tests.rs"]
mod tests;
