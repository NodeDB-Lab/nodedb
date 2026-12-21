// SPDX-License-Identifier: BUSL-1.1

//! Circuit-breaker for OLLP per-predicate-class retry storms.
//!
//! States:
//!   Closed → HalfOpen → Open → HalfOpen → Closed
//!
//! The `TokenWindow` tracks (success, retry) events in a sliding window.
//! When `retry / (retry + success) >= threshold_pct / 100` the circuit
//! trips to Open. After `open_duration` it transitions to HalfOpen; one
//! probe submission is allowed.  After `close_successes` consecutive
//! successes in HalfOpen, the circuit closes.
//!
//! `Instant::now()` is used for circuit timers (observability / off-WAL
//! path only).

use std::collections::VecDeque;
use std::time::{Duration, Instant};

// ── TokenWindow ────────────────────────────────────────────────────────────────

/// A sliding-window event tracker that records (success, retry) pairs.
struct TokenWindow {
    /// Events: `true` = retry, `false` = success.
    events: VecDeque<(Instant, bool)>,
    window: Duration,
    capacity: usize,
}

impl TokenWindow {
    fn new(capacity: usize, window: Duration) -> Self {
        Self {
            events: VecDeque::new(),
            window,
            capacity,
        }
    }

    /// Record an event and evict expired ones.
    fn record(&mut self, is_retry: bool) {
        // no-determinism: OLLP circuit breaker observability, not Calvin WAL data
        let now = Instant::now();
        self.evict_old(now);
        // If at capacity, evict the oldest.
        if self.events.len() >= self.capacity {
            self.events.pop_front();
        }
        self.events.push_back((now, is_retry));
    }

    /// Retry ratio within the window: `retries / total`.  Returns 0.0 if empty.
    fn retry_ratio(&self) -> f64 {
        let total = self.events.len();
        if total == 0 {
            return 0.0;
        }
        let retries = self.events.iter().filter(|(_, r)| *r).count();
        retries as f64 / total as f64
    }

    fn evict_old(&mut self, now: Instant) {
        while let Some(&(ts, _)) = self.events.front() {
            if now.duration_since(ts) > self.window {
                self.events.pop_front();
            } else {
                break;
            }
        }
    }
}

// ── CircuitState ───────────────────────────────────────────────────────────────

/// Circuit breaker state.
#[derive(Debug, PartialEq, Eq, Clone, Copy)]
pub enum CircuitState {
    /// Normal operation — submissions allowed.
    Closed,
    /// One probe submission allowed; observing recovery.
    HalfOpen,
    /// All submissions rejected.
    Open,
}

// ── CircuitBreaker ─────────────────────────────────────────────────────────────

/// Per-predicate-class circuit breaker.
pub struct CircuitBreaker {
    state: CircuitState,
    window: TokenWindow,
    threshold_pct: u8,
    open_duration: Duration,
    close_successes: u32,
    /// Wall-clock time when the circuit entered Open state.
    ///
    /// `Instant::now()` — observability / off-WAL path only.
    opened_at: Option<Instant>,
    /// Consecutive successes recorded in HalfOpen state.
    half_open_successes: u32,
}

impl CircuitBreaker {
    pub fn new(
        capacity: usize,
        window: Duration,
        threshold_pct: u8,
        open_duration: Duration,
        close_successes: u32,
    ) -> Self {
        Self {
            state: CircuitState::Closed,
            window: TokenWindow::new(capacity, window),
            threshold_pct,
            open_duration,
            close_successes,
            opened_at: None,
            half_open_successes: 0,
        }
    }

    /// Current circuit state (re-evaluates Open → HalfOpen transition).
    ///
    /// `Instant::now()` — observability / off-WAL path only.
    pub fn state(&mut self) -> CircuitState {
        if self.state == CircuitState::Open
            && let Some(opened) = self.opened_at
            // no-determinism: OLLP circuit state timeout check, not WAL data
            && Instant::now().duration_since(opened) >= self.open_duration
        {
            self.state = CircuitState::HalfOpen;
            self.half_open_successes = 0;
        }
        self.state
    }

    /// Record a successful submission.
    pub fn record_success(&mut self) {
        self.window.record(false);
        if self.state == CircuitState::HalfOpen {
            self.half_open_successes += 1;
            if self.half_open_successes >= self.close_successes {
                self.state = CircuitState::Closed;
                self.opened_at = None;
            }
        }
    }

    /// Record a retry (OLLP verification failed).
    ///
    /// If the retry ratio in the window exceeds `threshold_pct`, the
    /// circuit trips to Open.
    pub fn record_retry(&mut self) {
        self.window.record(true);
        if self.state == CircuitState::Closed {
            let ratio = self.window.retry_ratio();
            let threshold = f64::from(self.threshold_pct) / 100.0;
            if ratio >= threshold {
                self.state = CircuitState::Open;
                // no-determinism: OLLP circuit trip timestamp, not Calvin WAL data
                self.opened_at = Some(Instant::now());
            }
        } else if self.state == CircuitState::HalfOpen {
            // Retry in HalfOpen: trip back to Open immediately.
            self.state = CircuitState::Open;
            // no-determinism: OLLP circuit trip timestamp, not Calvin WAL data
            self.opened_at = Some(Instant::now());
        }
    }
}

#[cfg(test)]
#[path = "circuit_breaker_tests.rs"]
mod tests;
