// SPDX-License-Identifier: BUSL-1.1

//! Coalesce concurrent read-index requests for one Raft group.
//!
//! A read index may answer a request only when the probe that produced it
//! started after the request arrived. A probe that started earlier can carry
//! a commit index below an entry acknowledged just before the request. So a
//! request that finds a probe in flight waits for the next one, and one probe
//! then answers every request that arrived while the previous probe ran.

use std::future::Future;
use std::sync::Mutex;
use std::time::Instant;

use tokio::sync::Notify;

use crate::control::cluster::read_index::ReadIndexRefusal;

/// Probe numbering and the last answer.
#[derive(Debug, Default)]
struct CoalescerState {
    /// The probe running now, if any.
    in_flight: Option<u64>,
    /// The highest probe that finished.
    completed: u64,
    /// The answer of probe `completed`.
    result: Option<Result<u64, ReadIndexRefusal>>,
}

/// Coalesces read-index probes for one group.
#[derive(Debug, Default)]
pub struct ReadIndexCoalescer {
    state: Mutex<CoalescerState>,
    done: Notify,
}

/// Clears the in-flight probe when its runner stops without an answer, so a
/// cancelled runner never blocks later requests.
struct RunGuard<'a> {
    coalescer: &'a ReadIndexCoalescer,
    probe: u64,
    finished: bool,
}

impl Drop for RunGuard<'_> {
    fn drop(&mut self) {
        if self.finished {
            return;
        }
        {
            let mut state = self.coalescer.lock();
            if state.in_flight == Some(self.probe) {
                state.in_flight = None;
            }
        }
        self.coalescer.done.notify_waiters();
    }
}

impl ReadIndexCoalescer {
    pub fn new() -> Self {
        Self::default()
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, CoalescerState> {
        self.state.lock().unwrap_or_else(|p| p.into_inner())
    }

    /// A read index taken by a probe that started after this call, running
    /// `probe` when no such probe is in flight. Refuses with a timeout once
    /// `deadline` passes.
    pub async fn read_index<F, Fut>(
        &self,
        deadline: Instant,
        probe: F,
    ) -> Result<u64, ReadIndexRefusal>
    where
        F: Fn() -> Fut,
        Fut: Future<Output = Result<u64, ReadIndexRefusal>>,
    {
        let started = Instant::now();
        let target = {
            let state = self.lock();
            match state.in_flight {
                Some(running) => running + 1,
                None => state.completed + 1,
            }
        };
        loop {
            let notified = self.done.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();

            let run = {
                let mut state = self.lock();
                if state.completed >= target
                    && let Some(result) = state.result
                {
                    return result;
                }
                if state.in_flight.is_none() {
                    state.in_flight = Some(target);
                    true
                } else {
                    false
                }
            };

            if run {
                let mut guard = RunGuard {
                    coalescer: self,
                    probe: target,
                    finished: false,
                };
                let result = probe().await;
                {
                    let mut state = self.lock();
                    state.completed = state.completed.max(target);
                    state.result = Some(result);
                    state.in_flight = None;
                }
                guard.finished = true;
                self.done.notify_waiters();
                return result;
            }

            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                return Err(ReadIndexRefusal::Timeout {
                    waited_ms: u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX),
                });
            }
            let _ = tokio::time::timeout(remaining, notified).await;
        }
    }
}

#[cfg(test)]
#[path = "read_index_tests.rs"]
mod tests;
