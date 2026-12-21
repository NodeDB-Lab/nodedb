// SPDX-License-Identifier: BUSL-1.1

//! Detection of a Data Plane core that has stopped completing event-loop
//! iterations, and the node-wide marker that makes it visible.
//!
//! `data::core_health::CoreHealthWatchdog` counts consecutive panics inside
//! one core's loop and is loop-local: a core that stops making progress
//! without panicking is invisible to it, produces no ERROR line, and leaves
//! `/healthz` green. This module is the missing observation — taken from the
//! Control Plane, across every core.
//!
//! The signal is one `AtomicU64` per core on
//! [`SystemMetrics`](crate::control::metrics::SystemMetrics), incremented at
//! the top of each event-loop iteration before any work. A Control Plane
//! monitor samples every counter on a fixed interval and compares the sample
//! against the previous one; a counter that did not advance across a whole
//! window means that core did not complete a single iteration in it.
//!
//! WHAT THIS SIGNAL DOES NOT SEPARATE — read before acting on it. A core
//! executing one pathologically long `tick()` also stops incrementing, for
//! the same observable reason a wedged core does. `MAX_TASKS_PER_ITERATION`
//! in `data::runtime::event_loop` bounds how many requests one iteration
//! processes, not the wall-clock duration of a single `tick()`, and nothing
//! else in the codebase bounds it either. So "stalled" here means exactly
//! "this core is not completing iterations" — strictly more than the silence
//! it replaces, but not by itself a distinction between a wedge and one
//! pathological operation. An operator seeing this must still look at what
//! that core was running.
//!
//! Unlike the sibling markers
//! [`MetadataApplyWedge`](super::metadata_applier::MetadataApplyWedge) and
//! [`SequencerHaltMarker`](super::SequencerHaltMarker), which latch
//! first-writer-wins and clear only through their own writer, a stall can
//! recover on its own. [`CoreStallMarker`] is therefore replaced on every
//! sampling window and reports the current set of stalled cores.

use std::sync::RwLock;
use std::sync::atomic::{AtomicBool, Ordering};

/// Indices of every core whose heartbeat did not advance between two
/// consecutive samples, ascending.
///
/// Both slices are indexed by core id; cores are dense `0..num_cores`, so a
/// length mismatch can only come from a truncated sample and the shorter
/// length wins. A core sitting at its initial value in both samples has never
/// reached the top of its loop and is reported like any other non-advancing
/// core — the counter comparison cannot tell those apart, and the operator
/// action is the same.
pub fn detect_stalled_cores(previous: &[u64], current: &[u64]) -> Vec<usize> {
    previous
        .iter()
        .zip(current.iter())
        .enumerate()
        .filter(|(_, (prev, cur))| cur == prev)
        .map(|(core_id, _)| core_id)
        .collect()
}

/// Node-wide record of which Data Plane cores are currently stalled.
///
/// Replaced, not latched: the monitor calls [`set`](Self::set) once per
/// sampling window with the freshly computed set, so recovery clears the
/// marker without operator action.
///
/// `stalled` mirrors "the core list is non-empty" so the health surfaces —
/// polled per `/healthz` scrape and per native `STATUS` — decide with a single
/// atomic load and touch neither the lock nor the allocator while the node is
/// healthy.
#[derive(Debug, Default)]
pub struct CoreStallMarker {
    stalled: AtomicBool,
    cores: RwLock<Vec<usize>>,
}

impl CoreStallMarker {
    /// Replace the current report with `stalled_cores`. An empty set clears
    /// the marker.
    pub fn set(&self, stalled_cores: Vec<usize>) {
        let any = !stalled_cores.is_empty();
        match self.cores.write() {
            Ok(mut guard) => *guard = stalled_cores,
            Err(poisoned) => *poisoned.into_inner() = stalled_cores,
        }
        self.stalled.store(any, Ordering::Release);
    }

    /// Equivalent to `set(Vec::new())`.
    pub fn clear(&self) {
        self.set(Vec::new());
    }

    /// Every currently stalled core index, or `None` when none is stalled.
    pub fn report(&self) -> Option<Vec<usize>> {
        if !self.stalled.load(Ordering::Acquire) {
            return None;
        }
        let cores = match self.cores.read() {
            Ok(guard) => guard.clone(),
            Err(poisoned) => poisoned.into_inner().clone(),
        };
        if cores.is_empty() { None } else { Some(cores) }
    }

    /// Whether any core is currently stalled. One atomic load.
    pub fn is_stalled(&self) -> bool {
        self.stalled.load(Ordering::Acquire)
    }
}

/// Readiness-probe rendering for a stalled node.
///
/// `503`, matching the `metadata_apply_wedge` and `sequencer_halt` branches
/// in `control::server::http::routes::health::healthz`. The body names every
/// stalled core, because "some core is stuck" is not something an operator
/// can act on.
pub fn to_http_response(stalled_cores: &[usize]) -> (axum::http::StatusCode, serde_json::Value) {
    (
        axum::http::StatusCode::SERVICE_UNAVAILABLE,
        serde_json::json!({
            "status": "failed",
            "reason": "data_plane_core_stalled",
            "stalled_cores": stalled_cores,
        }),
    )
}

#[cfg(test)]
#[path = "core_stall_tests.rs"]
mod tests;
