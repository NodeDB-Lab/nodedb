// SPDX-License-Identifier: BUSL-1.1

//! The per-core SPSC intake throttle: pressure inputs in, one level out.

use std::sync::Arc;

use nodedb_bridge::backpressure::{BackpressureConfig, BackpressureController};
use nodedb_mem::PressureLevel;

use super::level::ThrottleLevel;
use super::metrics::ThrottleMetrics;

/// Consecutive calm ticks before a throttled core returns to full intake.
///
/// Damping is asymmetric. Entering a throttle applies at once, as does any
/// release that leaves one in place. Only dropping the last of it waits.
const THROTTLE_RELEASE_TICKS: u32 = 8;

/// Current intake throttle of one Data Plane core.
///
/// The level is a function of the pressure observed on this tick, so
/// sustained pressure settles at one level and holds there.
pub(crate) struct SpscThrottle {
    /// Level in force right now.
    level: ThrottleLevel,

    /// Consecutive observations of [`ThrottleLevel::Full`] while `level` is
    /// something stricter. Reset by any observation that is not `Full`.
    calm_ticks: u32,

    /// Utilization state machine for the outbound response ring. Owns the
    /// enter/exit threshold hysteresis.
    response_ring: BackpressureController,

    /// Shared with every other core and with the Prometheus handler.
    metrics: Arc<ThrottleMetrics>,
}

impl SpscThrottle {
    /// A core at full intake, on a private metrics instance until the
    /// bootstrap hands over the shared one.
    pub(crate) fn new() -> Self {
        let metrics = Arc::new(ThrottleMetrics::new());
        metrics.record_transition(None, ThrottleLevel::Full);
        Self {
            level: ThrottleLevel::Full,
            calm_ticks: 0,
            response_ring: BackpressureController::new(BackpressureConfig::default()),
            metrics,
        }
    }

    /// Adopt the process-wide metrics, carrying this core's level across so
    /// the gauge counts every live core once.
    pub(crate) fn adopt_metrics(&mut self, metrics: Arc<ThrottleMetrics>) {
        if Arc::ptr_eq(&self.metrics, &metrics) {
            return;
        }
        self.metrics.record_departure(self.level);
        metrics.record_transition(None, self.level);
        self.metrics = metrics;
    }

    /// SPSC drain batch size for this tick.
    pub(crate) fn read_depth(&self) -> usize {
        self.level.read_depth()
    }

    /// Whether the core takes in no new requests this tick.
    pub(crate) fn suspends_reads(&self) -> bool {
        self.level.suspends_reads()
    }

    /// Level in force right now.
    pub(crate) fn level(&self) -> ThrottleLevel {
        self.level
    }

    /// Fold this tick's pressure inputs into the level.
    ///
    /// `memory` is the worst engine budget pressure on this core,
    /// `response_utilization` the response ring's occupancy percentage.
    /// Returns the new level on a change, so the caller logs transitions only.
    pub(crate) fn observe(
        &mut self,
        memory: PressureLevel,
        response_utilization: u8,
    ) -> Option<ThrottleLevel> {
        self.response_ring.update(response_utilization);
        let observed =
            ThrottleLevel::from(memory).max(ThrottleLevel::from(self.response_ring.state()));

        let target = if observed == ThrottleLevel::Full && self.level != ThrottleLevel::Full {
            self.calm_ticks = self.calm_ticks.saturating_add(1);
            if self.calm_ticks >= THROTTLE_RELEASE_TICKS {
                ThrottleLevel::Full
            } else {
                self.level
            }
        } else {
            self.calm_ticks = 0;
            observed
        };

        if target == self.level {
            return None;
        }
        self.metrics.record_transition(Some(self.level), target);
        self.level = target;
        self.calm_ticks = 0;
        Some(target)
    }
}

/// A core that goes away stops being counted, so the gauge tracks live cores.
impl Drop for SpscThrottle {
    fn drop(&mut self) {
        self.metrics.record_departure(self.level);
    }
}

#[cfg(test)]
#[path = "throttle_tests.rs"]
mod tests;
