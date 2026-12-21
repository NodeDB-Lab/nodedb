// SPDX-License-Identifier: BUSL-1.1

//! Per-tick entry point for the SPSC intake throttle.

use tracing::{info, warn};

use super::level::ThrottleLevel;
use crate::data::executor::core_loop::CoreLoop;

impl CoreLoop {
    /// Fold this tick's pressure inputs into the core's intake throttle.
    ///
    /// Two inputs, combined by taking the more restrictive:
    ///
    /// - **Engine memory pressure** — worst budget across this core's engines.
    /// - **Response-ring utilization** — every request taken in owes a
    ///   response to that ring.
    ///
    /// The inbound request ring is not an input: a full request ring calls
    /// for a faster drain. Called once per tick, before `drain_requests`.
    pub fn apply_spsc_pressure(&mut self) {
        let memory = self.governor.worst_engine_pressure();
        let response_utilization = self.response_tx.utilization();

        let Some(level) = self.throttle.observe(memory, response_utilization) else {
            return;
        };

        let core = self.core_id;
        let read_depth = level.read_depth();
        match level {
            ThrottleLevel::Full => info!(
                core,
                read_depth, "SPSC intake throttle released — full read depth restored"
            ),
            ThrottleLevel::Throttled | ThrottleLevel::Suspended => warn!(
                core,
                level = level.label(),
                read_depth,
                memory = ?memory,
                response_utilization,
                "SPSC intake throttled"
            ),
        }
    }
}

#[cfg(test)]
#[path = "apply_tests.rs"]
mod tests;
