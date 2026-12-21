// SPDX-License-Identifier: BUSL-1.1

//! `MetaOp::PurgeVersionsBelow`: one batch of this core's history purge
//! below the cleanup horizon.
//!
//! A request at a horizon this core holds no pass for starts a pass: it lists
//! every store to visit (`version_purge_units`) and drops every historical
//! CSR below the horizon. Each request then purges at most `batch_units`
//! stores, so other requests run between the batches, and answers how many
//! stores are still due. A repeated request at the same horizon continues
//! the pass.
//!
//! The purge removes only versions no read at or above the horizon reaches,
//! so every such read answers as before on this core. The newest-ordinal
//! cache forgets every value afterwards (`dispatch_meta`): a row whose
//! tombstone left lowers its slice's newest ordinal, and only to a value at
//! or below the horizon.

use nodedb_physical::physical_plan::{MirrorHistoryFloor, PURGE_REMAINING_KEY, RetainedHistory};

use crate::bridge::envelope::{ErrorCode, Response};
use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::core_loop::version_purge::PurgePass;
use crate::data::executor::response_codec;
use crate::data::executor::task::ExecutionTask;

impl CoreLoop {
    /// Run one batch of the pass at `horizon`. Answers `{"remaining": n}`.
    pub(in crate::data::executor::dispatch) fn meta_purge_versions_below(
        &mut self,
        task: &ExecutionTask,
        horizon: i64,
        batch_units: u32,
        retained: &[RetainedHistory],
        mirror_floors: &[MirrorHistoryFloor],
    ) -> Response {
        let state = &mut self.maintenance.version_purge;
        state.safe_horizon = state.safe_horizon.max(horizon);
        state.mirror_floors = mirror_floors.to_vec();
        let current = state.pass.take().filter(|pass| {
            pass.horizon == horizon
                && pass.retained == retained
                && pass.mirror_floors == mirror_floors
        });
        let mut pass = match current {
            Some(pass) => pass,
            None => match self.version_purge_units() {
                Ok(pending) => {
                    self.historical_csr.drop_below(horizon);
                    PurgePass {
                        horizon,
                        retained: retained.to_vec(),
                        mirror_floors: mirror_floors.to_vec(),
                        pending,
                    }
                }
                Err(e) => return self.response_error(task, ErrorCode::from(e)),
            },
        };

        let mut purged = 0usize;
        let mut failure = None;
        for _ in 0..batch_units.max(1) {
            let Some(unit) = pass.pending.pop_front() else {
                break;
            };
            match self.run_version_purge_unit(&pass, &unit) {
                Ok(count) => purged += count,
                Err(e) => {
                    // The failed store leaves the pass. The next pass, at a
                    // fresh horizon, visits it again.
                    failure = Some((unit, e));
                    break;
                }
            }
        }
        let remaining = pass.pending.len();
        self.maintenance.version_purge.pass = Some(pass);

        if let Some((unit, e)) = failure {
            tracing::warn!(
                core = self.core_id,
                horizon,
                unit = ?unit,
                error = %e,
                "version purge: a store did not purge"
            );
            return self.response_error(task, ErrorCode::from(e));
        }
        if purged > 0 {
            tracing::debug!(
                core = self.core_id,
                horizon,
                purged,
                remaining,
                "version purge batch"
            );
        }
        match response_codec::encode_count(PURGE_REMAINING_KEY, remaining) {
            Ok(bytes) => self.response_with_payload(task, bytes),
            Err(e) => self.response_error(task, ErrorCode::from(e)),
        }
    }
}

#[cfg(test)]
#[path = "version_purge_tests.rs"]
mod tests;
