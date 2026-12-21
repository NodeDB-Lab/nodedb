// SPDX-License-Identifier: BUSL-1.1

//! The per-statement `AS OF SYSTEM TIME` pin of [`QueryContext`].

use nodedb_physical::physical_task::PhysicalTask;
use nodedb_sql::types::PlanCacheEligibility;

use super::QueryContext;
use crate::control::planner::sql_plan_convert::PlanningPurpose;
use crate::control::planner::system_cut::{
    holds_unpinned_cut, pin_statement_cuts, pin_txn_snapshot,
};
use crate::control::version_cleanup::check_history_window;

impl QueryContext {
    /// Pin every `AS OF SYSTEM TIME` cut of one statement's `tasks` under
    /// one read cut, and return the statement's cache verdict: a capped cut
    /// depends on when the statement ran, so the statement is
    /// `DataDependent`.
    ///
    /// Inside a transaction block every read reads the block's snapshot
    /// instead: a read that names no system time at `TxnSnapshot`, an
    /// `AS OF SYSTEM TIME` under the snapshot. The plan then depends on the
    /// block, so it is `DataDependent`.
    ///
    /// A read of a collection that is not bitemporal at a cut older than the
    /// snapshot age limit is refused: the cleanup horizon purges its history
    /// (`version_cleanup::check_history_window`).
    ///
    /// Metadata tasks are never dispatched and take no cut.
    ///
    /// A context with no live node takes no read cut. A statement that names
    /// an `AS OF SYSTEM TIME` is refused there: run unpinned, a future time
    /// reads later writes, and no node waits for the cut's marker. A statement
    /// that names no cut needs no node.
    pub(super) async fn pin_statement_cut(
        &self,
        tasks: &mut [PhysicalTask],
        purpose: PlanningPurpose,
        eligibility: PlanCacheEligibility,
    ) -> crate::Result<PlanCacheEligibility> {
        if purpose == PlanningPurpose::Metadata {
            return Ok(eligibility);
        }
        let state = self.cut_state.as_ref().and_then(|weak| weak.upgrade());
        if state.is_none() && holds_unpinned_cut(tasks) {
            return Err(crate::Error::Internal {
                detail: "AS OF SYSTEM TIME: no live node can pin the statement's read cut; \
                         the gateway is not installed or the node is shutting down. Retry once \
                         the node serves"
                    .into(),
            });
        }
        if let Some(snapshot) = self.txn_snapshot() {
            pin_txn_snapshot(tasks, snapshot.statement_cap());
            if let Some(state) = &state {
                check_history_window(state, tasks)?;
            }
            return Ok(PlanCacheEligibility::DataDependent);
        }
        let Some(state) = state else {
            return Ok(eligibility);
        };
        let pinning = pin_statement_cuts(&state, tasks).await?;
        // A cut on a collection whose history the cleanup horizon purges
        // reads one answer only while it is recent.
        let time_bound = check_history_window(&state, tasks)?;
        Ok(if pinning.capped || time_bound {
            PlanCacheEligibility::DataDependent
        } else {
            eligibility
        })
    }
}

#[cfg(test)]
#[path = "statement_cut_tests.rs"]
mod tests;
