// SPDX-License-Identifier: BUSL-1.1

//! Refresh cuts of continuous aggregates on the Data Plane.
//!
//! A cut arrives as a replicated write and applies with nothing else of its
//! data group in flight. The apply flushes the root's memtable, records the
//! partitions the aggregate still has to fold, and writes the image before
//! it answers. The maintenance tick folds those partitions under the
//! per-tick budget.
//!
//! `REFRESH CONTINUOUS AGGREGATE` then waits for its cut. The core holds the
//! wait request. While it holds a wait, every `tick()` runs one budgeted fold
//! pass and answers the waits whose cut is fully folded. So the wait never
//! depends on the maintenance pass, and the fold never blocks the core. The
//! request deadline bounds the wait.
//!
//! The cut applies on the core that owns the root's vShard. A wait that
//! reaches any other core answers at once: that core holds no cut state.

use nodedb_physical::physical_plan::{MetaOp, PhysicalPlan, RefreshCut};
use nodedb_types::timeseries::PartitionState;

use crate::bridge::dispatch::BridgeResponse;
use crate::bridge::envelope::{ErrorCode, Response};
use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::task::ExecutionTask;
use crate::engine::timeseries::continuous_agg::{CutOutcome, CutStatus};
use crate::types::{DatabaseId, TenantId};

/// A `REFRESH CONTINUOUS AGGREGATE` waiting for its cut.
pub struct CaggRefreshWaiter {
    task: ExecutionTask,
    /// The aggregate's root source, as the wait names it.
    root: String,
    name: String,
    refresh_id: u64,
}

impl CoreLoop {
    /// Apply refresh cut `cut` of an aggregate rooted at `collection`.
    pub(in crate::data::executor) fn execute_cagg_refresh_cut(
        &mut self,
        task: &ExecutionTask,
        collection: &str,
        cut: &RefreshCut,
    ) -> Response {
        let now_ms = self.ingest_now_ms();
        match self.apply_cagg_refresh_cut(
            task.request.database_id,
            task.request.tenant_id,
            collection,
            cut,
            now_ms,
        ) {
            Ok(()) => self.response_ok(task),
            Err(e) => self.response_error(task, e),
        }
    }

    /// The name of every partition of `root` not deleted, sorted.
    pub(super) fn ts_live_partitions(
        &self,
        database_id: DatabaseId,
        tenant_id: TenantId,
        root: &str,
    ) -> Vec<String> {
        let mut live: Vec<String> = self
            .ts_registries
            .get(&(database_id, tenant_id, root.to_string()))
            .map(|registry| {
                registry
                    .iter()
                    .filter(|(_, entry)| entry.meta.state != PartitionState::Deleted)
                    .map(|(_, entry)| entry.dir_name.clone())
                    .collect()
            })
            .unwrap_or_default();
        live.sort_unstable();
        live
    }

    fn apply_cagg_refresh_cut(
        &mut self,
        database_id: DatabaseId,
        tenant_id: TenantId,
        root: &str,
        cut: &RefreshCut,
        now_ms: i64,
    ) -> crate::Result<()> {
        self.ensure_ts_registry(tenant_id, database_id, root)?;
        self.load_cagg_images(database_id.as_u64(), tenant_id.as_u64(), root);
        // Every row of every record before the cut lands in a partition, and
        // no row after it can: nothing else of the group is in flight.
        self.flush_ts_collection(tenant_id, database_id, root, now_ms)?;
        self.finish_cagg_refresh_cut(database_id, tenant_id, root, cut, now_ms)
    }

    /// Post-flush half of `apply_cagg_refresh_cut`: record the cut, advance
    /// the rewrite ordinal, and persist the aggregate image.
    pub(super) fn finish_cagg_refresh_cut(
        &mut self,
        database_id: DatabaseId,
        tenant_id: TenantId,
        root: &str,
        cut: &RefreshCut,
        now_ms: i64,
    ) -> crate::Result<()> {
        let (db, tid) = (database_id.as_u64(), tenant_id.as_u64());
        let live = self.ts_live_partitions(database_id, tenant_id, root);
        let outcome = self.continuous_agg_mgr.apply_cut(db, tid, root, cut, &live);
        tracing::debug!(
            core = self.core_id,
            collection = %root,
            aggregate = %cut.aggregate,
            refresh_id = cut.refresh_id,
            ?outcome,
            "continuous aggregate refresh cut"
        );
        if matches!(outcome, CutOutcome::Duplicate | CutOutcome::Superseded)
            || self.continuous_agg_mgr.is_quarantined(db, tid, root)
        {
            return Ok(());
        }
        // The cut changes the aggregate's buckets at its own ordinal. A
        // snapshot read below it refuses: the buckets it saw are gone.
        let ordinal = self.ts_batch_ordinal(super::TimeseriesApplyMode::Immediate, now_ms);
        self.continuous_agg_mgr
            .note_rewritten(db, tid, root, &cut.aggregate, ordinal);
        // The image holds the cut before the apply answers, so the group's
        // applied index never passes a cut a restart would not find.
        if let Err(e) = self.persist_cagg_image(db, tid, root) {
            self.continuous_agg_mgr.mark_image_dirty(db, tid, root);
            crate::diag::continuous_aggregate_state_fault(&e, "image_write", db, tid, root);
            return Err(e);
        }
        Ok(())
    }

    /// Intercept a `TimeseriesOp::RefreshAggregate` cut whose memtable spans
    /// enough buckets to offload onto `ts_flush_worker`, fencing only its own
    /// collection so unrelated collections keep executing uninterrupted (#790).
    pub(in crate::data::executor) fn hold_cagg_refresh_cut(
        &mut self,
        task: ExecutionTask,
    ) -> Option<ExecutionTask> {
        if let Some(coll) = ts_op_collection(task.plan()) {
            let key = (
                task.request.database_id,
                task.request.tenant_id,
                coll.to_owned(),
            );
            if self.ts_replay.flush_worker.is_fenced(&key) {
                self.ts_replay.flush_worker.push_fenced(&key, task);
                return None;
            }
        }
        let (root, cut) = match task.plan() {
            PhysicalPlan::Timeseries(
                nodedb_physical::physical_plan::TimeseriesOp::RefreshAggregate { collection, cut },
            ) => (collection.as_str().to_owned(), cut.clone()),
            _ => return Some(task),
        };
        let (db, tid) = (task.request.database_id, task.request.tenant_id);
        let key = (db, tid, root.clone());
        let now_ms = self.ingest_now_ms();
        if let Err(e) = self.ensure_ts_registry(tid, db, &root) {
            let resp = self.response_error(&task, e);
            self.complete_run(task, false, resp);
            return None;
        }
        self.load_cagg_images(db.as_u64(), tid.as_u64(), &root);
        match self.try_offload_ts_flush(tid, db, &root, now_ms) {
            Ok(true) => {
                self.ts_replay.flush_worker.park_cut(
                    key,
                    crate::data::executor::core_loop::ts_flush_worker::PendingTsCaggCut {
                        task,
                        root,
                        cut,
                        now_ms,
                    },
                );
                None
            }
            Ok(false) => Some(task),
            Err(e) => {
                let resp = self.response_error(&task, e);
                self.complete_run(task, false, resp);
                None
            }
        }
    }

    /// Hold a refresh wait until its cut is fully folded. Returns the task
    /// unchanged when it is anything else.
    pub(in crate::data::executor) fn hold_cagg_refresh_await(
        &mut self,
        task: ExecutionTask,
    ) -> Option<ExecutionTask> {
        let wait = match task.plan() {
            PhysicalPlan::Meta(MetaOp::AwaitContinuousAggregateRefresh {
                collection,
                name,
                refresh_id,
            }) => Some((collection.as_str().to_string(), name.clone(), *refresh_id)),
            _ => None,
        };
        let Some((root, name, refresh_id)) = wait else {
            return Some(task);
        };
        self.maintenance
            .cagg_refresh_waiters
            .push(CaggRefreshWaiter {
                task,
                root,
                name,
                refresh_id,
            });
        // A cut with nothing to fold answers on this tick.
        self.answer_cagg_refresh_waiters();
        None
    }

    /// The answer to a refresh wait of aggregate `name`, rooted at `root`,
    /// now, or `None` while its cut folds. A core that does not own `root`
    /// holds no cut state, so it answers at once: the owning core's answer
    /// is the wait's verdict.
    pub(in crate::data::executor) fn cagg_refresh_answer(
        &self,
        task: &ExecutionTask,
        root: &str,
        name: &str,
        refresh_id: u64,
    ) -> Option<Response> {
        match self.owns_collection(task.request.database_id, root) {
            Ok(true) => {}
            Ok(false) => return Some(self.response_ok(task)),
            Err(e) => return Some(self.response_error(task, e)),
        }
        let status = self.continuous_agg_mgr.cut_status(
            task.request.database_id.as_u64(),
            task.request.tenant_id.as_u64(),
            name,
            refresh_id,
        );
        match status {
            CutStatus::Complete => Some(self.response_ok(task)),
            CutStatus::Stale => Some(self.response_error(
                task,
                crate::Error::ObjectNotInPrerequisiteState {
                    object: format!("continuous aggregate '{name}'"),
                    detail: "it is stale and takes no fold; drop and re-create it".into(),
                },
            )),
            // no-determinism: the deadline bounds only when the answer is
            // sent; the cut and its fold do not depend on it.
            CutStatus::Waiting if std::time::Instant::now() > task.request.deadline => {
                Some(self.response_error(task, ErrorCode::DeadlineExceeded))
            }
            CutStatus::Waiting => None,
        }
    }

    /// Answer every refresh wait whose cut completed, whose aggregate is
    /// stale, or whose deadline passed. Called from `tick()` and after each
    /// fold pass.
    pub fn answer_cagg_refresh_waiters(&mut self) {
        if self.maintenance.cagg_refresh_waiters.is_empty() {
            return;
        }
        let waiters = std::mem::take(&mut self.maintenance.cagg_refresh_waiters);
        for waiter in waiters {
            let answer = self.cagg_refresh_answer(
                &waiter.task,
                &waiter.root,
                &waiter.name,
                waiter.refresh_id,
            );
            match answer {
                Some(response) => self.send_cagg_refresh_answer(response),
                None => self.maintenance.cagg_refresh_waiters.push(waiter),
            }
        }
    }

    /// Drive the refresh waits and continuous-aggregate reads this core
    /// holds. Called from `tick()`.
    ///
    /// While a wait or a read is held, each call runs one fold pass under the
    /// per-tick budget, then answers what is done. So a held request
    /// completes on any loop that runs `tick()`, without the maintenance
    /// pass. With nothing held, the call does nothing.
    ///
    /// While an install fence is armed, the fold pass and the read answers
    /// wait. A refresh wait still answers: that check reads the cut status
    /// and writes nothing, so a wait past its deadline answers.
    pub fn drive_cagg_waiters(&mut self) {
        if self.maintenance.cagg_refresh_waiters.is_empty()
            && self.maintenance.cagg_read_waiters.is_empty()
        {
            return;
        }
        if self.has_install_fence() {
            self.answer_cagg_refresh_waiters();
            return;
        }
        let now_ms = self.ingest_now_ms();
        self.fold_pending_cagg_partitions(now_ms);
        // A pass with no root to work returns before it answers.
        self.answer_cagg_refresh_waiters();
        self.answer_cagg_read_waiters();
    }

    fn send_cagg_refresh_answer(&mut self, response: Response) {
        if let Err(e) = self
            .response_tx
            .try_push(BridgeResponse { inner: response })
        {
            tracing::warn!(
                core = self.core_id,
                error = %e,
                "failed to send a REFRESH CONTINUOUS AGGREGATE answer: response queue full"
            );
        }
    }
}

fn ts_op_collection(plan: &PhysicalPlan) -> Option<&str> {
    fn inner_collection(op: &nodedb_physical::physical_plan::TimeseriesOp) -> Option<&str> {
        use nodedb_physical::physical_plan::TimeseriesOp;
        match op {
            TimeseriesOp::Scan { collection, .. }
            | TimeseriesOp::Ingest { collection, .. }
            | TimeseriesOp::Truncate { collection, .. }
            | TimeseriesOp::RefreshAggregate { collection, .. }
            | TimeseriesOp::Partitions { collection, .. }
            | TimeseriesOp::ReadAggregate { collection, .. } => Some(collection.as_str()),
            TimeseriesOp::ResolveIngest(inner) => inner_collection(&inner.ingest),
        }
    }
    match plan {
        PhysicalPlan::Timeseries(op) => inner_collection(op),
        _ => None,
    }
}

#[cfg(test)]
#[path = "cagg_cut_tests.rs"]
mod tests;
