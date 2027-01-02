// SPDX-License-Identifier: BUSL-1.1

//! Static-set multi-shard Calvin transaction staging.

use std::panic::{AssertUnwindSafe, catch_unwind};

use tracing::{debug, info_span};

use crate::bridge::envelope::{ErrorCode, Response, Status};
use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::core_loop::commit_pending::{PendingCommit, StagedPlans};
use crate::data::executor::handlers::control::calvin_reply::CalvinStaging;
use crate::data::executor::task::ExecutionTask;
use crate::types::TenantId;
use nodedb_physical::physical_plan::PhysicalPlan;

use crate::data::executor::handlers::control::calvin_txn_id::calvin_synthetic_txn_id;
use crate::data::panic_payload::panic_payload_to_string;

use super::shared::CalvinExecCtx;
use super::snapshot_vote::CalvinSnapshot;

impl CoreLoop {
    /// Validate a static-set Calvin transaction and stage it for commit.
    ///
    /// Computes the local commit vote by checking whether this participant's
    /// slice of the transaction's versioned read-set is still current at the
    /// snapshot ordinal, then STAGES the write plans into
    /// the synthetic overlay and the commit-pending buffer keyed by
    /// `(epoch, position)`. It performs NO base mutation and fires NO side
    /// effects. Nothing is observable until the apply of the slice's stamped
    /// redo entry installs it, or [`CoreLoop::execute_calvin_drop`] discards
    /// the staged state. The response carries the vote on `stage_vote`. Staging runs
    /// under the epoch's deterministic time anchor, which the pending entry
    /// keeps for resolve. `body_plans` indexes the plans a trigger body
    /// buffered: they stage under `Trigger`, so their rows fire no trigger.
    pub(in crate::data::executor) fn execute_calvin_execute_static(
        &mut self,
        task: &ExecutionTask,
        ctx: CalvinExecCtx,
        tenant_id: &TenantId,
        plans: &[PhysicalPlan],
        snapshot: CalvinSnapshot<'_>,
        body_plans: &[u32],
    ) -> Response {
        let CalvinExecCtx {
            epoch,
            position,
            epoch_system_ms,
        } = ctx;
        let vshard_id = task.request.vshard_id.as_u32();
        debug!(
            core = self.core_id,
            epoch,
            position,
            epoch_system_ms,
            vshard_id,
            plan_count = plans.len(),
            read_count = snapshot.reads.len(),
            "calvin stage for commit"
        );
        let _stage_span = info_span!(
            "executor_stage",
            epoch,
            position,
            vshard = vshard_id,
            tenant_id = tenant_id.as_u64(),
            trace_id = ?task.request.trace_id,
        )
        .entered();

        // Derive the synthetic transaction identity before ANY mutation. A
        // representational failure must not leave either a pending buffer or an
        // overlay behind for a transaction that cannot later be resolved.
        let synthetic_txn_id = match calvin_synthetic_txn_id(epoch, position, vshard_id) {
            Ok(id) => id,
            Err(error) => {
                return self.calvin_stage_failure(task, epoch, position, vshard_id, error);
            }
        };

        // Stage every plan before publishing `PendingCommit`. Panic isolation
        // cleans both staging representations after any failure. Staging reads
        // the epoch's time anchor and the transaction's ordinal, so every
        // replica stages the same images.
        let prev_epoch_ms = self.epoch_system_ms;
        let prev_tenant = self.active_tenant.replace(*tenant_id);
        self.epoch_system_ms = Some(epoch_system_ms);
        self.apply_scope.calvin_txn_ordinal =
            Some(nodedb_types::calvin_txn_ordinal(epoch_system_ms, position));
        let stage_result = catch_unwind(AssertUnwindSafe(|| {
            let mut staging = CalvinStaging::default();
            for (index, plan) in plans.iter().enumerate() {
                let body = u32::try_from(index).is_ok_and(|index| body_plans.contains(&index));
                self.begin_calvin_plan_staging(task, synthetic_txn_id, *tenant_id, plan, body);
                self.stage_calvin_plan(task, synthetic_txn_id, *tenant_id, plan, &mut staging)?;
                // Test-only fault boundary after a potentially-mutating stage.
                crate::fail_point!(self.fail_scope, "calvin_static::during_overlay_stage");
            }
            // A committed slice cannot abort: every check its install runs
            // runs here, so a refusal is this slice's abort vote.
            self.check_calvin_commit_boundary(task, synthetic_txn_id, *tenant_id, plans)?;
            self.finish_calvin_staging(synthetic_txn_id, tenant_id.as_u64(), staging)
        }));
        self.apply_scope.calvin_txn_ordinal = None;
        self.epoch_system_ms = prev_epoch_ms;
        self.active_tenant = prev_tenant;
        let (reply, images) = match stage_result {
            Ok(Ok(parts)) => parts,
            Ok(Err(error)) => {
                return self.calvin_stage_failure(task, epoch, position, vshard_id, error);
            }
            Err(payload) => {
                return self.calvin_stage_failure(
                    task,
                    epoch,
                    position,
                    vshard_id,
                    ErrorCode::Internal {
                        detail: format!(
                            "panic while staging static Calvin transaction: {}",
                            panic_payload_to_string(payload.as_ref())
                        ),
                    },
                );
            }
        };

        // Local commit vote: did anything this participant's slice read or
        // replaces move past the transaction's snapshot? Read-only: no base
        // mutation here. A conflict vote retains the fully staged state until
        // the durable global verdict.
        let vote = match self.calvin_snapshot_vote(
            task,
            tenant_id.as_u64(),
            &snapshot,
            plans,
            nodedb_types::calvin_txn_ordinal(epoch_system_ms, position),
        ) {
            Ok(vote) => vote,
            Err(error) => {
                return self.calvin_stage_failure(task, epoch, position, vshard_id, error);
            }
        };

        // The response carries the staged `RETURNING` images to the leader.
        let payload = match super::shared::stage_images_payload(&images) {
            Ok(payload) => payload,
            Err(error) => {
                return self.calvin_stage_failure(task, epoch, position, vshard_id, error);
            }
        };

        // Publish only a fully staged transaction. Resolve reads these plans
        // against the overlay; a global abort drops both.
        self.calvin.commit_pending.insert(
            (epoch, position, vshard_id),
            PendingCommit {
                plans: StagedPlans::Inline(plans.to_vec()),
                tenant_id: *tenant_id,
                epoch_system_ms,
                reply,
                spill_lease: None,
            },
        );

        Response {
            request_id: task.request_id(),
            status: Status::Ok,
            attempt: 1,
            partial: false,
            payload,
            watermark_lsn: self.watermark,
            error_code: None,
            stage_vote: Some(vote),
            read_vshards: crate::types::ReadShards::new(),
            write_set: Vec::new(),
            read_surrogates: None,
        }
    }
}

impl CoreLoop {
    /// Tell the transaction overlay the source `plan` stages under: `Trigger`
    /// for a body's plan, else the transaction's own.
    pub(super) fn begin_calvin_plan_staging(
        &mut self,
        task: &ExecutionTask,
        txn_id: crate::types::TxnId,
        tenant_id: TenantId,
        plan: &PhysicalPlan,
        body: bool,
    ) {
        let source = if body {
            crate::event::EventSource::Trigger
        } else {
            task.request.event_source
        };
        self.begin_plan_staging(txn_id, source, task.request.database_id, tenant_id, plan);
    }
}

#[cfg(test)]
#[path = "static_stage_tests.rs"]
mod tests;
