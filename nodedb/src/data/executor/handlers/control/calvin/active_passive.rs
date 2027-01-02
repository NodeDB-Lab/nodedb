// SPDX-License-Identifier: BUSL-1.1

//! Passive and active participants for a dependent-read Calvin transaction.

use std::collections::BTreeMap;
use std::panic::{AssertUnwindSafe, catch_unwind};

use tracing::{debug, info_span};

use nodedb_cluster::calvin::types::PassiveReadKey;
use nodedb_types::Value;

use crate::bridge::envelope::{ErrorCode, Response, StageVote, Status};
use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::core_loop::commit_pending::{PendingCommit, StagedPlans};
use crate::data::executor::handlers::control::calvin_reply::CalvinStaging;
use crate::data::executor::task::ExecutionTask;
use crate::types::TenantId;
use nodedb_physical::physical_plan::PhysicalPlan;
use nodedb_physical::physical_plan::meta::PassiveReadKeyId;

use crate::data::executor::handlers::control::calvin_txn_id::calvin_synthetic_txn_id;
use crate::data::panic_payload::panic_payload_to_string;

use super::shared::CalvinExecCtx;
use super::snapshot_vote::CalvinSnapshot;

impl CoreLoop {
    /// Execute a passive-participant dependent-read Calvin txn.
    ///
    /// Reads each key from base storage and returns a zerompk-encoded
    /// `Vec<(PassiveReadKeyId, Value)>` as the response payload. The
    /// scheduler holds the transaction's locks on these keys, so no other
    /// write changes them before the transaction's verdict. A successful
    /// read votes commit: a passive participant writes nothing. The scheduler
    /// proposes the payload as a `ReplicatedWrite::CalvinReadResult` entry
    /// to the data group of every active vShard.
    pub(in crate::data::executor) fn execute_calvin_execute_passive(
        &mut self,
        task: &ExecutionTask,
        epoch: u64,
        position: u32,
        tenant_id: &TenantId,
        keys_to_read: &[PassiveReadKey],
    ) -> Response {
        debug!(
            core = self.core_id,
            epoch,
            position,
            vshard_id = task.request.vshard_id.as_u32(),
            key_count = keys_to_read.len(),
            "calvin execute passive: reading keys"
        );

        let database_id = task.request.database_id.as_u64();
        let mut results: Vec<(PassiveReadKeyId, Value)> = Vec::with_capacity(keys_to_read.len());
        for passive_key in keys_to_read {
            // Fails the read of one collection's rows with a typed error, so
            // a test can check that the error reaches the client.
            #[cfg(feature = "failpoints")]
            if let Some(detail) = crate::fail_point::eval_fail(
                self.fail_scope,
                &format!(
                    "calvin::passive_read::{}",
                    passive_key.engine_key.collection()
                ),
            ) {
                return self.passive_read_refused(task, ErrorCode::DataException { detail });
            }
            match self.read_passive_key(database_id, tenant_id, &passive_key.engine_key) {
                Ok(values) => results.extend(values),
                Err(code) => return self.passive_read_refused(task, code),
            }
        }

        match zerompk::to_msgpack_vec(&results) {
            Ok(payload) => {
                let mut response = self.response_with_payload(task, payload);
                response.stage_vote = Some(StageVote::Commit);
                response
            }
            Err(e) => self.response_error(
                task,
                ErrorCode::Internal {
                    detail: format!("calvin passive read encode: {e}"),
                },
            ),
        }
    }

    /// The answer of a passive read that failed with `code`: an abort stage
    /// vote whose refusal is the error, so the participant's abort vote
    /// carries it to the client.
    fn passive_read_refused(&self, task: &ExecutionTask, code: ErrorCode) -> Response {
        let mut response = self.response_error(task, code);
        response.stage_vote = Some(StageVote::ParticipantError);
        response
    }

    /// Stage an active-participant dependent-read Calvin txn for commit.
    ///
    /// Mirrors [`CoreLoop::execute_calvin_execute_static`]: it performs NO base
    /// mutation and fires NO side effects. It stages each write plan into
    /// `txn_overlays` under the synthetic `TxnId` and buffers the plans in
    /// `commit_pending`, so a subsequent `CalvinResolve` builds one redo record
    /// and [`CoreLoop::install_calvin_redo`] installs it.
    ///
    /// A predicate plan checks its OLLP prediction as it stages, on this path
    /// and the static one alike. A mismatch returns `OllpRetryRequired` and
    /// drops everything staged, so no redo entry exists for it. The Control
    /// Plane scheduler releases locks and re-recons on `OllpRetryRequired`.
    ///
    /// The coordinator bakes the values it read into concrete point ops, so
    /// the plans are self-contained and stage byte-identically to the static
    /// path. The scheduler compared `injected_reads` with those values before
    /// it dispatched this stage, and a mismatch never reaches the core.
    pub(in crate::data::executor) fn execute_calvin_execute_active(
        &mut self,
        task: &ExecutionTask,
        ctx: CalvinExecCtx,
        tenant_id: &TenantId,
        plans: &[PhysicalPlan],
        injected_reads: &BTreeMap<PassiveReadKeyId, Value>,
        snapshot: CalvinSnapshot<'_>,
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
            injected_count = injected_reads.len(),
            "calvin execute active"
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

        let synthetic_txn_id = match calvin_synthetic_txn_id(epoch, position, vshard_id) {
            Ok(id) => id,
            Err(e) => return self.calvin_stage_failure(task, epoch, position, vshard_id, e),
        };
        // Staging reads the epoch's time anchor and the transaction's
        // ordinal, so every replica stages the same images.
        let prev_epoch_ms = self.epoch_system_ms;
        let prev_tenant = self.active_tenant.replace(*tenant_id);
        self.epoch_system_ms = Some(epoch_system_ms);
        self.apply_scope.calvin_txn_ordinal =
            Some(nodedb_types::calvin_txn_ordinal(epoch_system_ms, position));
        // A panic while staging drops the staged state like any refusal,
        // instead of unwinding past a half-staged overlay.
        let staged = catch_unwind(AssertUnwindSafe(|| {
            let mut staging = CalvinStaging::default();
            for plan in plans {
                self.stage_calvin_plan(task, synthetic_txn_id, *tenant_id, plan, &mut staging)?;
            }
            // A committed slice cannot abort: every check its install runs
            // runs here, so a refusal is this slice's abort vote.
            self.check_calvin_commit_boundary(task, synthetic_txn_id, *tenant_id, plans)?;
            self.finish_calvin_staging(synthetic_txn_id, tenant_id.as_u64(), staging)
        }));
        self.apply_scope.calvin_txn_ordinal = None;
        self.epoch_system_ms = prev_epoch_ms;
        self.active_tenant = prev_tenant;
        let (reply, images) = match staged {
            Ok(Ok(parts)) => parts,
            Ok(Err(e)) => return self.calvin_stage_failure(task, epoch, position, vshard_id, e),
            Err(payload) => {
                return self.calvin_stage_failure(
                    task,
                    epoch,
                    position,
                    vshard_id,
                    ErrorCode::Internal {
                        detail: format!(
                            "panic while staging active Calvin transaction: {}",
                            panic_payload_to_string(payload.as_ref())
                        ),
                    },
                );
            }
        };

        // The slice's read set and writes validate against the transaction's
        // snapshot exactly as a static stage's do.
        let vote = match self.calvin_snapshot_vote(
            task,
            tenant_id.as_u64(),
            &snapshot,
            plans,
            nodedb_types::calvin_txn_ordinal(epoch_system_ms, position),
        ) {
            Ok(vote) => vote,
            Err(e) => return self.calvin_stage_failure(task, epoch, position, vshard_id, e),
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
            // The OLLP check passed above. The vote is the snapshot's.
            stage_vote: Some(vote),
            read_vshards: crate::types::ReadShards::new(),
            write_set: Vec::new(),
            read_surrogates: None,
        }
    }
}

#[cfg(test)]
#[path = "active_passive_tests.rs"]
mod tests;
