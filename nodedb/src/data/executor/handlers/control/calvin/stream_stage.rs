// SPDX-License-Identifier: BUSL-1.1

//! Streamed multi-part Calvin staging (`MetaOp::CalvinStagePart` and
//! `MetaOp::CalvinStageFinish`).
//!
//! Instead of buffering an entire multi-part transaction's `Vec<PhysicalPlan>`
//! in RAM on the Data Plane, each `CalvinStagePart` stages one part's plans
//! into the synthetic overlay and spills that batch to
//! `{txn-spill}/core-{id}/{synthetic_txn}/plans.bin`. `CalvinStageFinish`
//! closes the spill writer, checks the commit boundary and snapshot vote in a
//! streaming pass, settles `RETURNING` images and the slice reply, and
//! publishes `PendingCommit`.

use std::panic::{AssertUnwindSafe, catch_unwind};

use tracing::{debug, info_span};

use crate::bridge::envelope::{ErrorCode, Response, Status};
use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::core_loop::calvin_state::CalvinStageSession;
use crate::data::executor::core_loop::commit_pending::{PendingCommit, StagedPlans};
use crate::data::executor::handlers::control::calvin_reply::CalvinStaging;
use crate::data::executor::handlers::control::calvin_txn_id::calvin_synthetic_txn_id;
use crate::data::executor::handlers::join::SpillPartitionWriter;
use crate::data::executor::handlers::transaction::overlay_gauge::txn_spill_dir;
use crate::data::executor::task::ExecutionTask;
use crate::data::panic_payload::panic_payload_to_string;
use crate::types::{TenantId, TxnId};
use nodedb_physical::physical_plan::PhysicalPlan;

use super::shared::CalvinExecCtx;
use super::snapshot_vote::CalvinSnapshot;

impl CoreLoop {
    /// Stage one part's local plans for a multi-part Calvin transaction and
    /// append the batch to the transaction's spill file.
    pub(in crate::data::executor) fn execute_calvin_stage_part(
        &mut self,
        task: &ExecutionTask,
        ctx: CalvinExecCtx,
        tenant_id: &TenantId,
        plans: &[PhysicalPlan],
        body_plans: &[u32],
    ) -> Response {
        let CalvinExecCtx {
            epoch,
            position,
            epoch_system_ms,
        } = ctx;
        let vshard_id = task.request.vshard_id.as_u32();
        let _span = info_span!(
            "executor_stage_part",
            epoch,
            position,
            vshard = vshard_id,
            tenant_id = tenant_id.as_u64(),
            plan_count = plans.len(),
            trace_id = ?task.request.trace_id,
        )
        .entered();

        let synthetic_txn_id = match calvin_synthetic_txn_id(epoch, position, vshard_id) {
            Ok(id) => id,
            Err(error) => {
                return self.calvin_stage_failure(task, epoch, position, vshard_id, error);
            }
        };
        let key = (epoch, position, vshard_id);
        if self.calvin.commit_pending.contains_key(&key) {
            return self.calvin_stage_failure(
                task,
                epoch,
                position,
                vshard_id,
                ErrorCode::Internal {
                    detail: format!(
                        "calvin stage part: epoch={epoch} position={position} vshard={vshard_id} \
                         already finished staging"
                    ),
                },
            );
        }

        let mut session =
            self.calvin
                .stage_sessions
                .remove(&key)
                .unwrap_or_else(|| CalvinStageSession {
                    tenant_id: *tenant_id,
                    epoch_system_ms,
                    staging: CalvinStaging::default(),
                    plans_writer: None,
                    plans_path: txn_spill_dir(&self.data_dir, self.core_id, synthetic_txn_id)
                        .join("plans.bin"),
                    spilled_any: false,
                    plans_lease: self.spill_quota.lease(*tenant_id, true),
                });
        if session.tenant_id != *tenant_id || session.epoch_system_ms != epoch_system_ms {
            drop(session);
            return self.calvin_stage_failure(
                task,
                epoch,
                position,
                vshard_id,
                ErrorCode::Internal {
                    detail: format!(
                        "calvin stage part: mismatched session context for epoch={epoch} \
                         position={position} vshard={vshard_id}"
                    ),
                },
            );
        }

        let prev_epoch_ms = self.epoch_system_ms;
        let prev_tenant = self.active_tenant.replace(*tenant_id);
        self.epoch_system_ms = Some(epoch_system_ms);
        self.apply_scope.calvin_txn_ordinal =
            Some(nodedb_types::calvin_txn_ordinal(epoch_system_ms, position));
        let step = catch_unwind(AssertUnwindSafe(|| {
            self.stage_part_batch(
                task,
                synthetic_txn_id,
                *tenant_id,
                plans,
                body_plans,
                &mut session,
            )
        }));
        self.apply_scope.calvin_txn_ordinal = None;
        self.epoch_system_ms = prev_epoch_ms;
        self.active_tenant = prev_tenant;

        match step {
            Ok(Ok(())) => {
                self.calvin.stage_sessions.insert(key, session);
                self.response_ok(task)
            }
            Ok(Err(error)) => {
                drop(session);
                self.calvin_stage_failure(task, epoch, position, vshard_id, error)
            }
            Err(payload) => {
                drop(session);
                self.calvin_stage_failure(
                    task,
                    epoch,
                    position,
                    vshard_id,
                    ErrorCode::Internal {
                        detail: format!(
                            "panic while staging Calvin part: {}",
                            panic_payload_to_string(payload.as_ref())
                        ),
                    },
                )
            }
        }
    }

    fn stage_part_batch(
        &mut self,
        task: &ExecutionTask,
        synthetic_txn_id: TxnId,
        tenant_id: TenantId,
        plans: &[PhysicalPlan],
        body_plans: &[u32],
        session: &mut CalvinStageSession,
    ) -> Result<(), ErrorCode> {
        if plans.is_empty() {
            return Ok(());
        }
        for (index, plan) in plans.iter().enumerate() {
            let body = u32::try_from(index).is_ok_and(|i| body_plans.contains(&i));
            self.begin_calvin_plan_staging(task, synthetic_txn_id, tenant_id, plan, body);
            self.stage_calvin_plan(
                task,
                synthetic_txn_id,
                tenant_id,
                plan,
                &mut session.staging,
            )?;
            crate::fail_point!(self.fail_scope, "calvin_static::during_overlay_stage");
        }
        let encoded = zerompk::to_msgpack_vec(&plans).map_err(|e| ErrorCode::Internal {
            detail: format!("calvin stage part: encode spilled plan batch: {e}"),
        })?;
        if session.plans_writer.is_none() {
            session
                .plans_lease
                .try_charge((4usize + encoded.len()) as u64)
                .map_err(crate::Error::from)?;
            if let Some(parent) = session.plans_path.parent() {
                std::fs::create_dir_all(parent).map_err(|e| ErrorCode::Internal {
                    detail: format!(
                        "calvin stage part: create spill dir {}: {e}",
                        parent.display()
                    ),
                })?;
            }
            let mut writer = SpillPartitionWriter::create(&session.plans_path)?;
            writer.append_row(&encoded)?;
            session.plans_writer = Some(writer);
            session.spilled_any = true;
        } else if let Some(writer) = session.plans_writer.as_mut() {
            writer.append_row_charged(&encoded, Some(&mut session.plans_lease))?;
            session.spilled_any = true;
        }
        Ok(())
    }

    /// Finalize a streamed multi-part Calvin stage on this core.
    pub(in crate::data::executor) fn execute_calvin_stage_finish(
        &mut self,
        task: &ExecutionTask,
        ctx: CalvinExecCtx,
        tenant_id: &TenantId,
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
            read_count = snapshot.reads.len(),
            "calvin streamed stage finish"
        );
        let _span = info_span!(
            "executor_stage_finish",
            epoch,
            position,
            vshard = vshard_id,
            tenant_id = tenant_id.as_u64(),
            trace_id = ?task.request.trace_id,
        )
        .entered();

        let synthetic_txn_id = match calvin_synthetic_txn_id(epoch, position, vshard_id) {
            Ok(id) => id,
            Err(error) => {
                return self.calvin_stage_failure(task, epoch, position, vshard_id, error);
            }
        };
        let key = (epoch, position, vshard_id);
        if self.calvin.commit_pending.contains_key(&key) {
            return self.calvin_stage_failure(
                task,
                epoch,
                position,
                vshard_id,
                ErrorCode::Internal {
                    detail: format!(
                        "calvin stage finish: epoch={epoch} position={position} vshard={vshard_id} \
                         already staged"
                    ),
                },
            );
        }

        let (staging, staged_plans, spill_lease) = match self.calvin.stage_sessions.remove(&key) {
            Some(mut session) => {
                if session.tenant_id != *tenant_id || session.epoch_system_ms != epoch_system_ms {
                    drop(session);
                    return self.calvin_stage_failure(
                        task,
                        epoch,
                        position,
                        vshard_id,
                        ErrorCode::Internal {
                            detail: format!(
                                "calvin stage finish: mismatched session context for epoch={epoch} \
                                 position={position} vshard={vshard_id}"
                            ),
                        },
                    );
                }
                if let Some(writer) = session.plans_writer.take()
                    && let Err(error) = writer.finish()
                {
                    return self.calvin_stage_failure(task, epoch, position, vshard_id, error);
                }
                let spill_lease = session.spilled_any.then_some(session.plans_lease);
                let staged_plans = if session.spilled_any {
                    StagedPlans::Spilled {
                        path: session.plans_path,
                    }
                } else {
                    StagedPlans::Inline(Vec::new())
                };
                (session.staging, staged_plans, spill_lease)
            }
            None => (
                CalvinStaging::default(),
                StagedPlans::Inline(Vec::new()),
                None,
            ),
        };

        let prev_epoch_ms = self.epoch_system_ms;
        self.epoch_system_ms = Some(epoch_system_ms);
        self.apply_scope.calvin_txn_ordinal =
            Some(nodedb_types::calvin_txn_ordinal(epoch_system_ms, position));
        let finish_result = catch_unwind(AssertUnwindSafe(|| {
            self.check_calvin_commit_boundary_staged(
                task,
                synthetic_txn_id,
                *tenant_id,
                &staged_plans,
            )?;
            self.finish_calvin_staging(synthetic_txn_id, tenant_id.as_u64(), staging)
        }));
        self.apply_scope.calvin_txn_ordinal = None;
        self.epoch_system_ms = prev_epoch_ms;
        let (reply, images) = match finish_result {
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
                            "panic while finalizing Calvin streamed stage: {}",
                            panic_payload_to_string(payload.as_ref())
                        ),
                    },
                );
            }
        };

        let vote = match self.calvin_snapshot_vote_staged(
            task,
            tenant_id.as_u64(),
            &snapshot,
            &staged_plans,
            nodedb_types::calvin_txn_ordinal(epoch_system_ms, position),
        ) {
            Ok(vote) => vote,
            Err(error) => {
                return self.calvin_stage_failure(task, epoch, position, vshard_id, error);
            }
        };

        let payload = match super::shared::stage_images_payload(&images) {
            Ok(payload) => payload,
            Err(error) => {
                return self.calvin_stage_failure(task, epoch, position, vshard_id, error);
            }
        };

        self.calvin.commit_pending.insert(
            key,
            PendingCommit {
                plans: staged_plans,
                tenant_id: *tenant_id,
                epoch_system_ms,
                reply,
                spill_lease,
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
