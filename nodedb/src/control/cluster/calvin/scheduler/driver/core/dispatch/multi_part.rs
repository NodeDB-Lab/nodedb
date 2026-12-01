// SPDX-License-Identifier: BUSL-1.1

//! Streamed multi-part staging orchestration on the data-group leader.
//!
//! Reads at most one local part batch at a time from [`PartSpillStore`] via
//! [`PartsState::read_next_local_batch`], binds its identities, dispatches
//! `MetaOp::CalvinStagePart`, awaits its completion, and finishes with
//! `MetaOp::CalvinStageFinish`.

use std::time::Instant;

use nodedb_cluster::calvin::types::{SequencedTxn, TxClass};
use nodedb_physical::physical_plan::meta::MetaOp;
use nodedb_physical::physical_plan::{PhysicalPlan, RedoPins};

use super::super::deferred::{DispatchOutcome, DispatchStep};
use super::super::halt::{HaltReason, HaltStep};
use super::super::parts_assemble::StreamedSliceMeta;
use super::super::parts_error::PartsError;
use super::super::scheduler::Scheduler;
use crate::bridge::envelope::{Response, Status};
use crate::control::cluster::calvin::scheduler::driver::staged_returning::StagedReturning;
use crate::control::cluster::calvin::scheduler::driver::types::{CommitState, PendingTxn};
use crate::control::cluster::calvin::scheduler::lock_manager::TxnId;
use crate::event::EventSource;
use crate::types::{DatabaseId, TenantId};

struct PartDispatchCtx {
    next_after: Option<u32>,
    database_id: DatabaseId,
    tenant_id: TenantId,
    epoch_system_ms: i64,
    tx_class: std::sync::Arc<TxClass>,
    pins: Option<std::sync::Arc<RedoPins>>,
    event_source: EventSource,
}

impl Scheduler {
    /// Validate and stream-stage a static multi-part transaction.
    pub(super) fn dispatch_multi_part_static(
        &mut self,
        txn: SequencedTxn,
        txn_id: TxnId,
        lock_owner: TxnId,
    ) {
        let meta = match self.validate_multi_part(&txn, txn_id) {
            Ok(meta) => meta,
            Err(detail) => {
                self.reject_parts_error(txn, txn_id, lock_owner, &detail);
                return;
            }
        };
        if meta.local_task_count == 0
            && !super::super::routing::homes_versioned_read(
                &txn.tx_class.versioned_reads,
                txn.tx_class.database_id,
                self.vshard_id,
            )
        {
            self.parts.remove_assembly(txn_id);
            let e = crate::Error::Internal {
                detail: format!(
                    "calvin txn {}/{} homes no local write plans or reads for vshard {}",
                    txn.epoch, txn.position, self.vshard_id
                ),
            };
            self.reject_plan(txn, txn_id, lock_owner, &e);
            return;
        }
        self.start_multi_part_stage(txn, txn_id, lock_owner, meta);
    }

    /// Validate and stream-stage an active dependent-read multi-part txn.
    pub(super) fn dispatch_multi_part_active(
        &mut self,
        txn: SequencedTxn,
        txn_id: TxnId,
        lock_owner: TxnId,
    ) {
        let meta = match self.validate_multi_part(&txn, txn_id) {
            Ok(meta) => meta,
            Err(detail) => {
                self.reject_parts_error(txn, txn_id, lock_owner, &detail);
                return;
            }
        };
        if meta.local_task_count == 0 {
            self.parts.remove_assembly(txn_id);
            let e = crate::Error::Internal {
                detail: format!(
                    "calvin active txn {}/{} homes no local write plans for vshard {}",
                    txn.epoch, txn.position, self.vshard_id
                ),
            };
            self.reject_plan(txn, txn_id, lock_owner, &e);
            return;
        }
        self.start_multi_part_stage(txn, txn_id, lock_owner, meta);
    }

    pub(in crate::control::cluster::calvin::scheduler::driver::core) fn reject_parts_error(
        &mut self,
        txn: SequencedTxn,
        txn_id: TxnId,
        lock_owner: TxnId,
        detail: &PartsError,
    ) {
        self.parts.remove_assembly(txn_id);
        match detail {
            PartsError::SpillQuotaExceeded { .. } => {
                if !self.role.is_leader() {
                    self.follow(txn, txn_id, lock_owner);
                    return;
                }
                let text = detail.to_string();
                let code = crate::bridge::envelope::ErrorCode::ExecutionLimitExceeded {
                    detail: text.clone(),
                };
                let cause = crate::control::cluster::calvin::refusal::encode_refusal(&code)
                    .map_or_else(
                        |_| {
                            nodedb_cluster::calvin::AbortCause::from(
                                nodedb_cluster::calvin::AbortReason::ParticipantError,
                            )
                        },
                        nodedb_cluster::calvin::AbortCause::refused,
                    );
                self.park_unstaged_with(txn, txn_id, lock_owner, cause, text);
            }
            other => {
                let e = crate::Error::Internal {
                    detail: format!(
                        "calvin multi-part txn {}/{} for vshard {}: {other}",
                        txn.epoch, txn.position, self.vshard_id
                    ),
                };
                self.reject_plan(txn, txn_id, lock_owner, &e);
            }
        }
    }

    fn start_multi_part_stage(
        &mut self,
        txn: SequencedTxn,
        txn_id: TxnId,
        lock_owner: TxnId,
        meta: StreamedSliceMeta,
    ) {
        let StreamedSliceMeta {
            local_task_count,
            has_primary_write,
            raises_write_mark,
            has_returning,
            returning_indexes,
            scope,
        } = meta;

        let (superseded, gates) = self.check_incarnations(&txn.tx_class);
        let transcripts = self.returning_evals.transcripts_for(txn_id, &txn);
        let returning = StagedReturning::of_multi_part(returning_indexes, transcripts);
        let initial_state = if local_task_count == 0 {
            CommitState::Staged
        } else {
            CommitState::StagingParts { next_after: None }
        };

        self.pending.insert(
            txn_id,
            PendingTxn {
                txn,
                lock_owner,
                // no-determinism: observability timestamp, off WAL.
                dispatch_time: Instant::now(),
                has_primary_write,
                raises_write_mark,
                has_returning,
                commit_state: initial_state,
                awaiting: None,
                verdict_deadline: None,
                stage_error: None,
                scope,
                redo: None,
                superseded,
                gates,
                ungated: false,
                returning,
            },
        );

        if local_task_count == 0 {
            self.send_stage_finish(txn_id);
        } else {
            self.dispatch_next_stage_part(txn_id);
        }
    }

    /// Handle completion of one `CalvinStagePart` request during
    /// [`CommitState::StagingParts`].
    pub(in crate::control::cluster::calvin::scheduler::driver::core) fn handle_stage_part_completion(
        &mut self,
        txn_id: TxnId,
        response: Response,
    ) {
        if response.status != Status::Ok {
            // Data Plane already tore down partial session + overlay + spill.
            self.resolve_staged_commit(txn_id, &response);
            return;
        }
        self.dispatch_next_stage_part(txn_id);
    }

    /// Stream and dispatch the next non-empty local part batch, or transition
    /// to [`CommitState::Staged`] and dispatch `CalvinStageFinish`.
    fn dispatch_next_stage_part(&mut self, txn_id: TxnId) {
        let Some(mut ctx) =
            self.pending
                .get(&txn_id)
                .and_then(|pending| match pending.commit_state {
                    CommitState::StagingParts { next_after } => Some(PartDispatchCtx {
                        next_after,
                        database_id: pending.txn.tx_class.database_id,
                        tenant_id: pending.txn.tx_class.tenant_id,
                        epoch_system_ms: pending.txn.epoch_system_ms,
                        tx_class: std::sync::Arc::clone(&pending.txn.tx_class),
                        pins: pending.scope.request_pins(),
                        event_source: super::super::request::slice_event_source(
                            &pending.txn.tx_class,
                            &pending.scope,
                        ),
                    }),
                    _ => None,
                })
        else {
            return;
        };

        let batch = match self.parts.read_next_local_batch(
            txn_id,
            ctx.database_id,
            self.vshard_id,
            &mut ctx.next_after,
        ) {
            Ok(batch) => batch,
            Err(error) => {
                self.halt_apply(
                    txn_id,
                    HaltReason::LocalStageFailed,
                    HaltStep::Stage,
                    format!(
                        "calvin multi-part txn {}/{} failed reading spilled part: {error}",
                        txn_id.epoch, txn_id.position
                    ),
                );
                return;
            }
        };

        let Some(batch) = batch else {
            if let Some(pending) = self.pending.get_mut(&txn_id) {
                pending.commit_state = CommitState::Staged;
            }
            self.send_stage_finish(txn_id);
            return;
        };

        let class_body = &ctx.tx_class.body_plans;
        let mut part_body_plans = Vec::new();
        let mut plans = Vec::with_capacity(batch.tasks.len());
        for (local_idx, (global_task, plan)) in batch.tasks.into_iter().enumerate() {
            if class_body.binary_search(&global_task).is_ok()
                && let Ok(idx) = u32::try_from(local_idx)
            {
                part_body_plans.push(idx);
            }
            plans.push(plan);
        }

        let Some(identities) =
            self.bind_local_identities(&mut plans, ctx.database_id, ctx.tenant_id, txn_id)
        else {
            return;
        };

        if let Some(pending) = self.pending.get_mut(&txn_id) {
            pending.scope.identities.extend(identities);
            pending.commit_state = CommitState::StagingParts {
                next_after: ctx.next_after,
            };
        }

        let request_id = self.next_request_id();
        let plan = PhysicalPlan::Meta(MetaOp::CalvinStagePart {
            epoch: txn_id.epoch,
            position: txn_id.position,
            tenant_id: ctx.tenant_id,
            epoch_system_ms: ctx.epoch_system_ms,
            plans,
            body_plans: part_body_plans,
        });
        let mut request =
            self.build_exempt_request(request_id, ctx.tenant_id, ctx.database_id, plan, ctx.pins);
        request.event_source = ctx.event_source;
        request.user_roles = ctx.tx_class.user_roles.clone();

        if let DispatchOutcome::Failed(error) =
            self.dispatch_sequenced(txn_id, DispatchStep::StagePart, request)
        {
            self.fail_dispatch_step(txn_id, DispatchStep::StagePart, error);
        }
    }

    fn send_stage_finish(&mut self, txn_id: TxnId) {
        let Some((
            database_id,
            tenant_id,
            epoch_system_ms,
            versioned_reads,
            snapshot_ordinal,
            pins,
            event_source,
            user_roles,
        )) = self.pending.get(&txn_id).map(|pending| {
            (
                pending.txn.tx_class.database_id,
                pending.txn.tx_class.tenant_id,
                pending.txn.epoch_system_ms,
                pending.txn.tx_class.versioned_reads.as_slice().to_vec(),
                pending.txn.tx_class.snapshot_ordinal,
                pending.scope.request_pins(),
                super::super::request::slice_event_source(&pending.txn.tx_class, &pending.scope),
                pending.txn.tx_class.user_roles.clone(),
            )
        })
        else {
            return;
        };

        let request_id = self.next_request_id();
        let plan = PhysicalPlan::Meta(MetaOp::CalvinStageFinish {
            epoch: txn_id.epoch,
            position: txn_id.position,
            tenant_id,
            epoch_system_ms,
            versioned_reads,
            snapshot_ordinal,
        });
        let mut request = self.build_exempt_request(request_id, tenant_id, database_id, plan, pins);
        request.event_source = event_source;
        request.user_roles = user_roles;

        if let DispatchOutcome::Failed(error) =
            self.dispatch_sequenced(txn_id, DispatchStep::StageFinish, request)
        {
            self.fail_dispatch_step(txn_id, DispatchStep::StageFinish, error);
        }
    }
}
