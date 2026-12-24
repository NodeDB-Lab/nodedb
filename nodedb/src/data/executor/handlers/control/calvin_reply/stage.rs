// SPDX-License-Identifier: BUSL-1.1

//! Stage one Calvin plan and fold its reply into the transaction's reply.
//!
//! A Calvin slice installs from its redo record, and a redo record carries no
//! reply. Each plan therefore decides its reply when it stages.
//!
//! - A plan without `RETURNING` answers its staging handler's reply: the
//!   affected count against BASE ∪ OVERLAY.
//! - A `RETURNING` plan answers the rows it touched. The overlay journal
//!   names them: every slot the plan's staging mutated. Each row's image is
//!   taken from BASE ∪ OVERLAY, so a row an earlier plan of the same
//!   transaction wrote is reported as that plan left it.
//! - A delete reports each removed row's image from before the plan.
//! - A document or CRDT write reports each row as the install stores it,
//!   derived by the install's own steps (`install_image`, `crdt_writes`).
//!   A hash-chained document write reports its rows once the whole slice
//!   staged, with the links the install writes (`chained`).
//! - A KV, vector-primary or columnar write reports the rows it staged,
//!   which are the exact bytes the install stores.
//! - A timeseries ingest reports its stamped rows rendered through the
//!   raw-scan row emitter, as the live ingest does. A resolved ingest
//!   reports the rows its install lands and the lines it rejects
//!   (`ingest_images`).
//!
//! A `RETURNING` plan also stages its images: the full source rows its reply
//! projects. They ride the stage response, keyed by the plan's slice index.
//! The reply and the images project the same rows, so the two never
//! disagree. Nothing reads base after the install to answer.

use nodedb_physical::physical_plan::{PhysicalPlan, TimeseriesOp};

use super::crdt_writes::StagedCrdtWrite;
use super::edge_count::owned_edge_count;
use super::reply::{CalvinReply, CalvinStaging};
use super::returning::ReturningPlan;
use super::target::returning_target;
use crate::bridge::envelope::ErrorCode;
use crate::control::server::response_shape::types::plan_count_reads_reply;
use crate::control::server::shared::sql::affected_payload::read_affected_fields;
use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::task::ExecutionTask;
use crate::engine::timeseries::resolved_ingest::RESOLVED_INGEST_FORMAT;
use crate::types::{TenantId, TxnId};

impl CoreLoop {
    /// Stage one Calvin plan under `txn_id` and fold its reply into `staging`.
    ///
    /// A `RETURNING` plan's rows replace the reply. A later plan without
    /// `RETURNING` keeps them. A counted plan adds to `staging.total`.
    pub(in crate::data::executor) fn stage_calvin_plan(
        &mut self,
        task: &ExecutionTask,
        txn_id: TxnId,
        tenant_id: TenantId,
        plan: &PhysicalPlan,
        staging: &mut CalvinStaging,
    ) -> Result<(), ErrorCode> {
        let tid = tenant_id.as_u64();
        let plan_index = staging.plans_staged;
        staging.plans_staged = plan_index
            .checked_add(1)
            .ok_or_else(|| ErrorCode::Internal {
                detail: "calvin stage: the plan slice exceeds u32 plans".into(),
            })?;
        // Every core that stages a plan holds the overlay, even when the plan
        // stages no row. `CalvinResolve` refuses a missing one.
        let marker = self.txn_overlay_mut(txn_id).journal_len();
        let staged = self.stage_calvin_overlay(task, txn_id, tenant_id, plan)?;
        // The refusal a session statement gets for a geometry or a vector its
        // index does not take is an abort vote here.
        let scope = (task.request.database_id, tenant_id);
        self.check_staged_index_cells(txn_id, scope, plan, marker)
            .map_err(ErrorCode::from)?;
        let staged = owned_edge_count(task.request.vshard_id, plan, staged, staging)?;
        // A derived plan, such as a graph edge or a guard beside a document
        // delete, never replaces a count a plan of the statement decided.
        let derived = crate::control::planner::calvin::write_class::is_derived_side_effect(plan);
        let count_is_the_statements = staging.user_count;
        let reply = &mut staging.reply;
        match returning_target(plan) {
            Some(target) if is_resolved_ingest(plan) => {
                let ingest =
                    self.calvin_resolved_ingest_returning(task, tid, plan, &target, plan_index)?;
                *reply = CalvinReply::Rows(ingest.reply);
                staging.images.push(ingest.images);
                staging.chained_reply = None;
            }
            Some(target) => {
                let staged = self.calvin_returning_reply(
                    task,
                    txn_id,
                    tid,
                    ReturningPlan {
                        plan,
                        target: &target,
                        marker,
                        index: plan_index,
                        earlier_crdt: &staging.crdt_writes,
                    },
                )?;
                *reply = staged.reply;
                staging.images.extend(staged.images);
                // A chained plan's rows settle once the slice staged. It
                // answers the slice unless a later `RETURNING` plan does.
                staging.chained_reply = staged.chained.as_ref().map(|chained| chained.index);
                staging.chained.extend(staged.chained);
            }
            None => {
                // A plan that staged no reply here, such as a TRUNCATE's
                // edge share, keeps the reply an earlier plan of the slice
                // decided.
                if is_resolved_ingest(plan) {
                    // The install answers this plan's count, and a derived
                    // plan's count never answers beside it.
                    staging.resolved_ingest = true;
                    staging.user_count = true;
                } else if !reply.has_rows()
                    && !staged.is_empty()
                    && !(derived && count_is_the_statements)
                {
                    // A count the statement's plans decided adds up: one plan
                    // that matched no row never hides another's count, and no
                    // plan without a count replaces their total.
                    let counted = (!derived && plan_count_reads_reply(plan))
                        .then(|| read_affected_fields(&staged))
                        .flatten();
                    match counted {
                        Some(fields) => staging.total.get_or_insert_default().add(&fields),
                        None if staging.total.is_none() => *reply = CalvinReply::Count(staged),
                        None => {}
                    }
                    staging.user_count |= !derived;
                }
            }
        }
        // A later plan's CRDT image folds this plan's write to the row.
        staging.crdt_writes.extend(StagedCrdtWrite::of_plan(plan));
        Ok(())
    }
}

/// Whether `plan` is a timeseries ingest resolved to its rows.
fn is_resolved_ingest(plan: &PhysicalPlan) -> bool {
    matches!(
        plan,
        PhysicalPlan::Timeseries(TimeseriesOp::Ingest { format, .. })
            if format == RESOLVED_INGEST_FORMAT
    )
}

#[cfg(test)]
#[path = "stage_tests.rs"]
mod tests;
