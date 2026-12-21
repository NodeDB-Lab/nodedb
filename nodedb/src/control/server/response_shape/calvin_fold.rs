// SPDX-License-Identifier: BUSL-1.1

//! Fold a completed Calvin batch into the statement's ONE result set and ONE
//! command tag. Protocol-neutral: pgwire and native both render this fold.
//!
//! Every task reads the one applied answer the coordinator assembled for the
//! whole transaction. Every `RETURNING` plan carries a contract, so that
//! answer holds the rows each participant froze before it voted, the union
//! of every plan's rows in statement order. The first `RETURNING` task
//! answers them as they are, one result set per plan, with no sequence call.
//! Later `RETURNING` tasks answer nothing more. Every other task folds its
//! count into the tag.

use nodedb_physical::physical_plan::PhysicalPlan;

use super::calvin_contract::{contract_rows, no_rows};
pub use super::calvin_tag::calvin_tag_for_plan;
use super::types::{
    DmlFoldError, DmlOutcome, FoldedTag, PlanKind, ShapedRows, StatementTag, TaskTagRole,
    describe_plan, dml_outcome_by_op, dml_outcome_from_payload, plan_count_reads_reply,
};
use crate::bridge::envelope::Response;
use crate::control::sequence::SequenceRecorder;
use crate::control::server::shared::returning::plan_carries_returning_contract;

/// Shared inputs for shaping one completed Calvin batch.
pub struct CalvinFoldCtx<'a> {
    /// The writer's session. It takes the `nextval` and `setval` results the
    /// frozen answer carries, so its `currval` matches the direct path. The
    /// fold draws no sequence value.
    pub session: &'a (dyn SequenceRecorder + Sync),
    /// True when dependent recon short-circuited with `DependentOutcome::NoOp`.
    pub no_op: bool,
}

/// One Calvin task's contribution to the statement's response.
pub enum CalvinTaskOutcome {
    /// The RETURNING rows of every plan of the batch, one result set per
    /// plan, in plan order.
    Rows(Vec<ShapedRows>),
    /// A count-bearing outcome, folded into the statement's one tag.
    Dml(DmlOutcome),
    /// No count and no verb: the statement renders `OK` unless a
    /// count-bearing task folds too.
    Opaque,
}

/// Why a batch did not fold.
#[derive(Debug)]
pub enum CalvinFoldError {
    /// Two tasks reported verbs that cannot share one tag.
    Verb(DmlFoldError),
    /// A task's payload cannot be read as its plan kind requires.
    Shape(crate::Error),
}

/// The statement's answer: its rows, when a task carried RETURNING, and its tag.
pub struct CalvinBatchFold {
    /// One result set per RETURNING plan, in plan order, as the per-task
    /// path answers one per task. Empty when no task carried RETURNING.
    pub rows: Vec<ShapedRows>,
    pub tag: Option<FoldedTag>,
}

impl CalvinBatchFold {
    /// Every result set folded into one, as a protocol that answers one
    /// result set per statement folds its tasks' rows. `None` with no rows.
    pub fn one_result_set(rows: Vec<ShapedRows>) -> Option<ShapedRows> {
        let mut sets = rows.into_iter();
        let mut first = sets.next()?;
        for set in sets {
            first.append(set);
        }
        Some(first)
    }
}

/// Fold every task of a completed batch, in dispatch order.
///
/// A derived implicit-edge write beside the user's own never answers the
/// statement: it folds as opaque, as it never deposits. Every RETURNING task
/// reads the one answer, which holds the rows of every RETURNING plan, so
/// the first one answers them all. A RETURNING task folds nothing into the
/// tag.
///
/// Every count-bearing task reads the one deposited answer, which holds the
/// total of the whole batch: each slice adds its plans' counts, and the
/// coordinator adds its slices'. So the first such task folds the total, and
/// each later one folds its verb alone. Rows answer in place of a count, so a
/// plain task beside a RETURNING one folds as opaque.
pub fn fold_calvin_batch(
    plans: &[&PhysicalPlan],
    apply_resp: Option<&Response>,
    ctx: &CalvinFoldCtx<'_>,
) -> Result<CalvinBatchFold, CalvinFoldError> {
    let mut rows: Option<Vec<ShapedRows>> = None;
    let mut tag = StatementTag::for_request(plans.iter().copied());
    let rows_answer = plans
        .iter()
        .any(|plan| matches!(describe_plan(plan), PlanKind::ReturningRows));
    let mut total_read = false;
    for plan in plans {
        let role = tag.role_of(plan);
        if role == TaskTagRole::Opaque {
            tag.fold_opaque();
            continue;
        }
        let reads_total = plan_count_reads_reply(plan);
        if rows_answer && reads_total {
            tag.fold_opaque();
            continue;
        }
        // When an applied response exists, the first RETURNING task decodes
        // every plan's frozen rows from the single union payload. Without one
        // (an OLLP no-op before consensus), each RETURNING plan produces its
        // own empty contract set.
        let returns_rows = matches!(describe_plan(plan), PlanKind::ReturningRows);
        if returns_rows && rows.is_some() && apply_resp.is_some() {
            continue;
        }
        // A later task folds no count, so it raises no second notice for the
        // lines the answer rejected.
        if let (PlanKind::DmlResult(verb), true, true) =
            (describe_plan(plan), reads_total, total_read)
        {
            tag.fold(role, DmlOutcome { verb, affected: 0 })
                .map_err(CalvinFoldError::Verb)?;
            continue;
        }
        match calvin_task_outcome(plan, apply_resp, ctx).map_err(CalvinFoldError::Shape)? {
            CalvinTaskOutcome::Rows(mut shaped) => {
                rows.get_or_insert_with(Vec::new).append(&mut shaped);
            }
            CalvinTaskOutcome::Dml(outcome) => {
                let outcome = if reads_total && total_read {
                    DmlOutcome {
                        affected: 0,
                        ..outcome
                    }
                } else {
                    outcome
                };
                total_read |= reads_total;
                tag.fold(role, outcome).map_err(CalvinFoldError::Verb)?
            }
            CalvinTaskOutcome::Opaque => tag.fold_opaque(),
        }
    }
    let tag = match tag.finish() {
        Some(FoldedTag::Opaque) if rows_answer => None,
        other => other,
    };
    Ok(CalvinBatchFold {
        rows: rows.unwrap_or_default(),
        tag,
    })
}

/// Shape one task of a completed batch.
///
/// A plan carrying RETURNING yields the statement's rows as
/// protocol-neutral [`ShapedRows`]: the frozen rows of every RETURNING plan
/// of the batch, one result set per plan. A RETURNING payload that fails to
/// read fails the statement with its own error class. Every other task
/// contributes to the statement's one command tag.
pub fn calvin_task_outcome(
    plan: &PhysicalPlan,
    apply_resp: Option<&Response>,
    ctx: &CalvinFoldCtx<'_>,
) -> crate::Result<CalvinTaskOutcome> {
    let plan_kind = describe_plan(plan);
    match (plan_kind, apply_resp) {
        (PlanKind::ReturningRows, Some(resp)) => {
            // Every participant froze its rows under the contract (see
            // `super::calvin_contract`). A plan with no contract has no frozen
            // rows, and evaluating its list here draws its sequences again.
            if !plan_carries_returning_contract(plan) {
                return Err(crate::Error::Internal {
                    detail: "calvin RETURNING: a plan carries no RETURNING contract, so no \
                             participant froze its rows"
                        .into(),
                });
            }
            return contract_rows(Some(plan), resp.payload.as_bytes(), ctx)
                .map(CalvinTaskOutcome::Rows);
        }
        // A dependent predicate write that matched zero rows never entered
        // consensus and produced no applied payload; answer its RETURNING
        // contract with zero rows.
        (PlanKind::ReturningRows, None) => {
            return Ok(CalvinTaskOutcome::Rows(vec![no_rows(Some(plan))]));
        }
        _ => {}
    }

    // Plain write: surface its ACTUAL affected count from the payload. Every
    // primary-write participant deposits its applied `Response` before
    // proposing the completion ack, so a count-bearing plan ALWAYS has one
    // here. If it does not, the deposit path regressed: fail loudly rather
    // than synthesise a count, which is what made a delete of an absent row
    // report a removed row.
    let applied = |tag: &str| {
        apply_resp.ok_or_else(|| crate::Error::Internal {
            detail: format!(
                "Calvin {tag} completed with no applied response to read its affected-row \
                 count from"
            ),
        })
    };
    match plan_kind {
        PlanKind::DmlResult(verb) => {
            if apply_resp.is_none() && ctx.no_op {
                return Ok(CalvinTaskOutcome::Dml(DmlOutcome { verb, affected: 0 }));
            }
            let resp = applied(verb)?;
            Ok(CalvinTaskOutcome::Dml(dml_outcome_from_payload(
                resp.payload.as_bytes(),
                verb,
            )?))
        }
        // The verb is in the payload; the error text only names the kind.
        PlanKind::DmlResultByOp => {
            if apply_resp.is_none() && ctx.no_op {
                return Ok(CalvinTaskOutcome::Dml(DmlOutcome {
                    verb: "UPDATE",
                    affected: 0,
                }));
            }
            let resp = applied("insert-or-update")?;
            Ok(CalvinTaskOutcome::Dml(dml_outcome_by_op(
                resp.payload.as_bytes(),
            )?))
        }
        PlanKind::Execution
        | PlanKind::ArraySlice
        | PlanKind::GraphRag
        | PlanKind::ReturningRows
        | PlanKind::SingleDocument
        | PlanKind::MultiRow => match calvin_tag_for_plan(plan) {
            Some(outcome) => Ok(CalvinTaskOutcome::Dml(outcome)),
            None => Ok(CalvinTaskOutcome::Opaque),
        },
    }
}

#[cfg(test)]
#[path = "calvin_fold_tests.rs"]
mod tests;
