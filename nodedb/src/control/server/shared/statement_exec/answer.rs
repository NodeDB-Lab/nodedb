// SPDX-License-Identifier: BUSL-1.1

//! One statement's answer, folded across its tasks: its row sets, its
//! warnings and its one command tag.
//!
//! The fold is protocol-neutral. pgwire renders the same tag fold, native
//! renders a [`StatementAnswer`] as one response frame, and HTTP renders it as
//! JSON rows.

use crate::bridge::envelope::PhysicalPlan;
use crate::control::server::response_shape::compose::{ShapeOutcome, StatementShaper};
use crate::control::server::response_shape::types::{
    DmlOutcome, FoldedTag, PlanKind, ShapedRows, StatementTag, TaskTagRole, describe_plan,
    payload_to_dml_outcome, staged_dml_outcome,
};
use crate::control::server::shared::returning::StagedReturningBudget;
use crate::control::server::shared::session::staging_gate::{StagedTagKind, StagedWriteOutcome};
use nodedb_physical::physical_task::PhysicalTask;

use super::error::StatementError;
use super::task_loop::StatementExec;

/// A statement's finished answer.
pub(crate) struct StatementAnswer {
    /// Each task's shaped rows, in dispatch order. A row set's notice is
    /// already in `warnings`.
    pub(crate) rows: Vec<ShapedRows>,
    pub(crate) warnings: Vec<String>,
    /// The statement's one tag. `None` when no task folded into it.
    pub(crate) tag: Option<FoldedTag>,
    /// The watermark of the last task the statement dispatched.
    pub(crate) last_lsn: u64,
}

impl StatementAnswer {
    /// An empty answer for a planned statement that emitted no tasks.
    pub(crate) fn empty() -> Self {
        Self {
            rows: Vec::new(),
            warnings: Vec::new(),
            tag: None,
            last_lsn: 0,
        }
    }
}

/// One statement's answer, accumulated across its tasks.
pub(crate) struct StatementFold {
    rows: Vec<ShapedRows>,
    warnings: Vec<String>,
    /// What the statement's staged `RETURNING` replies spent of the response
    /// limits. `None` until the first one.
    staged_budget: Option<StagedReturningBudget>,
    pub(crate) tag: StatementTag,
    pub(crate) last_lsn: u64,
}

impl StatementFold {
    /// An empty fold for the statement that planned `tasks`. The tag is built
    /// over every task, so a derived write beside the user's own adds no
    /// verb and no count.
    pub(crate) fn for_tasks(tasks: &[PhysicalTask]) -> Self {
        Self {
            rows: Vec::new(),
            warnings: Vec::new(),
            staged_budget: None,
            tag: StatementTag::for_request(tasks.iter().map(|t| &t.plan)),
            last_lsn: 0,
        }
    }

    /// Fold the count-bearing outcome of the task that ran `plan` into the
    /// statement's tag.
    pub(crate) fn fold_dml(
        &mut self,
        plan: &PhysicalPlan,
        outcome: DmlOutcome,
    ) -> Result<(), StatementError> {
        self.tag
            .fold(self.tag.role_of(plan), outcome)
            .map_err(StatementError::DmlFold)
    }

    /// Fold one shaped row set. Returns its row count.
    pub(crate) fn fold_shaped(&mut self, mut shaped: ShapedRows) -> u64 {
        if let Some(notice) = shaped.notice.take() {
            self.warnings.push(notice);
        }
        let count = shaped.rows.len() as u64;
        self.rows.push(shaped);
        count
    }

    /// Shape `payload` as `plan_kind` and fold its rows when it answered with a
    /// row set. Returns the row count, `None` when the payload answered none.
    pub(crate) async fn fold_rows(
        &mut self,
        exec: &StatementExec<'_>,
        plan: &PhysicalPlan,
        plan_kind: PlanKind,
        payload: &[u8],
    ) -> Result<Option<u64>, StatementError> {
        match shape_task_rows(exec, plan, plan_kind, payload, !payload.is_empty()).await? {
            Some(shaped) => Ok(Some(self.fold_shaped(shaped))),
            None => Ok(None),
        }
    }

    /// Fold a write its transaction staged. A write that answers `RETURNING`
    /// folds its rows in place of a count, as an autocommit one does. A
    /// computed-value payload (`RawPayload`) is shaped instead of counted.
    ///
    /// When `shared_budget` is `Some`, staged `RETURNING` rows spend from the
    /// caller's cumulative request budget instead of a per-statement budget.
    pub(crate) async fn fold_staged(
        &mut self,
        exec: &StatementExec<'_>,
        plan: &PhysicalPlan,
        outcome: StagedWriteOutcome,
        shared_budget: Option<&mut StagedReturningBudget>,
    ) -> Result<(), StatementError> {
        if !outcome.returning_rows.is_empty() {
            // The statement's staged replies are held to the response
            // limits. Past one, it fails and its transaction rolls back.
            let budget = match shared_budget {
                Some(budget) => budget,
                None => self
                    .staged_budget
                    .get_or_insert_with(|| StagedReturningBudget::new(&exec.state.tuning.network)),
            };
            for rows in &outcome.returning_rows {
                budget.admit(rows).map_err(StatementError::Error)?;
            }
            let shaper = StatementShaper {
                state: exec.state,
                auth: exec.scope.auth(),
                tenant_id: exec.tenant_id(),
                projection: exec.output_schema,
                sequences: exec.sequences,
            };
            let mut combined: Option<ShapedRows> = None;
            for rows in &outcome.returning_rows {
                match shaper
                    .shape(plan, PlanKind::ReturningRows, exec.database_id, rows, true)
                    .await
                {
                    Ok(ShapeOutcome::Rows(mut shaped)) => {
                        if let Some(notice) = shaped.notice.take() {
                            self.warnings.push(notice);
                        }
                        match &mut combined {
                            Some(accumulated) => accumulated.append(shaped),
                            None => combined = Some(shaped),
                        }
                    }
                    Ok(ShapeOutcome::Passthrough) => {}
                    Err(error) => return Err(StatementError::Shape(error)),
                }
            }
            if let Some(shaped) = combined {
                self.fold_shaped(shaped);
            }
            return Ok(());
        }
        if !matches!(outcome.kind, StagedTagKind::RawPayload) {
            return self.fold_dml(plan, staged_dml_outcome(outcome.kind, outcome.affected));
        }
        if outcome.payload.is_empty() {
            self.tag.fold_opaque();
            return Ok(());
        }
        // The value rides in the payload, never as a count.
        if self
            .fold_rows(exec, plan, describe_plan(plan), &outcome.payload)
            .await?
            .is_none()
        {
            self.tag.fold_opaque();
        }
        Ok(())
    }

    /// Fold a dispatched task's answer `payload`: its rows, or its count.
    /// Returns the task's own row count for metering, `None` when it carries
    /// none.
    pub(crate) async fn fold_answer(
        &mut self,
        exec: &StatementExec<'_>,
        plan: &PhysicalPlan,
        payload: &[u8],
        found: bool,
    ) -> Result<Option<u64>, StatementError> {
        let plan_kind = describe_plan(plan);
        let count_bearing = matches!(plan_kind, PlanKind::DmlResult(_) | PlanKind::DmlResultByOp);
        // Every row-producing plan kind shapes empty payloads so zero-row
        // SELECTs and RETURNING writes preserve their announced columns, as
        // PostgreSQL does.
        let answers_rows = matches!(
            plan_kind,
            PlanKind::ReturningRows
                | PlanKind::SingleDocument
                | PlanKind::MultiRow
                | PlanKind::ArraySlice
                | PlanKind::GraphRag
        );
        if payload.is_empty() && !count_bearing && !answers_rows {
            // Not a count-bearing plan (graph / vector / index write): no
            // count and no verb to report. A count-bearing plan with no
            // payload falls through so the count reader refuses it.
            self.tag.fold_opaque();
            return Ok(None);
        }
        if let Some(shaped) = shape_task_rows(exec, plan, plan_kind, payload, found).await? {
            // An empty payload without announced columns (e.g. an unprojected
            // internal PointGet or maintenance op) carries no headers to keep.
            if payload.is_empty() && shaped.columns.is_empty() && shaped.rows.is_empty() {
                self.tag.fold_opaque();
                return Ok(None);
            }
            return Ok(Some(self.fold_shaped(shaped)));
        }
        // A count-bearing write reports the rows it touched and its verb; an
        // opaque execution reports neither. A count of one per dispatched
        // task reports a row for a delete that removed nothing and for an
        // `ON CONFLICT DO NOTHING` insert that skipped.
        if self.tag.role_of(plan) == TaskTagRole::Opaque {
            self.tag.fold_opaque();
            return Ok(None);
        }
        match payload_to_dml_outcome(payload, plan_kind) {
            Ok(Some(outcome)) => {
                let affected = outcome.affected;
                self.fold_dml(plan, outcome)?;
                Ok(Some(affected))
            }
            Ok(None) => {
                self.tag.fold_opaque();
                Ok(None)
            }
            Err(error) => Err(StatementError::Error(error)),
        }
    }

    /// The statement's answer.
    pub(crate) fn finish(self) -> StatementAnswer {
        StatementAnswer {
            rows: self.rows,
            warnings: self.warnings,
            tag: self.tag.finish(),
            last_lsn: self.last_lsn,
        }
    }
}

async fn shape_task_rows(
    exec: &StatementExec<'_>,
    plan: &PhysicalPlan,
    plan_kind: PlanKind,
    payload: &[u8],
    found: bool,
) -> Result<Option<ShapedRows>, StatementError> {
    let shaper = StatementShaper {
        state: exec.state,
        auth: exec.scope.auth(),
        tenant_id: exec.tenant_id(),
        projection: exec.output_schema,
        sequences: exec.sequences,
    };
    match shaper
        .shape(plan, plan_kind, exec.database_id, payload, found)
        .await
    {
        Ok(ShapeOutcome::Rows(shaped)) => Ok(Some(shaped)),
        Ok(ShapeOutcome::Passthrough) => Ok(None),
        Err(error) => Err(StatementError::Shape(error)),
    }
}

#[cfg(test)]
#[path = "answer_tests.rs"]
mod tests;
