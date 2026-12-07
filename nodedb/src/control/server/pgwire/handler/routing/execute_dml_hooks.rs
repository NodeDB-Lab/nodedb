// SPDX-License-Identifier: BUSL-1.1

//! Pre-dispatch hooks for the `dispatch_task_loop` autocommit write path:
//! DML classification for auto-analyze and truncate `restart_identity`
//! extraction, plus shaping answers produced by in-transaction clone writes.
//! Clone CoW write interception runs once at `routing::intercept_and_authorize_for_dispatch`.

use pgwire::api::portal::Format;
use pgwire::api::results::Response;
use pgwire::error::PgWireResult;

use crate::control::security::auth_context::AuthContext;
use crate::control::server::response_shape::schema::OutputSchema;
use crate::control::server::response_shape::types::{
    DmlOutcome, StatementTag, TaskTagRole, payload_to_dml_outcome,
};
use crate::control::server::shared::session::SessionId;
use crate::control::trigger::dml_hook::DmlWriteInfo;
use crate::types::TenantId;
use nodedb_physical::physical_task::PhysicalTask;

use super::super::super::types::{dml_fold_error_to_pg, error_to_pg, shape_error_to_pg};
use super::super::core::NodeDbPgHandler;
use super::super::plan::PlanKind;

/// What a write task handled short of normal dispatch contributes to the
/// statement's one command tag.
pub(super) enum HandledWrite {
    /// A count-bearing outcome: folds into the statement tag.
    Dml(DmlOutcome),
    /// No count and no verb (a buffered write, an INSTEAD OF body that
    /// replaced an opaque plan): the statement renders `OK` unless a DML
    /// outcome is folded too.
    Opaque,
}

impl HandledWrite {
    /// Fold this contribution, made by a task whose role is `role`, into the
    /// statement's tag.
    pub(super) fn fold_into(
        self,
        statement_tag: &mut StatementTag,
        role: TaskTagRole,
    ) -> PgWireResult<()> {
        match self {
            HandledWrite::Dml(outcome) => statement_tag
                .fold(role, outcome)
                .map_err(|e| dml_fold_error_to_pg(&e)),
            HandledWrite::Opaque => {
                statement_tag.fold_opaque();
                Ok(())
            }
        }
    }
}

/// What a clone write in a transaction answered the task with.
pub(super) enum PreDispatchHandled {
    /// A clone write's `RETURNING` rows, encoded. Caller pushes the response.
    Rows(Response),
    /// A write's contribution to the statement tag. Caller folds it.
    Write(HandledWrite),
}

/// Per-statement inputs `clone_write_answer` needs alongside the task.
///
/// Grouped rather than passed positionally: shaping needs the requester, the
/// session, the plan's response classification and the statement's announced
/// output columns.
#[derive(Clone, Copy)]
pub(super) struct PreDispatchContext<'a> {
    pub(super) auth: &'a AuthContext,
    pub(super) tenant_id: TenantId,
    /// The database the task runs in, which qualifies the provider
    /// relations a RETURNING redaction keys rules on.
    pub(super) database_id: crate::types::DatabaseId,
    pub(super) session_id: SessionId,
    pub(super) plan_kind: PlanKind,
    /// The statement's resolved output columns, when any were announced to the
    /// client. A hook that answers the statement itself (clone write-path
    /// interception) shapes its rows against these, exactly as the normal
    /// dispatch path does — the client holds one RowDescription either way.
    pub(super) projection: Option<&'a OutputSchema>,
    /// The client's result-format request, which a hook that answers the
    /// statement itself honours as the normal dispatch path does.
    pub(super) result_formats: &'a Format,
}

impl NodeDbPgHandler {
    /// Classify a write task for post-dispatch auto-analyze and extract any
    /// `TRUNCATE ... RESTART IDENTITY` target collection before dispatch moves `task`.
    pub(super) fn run_pre_dispatch_hooks(
        &self,
        task: &PhysicalTask,
    ) -> (Option<DmlWriteInfo>, Option<String>) {
        let dml_info = crate::control::trigger::dml_hook::classify_dml_write(&task.plan);
        let truncate_restart_collection = match task.plan.truncate_target() {
            Some((collection, true)) => Some(collection.to_string()),
            Some((_, false)) | None => None,
        };
        (dml_info, truncate_restart_collection)
    }
}

impl NodeDbPgHandler {
    /// The answer a clone copy-on-write that handled a write gives the
    /// statement: its `RETURNING` rows, or its count.
    pub(super) fn clone_write_answer(
        &self,
        context: PreDispatchContext<'_>,
        plan: &nodedb_physical::physical_plan::PhysicalPlan,
        resp: &crate::bridge::envelope::Response,
    ) -> PgWireResult<PreDispatchHandled> {
        use crate::control::server::response_shape::compose::{
            ShapeOutcome, shape_payload_no_plan,
        };
        use crate::control::server::response_shape::redaction::QueryRedaction;
        let PreDispatchContext {
            auth,
            tenant_id,
            database_id,
            session_id,
            plan_kind,
            projection,
            result_formats,
        } = context;
        // A clone write can carry RETURNING rows, which deliver stored column
        // values as a SELECT does.
        let redaction = QueryRedaction::for_plan(tenant_id, database_id, auth, plan);
        // A clone write's RETURNING list names stored columns only, never a
        // Control-Plane computed column.
        match shape_payload_no_plan(
            resp.payload.as_ref(),
            plan_kind,
            crate::bridge::envelope::describe_row_context(plan),
            projection,
            Some(redaction.ctx(&self.state.redaction)),
            None,
            &crate::control::crs_context::crs_set_for(&self.state),
        )
        .map_err(|e| shape_error_to_pg(&e))?
        {
            ShapeOutcome::Rows(shaped) => {
                // Clone write-path RETURNING rows (PointUpdate/PointDelete),
                // in the client's requested result formats and DML tag.
                let verb =
                    crate::control::server::response_shape::types::returning_command_verb(plan);
                let (response, notice) =
                    crate::control::server::pgwire::handler::shape_encode::shaped_returning_query_response(
                        shaped,
                        result_formats,
                        verb,
                    );
                if let Some(n) = notice {
                    self.sessions.push_notice(session_id, n);
                }
                Ok(PreDispatchHandled::Rows(response))
            }
            ShapeOutcome::Passthrough => {
                let handled = match payload_to_dml_outcome(resp.payload.as_ref(), plan_kind)
                    .map_err(|e| error_to_pg(&e))?
                {
                    Some(outcome) => HandledWrite::Dml(outcome),
                    None => HandledWrite::Opaque,
                };
                Ok(PreDispatchHandled::Write(handled))
            }
        }
    }
}
