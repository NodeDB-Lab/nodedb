// SPDX-License-Identifier: BUSL-1.1

//! A planned read statement materialized whole: each task dispatched and
//! shaped as a plain SELECT shapes it.
//!
//! A cursor's `DECLARE` and a `COPY ... TO` export hold the whole result
//! before they answer. Both collect it here, so their rows carry the plain
//! SELECT's columns, column order, masks and Control-Plane values.

use std::sync::Arc;

use nodedb_physical::physical_task::PhysicalTask;

use crate::control::security::audit::ArcAuditEmitter;
use crate::control::security::auth_context::AuthContext;
use crate::control::security::identity::AuthenticatedIdentity;
use crate::control::sequence::SessionSequenceAccess;
use crate::control::server::response_shape::compose::{ShapeOutcome, StatementShaper};
use crate::control::server::response_shape::schema::OutputSchema;
use crate::control::server::response_shape::types::{ShapedRows, describe_plan};
use crate::control::server::shared::clone_write::{
    InterceptAndAuthorizeParams, intercept_authorize_and_dispatch,
};
use crate::control::state::SharedState;
use crate::types::TraceId;

use super::error::StatementError;

/// Who runs a read statement, and what its rows shape against.
pub(crate) struct ReadStatement<'a> {
    pub(crate) state: &'a SharedState,
    pub(crate) identity: &'a AuthenticatedIdentity,
    /// The auth context the statement planned under. Column redaction
    /// resolves from it.
    pub(crate) auth: &'a AuthContext,
    /// The statement's announced output columns, when it announced any.
    pub(crate) projection: Option<&'a OutputSchema>,
    /// The sequence access of the requesting session. Each task reads it in
    /// its own database.
    pub(crate) sequences: &'a SessionSequenceAccess<'a>,
}

/// A read statement's whole result set and the notices its shaping raised.
pub(crate) struct ReadRows {
    /// Every task's rows, folded into one result set in dispatch order.
    pub(crate) rows: ShapedRows,
    pub(crate) notices: Vec<String>,
}

/// Dispatch every task of a planned read statement and shape its answer.
///
/// Each task goes through the clone-check and authorization gate before it
/// runs. A task that answers no rows adds nothing to the result set.
pub(crate) async fn collect_read_rows(
    read: &ReadStatement<'_>,
    tasks: Vec<PhysicalTask>,
) -> Result<ReadRows, StatementError> {
    let state = read.state;
    let emitter = ArcAuditEmitter(Arc::clone(&state.audit));
    let mut rows: Option<ShapedRows> = None;
    let mut notices = Vec::new();
    for task in tasks {
        let plan = task.plan.clone();
        let tenant_id = task.tenant_id;
        let database_id = task.database_id;
        let response = intercept_authorize_and_dispatch(
            InterceptAndAuthorizeParams {
                state,
                task,
                identity: read.identity,
                tenant_id,
                permissions: &state.permissions,
                roles: &state.roles,
                emitter: &emitter,
            },
            TraceId::ZERO,
        )
        .await
        .map_err(StatementError::Error)?;
        if response.status == crate::bridge::envelope::Status::Error {
            return Err(StatementError::Response(Box::new(response)));
        }

        let sequences = read.sequences.in_database(database_id);
        let shaper = StatementShaper {
            state,
            auth: read.auth,
            tenant_id,
            projection: read.projection,
            sequences: &sequences,
        };
        let outcome = shaper
            .shape(
                &plan,
                describe_plan(&plan),
                database_id,
                &response.payload,
                response.status != crate::bridge::envelope::Status::NotFound,
            )
            .await
            .map_err(StatementError::Shape)?;
        let ShapeOutcome::Rows(mut shaped) = outcome else {
            continue;
        };
        if let Some(notice) = shaped.notice.take() {
            notices.push(notice);
        }
        match rows.as_mut() {
            Some(accumulated) => accumulated.append(shaped),
            None => rows = Some(shaped),
        }
    }
    Ok(ReadRows {
        rows: rows.unwrap_or_else(|| ShapedRows::from_rows(Vec::new(), Vec::new(), Vec::new())),
        notices,
    })
}
