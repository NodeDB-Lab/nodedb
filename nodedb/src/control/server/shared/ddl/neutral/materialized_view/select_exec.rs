// SPDX-License-Identifier: BUSL-1.1

//! Transaction-pinned `SELECT` execution for materialized views and procedural
//! `SELECT ... INTO`.

use nodedb_types::error::sqlstate;
use nodedb_types::{DatabaseId, Value};

use crate::control::security::audit::ArcAuditEmitter;
use crate::control::security::identity::AuthenticatedIdentity;
use crate::control::security::request_scope::RequestAuthScope;
use crate::control::sequence::SessionSequenceAccess;
use crate::control::server::pgwire::types::error_to_sqlstate;
use crate::control::server::response_shape::compose::{ShapeOutcome, shape_response_materialized};
use crate::control::server::response_shape::project::push_row_bodies;
use crate::control::server::response_shape::redaction::QueryRedaction;
use crate::control::server::response_shape::request::MaterializedShapeRequest;
use crate::control::server::response_shape::types::{ShapedRow, ShapedRows, describe_plan};
use crate::control::server::shared::ddl::sqlstate::error_code_to_sqlstate;
use crate::control::state::SharedState;
use crate::data::executor::response_codec::decode_row_payload_value;
use crate::types::TraceId;

use super::super::super::result::DdlError;

fn err(sqlstate: &str, message: String) -> DdlError {
    DdlError::new(sqlstate, message)
}

/// Plan and execute a `SELECT` via the standard SQL pipeline, collect
/// the result rows as typed row maps. Each task's payload decodes under the
/// row shape its plan produces: wrapped scan rows (`{id, data: {...}}`)
/// unwrap to the logical row map, and flat aggregate/join rows stay as
/// they are. Plain and native rows decode alike.
pub(crate) async fn execute_select(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    database_id: DatabaseId,
    sql: &str,
) -> Result<Vec<ShapedRow>, DdlError> {
    execute_select_in_txn(state, identity, database_id, sql, None, None).await
}

/// Plan and execute a `SELECT` inside an optional transaction context,
/// pinning `txn_snapshot` at plan time and stamping `txn_id` on every task so
/// reads observe uncommitted staged writes (read-your-own-writes).
pub(crate) async fn execute_select_in_txn(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    database_id: DatabaseId,
    sql: &str,
    txn_id: Option<crate::types::TxnId>,
    txn_snapshot: Option<crate::control::server::shared::session::TxnSnapshotCut>,
) -> Result<Vec<ShapedRow>, DdlError> {
    let (tasks, _output_schema, _lease_scope) =
        crate::control::server::shared::ddl::neutral::planning::plan_authorized_sql_with_snapshot(
            state,
            identity,
            sql,
            database_id,
            txn_snapshot,
        )
        .await
        .map_err(|error| {
            DdlError::new(error.sqlstate, format!("plan '{sql}': {}", error.message))
        })?;

    let mut rows: Vec<ShapedRow> = Vec::new();
    for mut task in tasks {
        task.txn_id = txn_id;
        let row_context = crate::bridge::envelope::describe_row_context(&task.plan);
        let emitter = ArcAuditEmitter(std::sync::Arc::clone(&state.audit));
        let response =
            crate::control::server::shared::clone_write::intercept_authorize_and_dispatch(
                crate::control::server::shared::clone_write::InterceptAndAuthorizeParams {
                    state,
                    task,
                    identity,
                    tenant_id: identity.tenant_id,
                    permissions: &state.permissions,
                    roles: &state.roles,
                    emitter: &emitter,
                },
                TraceId::ZERO,
            )
            .await
            .map_err(|e| {
                let (_, code, message) = error_to_sqlstate(&e);
                err(code, format!("dispatch: {message}"))
            })?;
        require_ok_response(&response)?;

        let payload = response.payload.as_ref();
        if payload.is_empty() {
            continue;
        }
        let decoded = decode_row_payload_value(payload, row_context).map_err(|e| {
            err(
                sqlstate::INTERNAL_ERROR,
                format!("decode scan payload: {e}"),
            )
        })?;

        push_row_bodies(decoded, row_context, &mut rows);
    }
    Ok(rows)
}

/// Plan and execute a `SELECT` inside an optional transaction context and
/// return `(columns, rows)` in the query's actual output projection order.
pub(crate) async fn execute_select_in_txn_ordered(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    database_id: DatabaseId,
    sql: &str,
    txn_id: Option<crate::types::TxnId>,
    txn_snapshot: Option<crate::control::server::shared::session::TxnSnapshotCut>,
) -> Result<(Vec<String>, Vec<Vec<Value>>), DdlError> {
    let (tasks, output_schema, lease_scope) =
        crate::control::server::shared::ddl::neutral::planning::plan_authorized_sql_with_snapshot(
            state,
            identity,
            sql,
            database_id,
            txn_snapshot,
        )
        .await
        .map_err(|error| {
            DdlError::new(error.sqlstate, format!("plan '{sql}': {}", error.message))
        })?;
    lease_scope
        .check_not_revoked()
        .map_err(|error| DdlError::from_error(&error))?;

    let scope = RequestAuthScope::for_database(identity, state.auth_stores(), database_id)?;
    let sequences =
        SessionSequenceAccess::for_session(state, None, database_id, identity.tenant_id);

    let combined = lease_scope
        .guard(async {
            let mut combined: Option<ShapedRows> = None;
            for mut task in tasks {
                task.txn_id = txn_id;
                let plan_for_shape = task.plan.clone();
                let plan_kind = describe_plan(&plan_for_shape);
                let redaction = QueryRedaction::for_plan(
                    identity.tenant_id,
                    task.database_id,
                    scope.auth(),
                    &plan_for_shape,
                );
                let emitter = ArcAuditEmitter(std::sync::Arc::clone(&state.audit));
                let response =
                    crate::control::server::shared::clone_write::intercept_authorize_and_dispatch(
                        crate::control::server::shared::clone_write::InterceptAndAuthorizeParams {
                            state,
                            task,
                            identity,
                            tenant_id: identity.tenant_id,
                            permissions: &state.permissions,
                            roles: &state.roles,
                            emitter: &emitter,
                        },
                        TraceId::ZERO,
                    )
                    .await
                    .map_err(|e| {
                        let (_, code, message) = error_to_sqlstate(&e);
                        err(code, format!("dispatch: {message}"))
                    })?;
                require_ok_response(&response)?;

                let payload = response.payload.as_ref();
                let is_kv_get = matches!(
                    &plan_for_shape,
                    crate::bridge::envelope::PhysicalPlan::Kv(
                        nodedb_physical::physical_plan::KvOp::Get { .. }
                    )
                );
                if payload.is_empty()
                    && !(is_kv_get && response.status == crate::bridge::envelope::Status::Ok)
                {
                    continue;
                }
                let outcome = shape_response_materialized(MaterializedShapeRequest {
                    payload,
                    found: response.status != crate::bridge::envelope::Status::NotFound,
                    plan: &plan_for_shape,
                    plan_kind,
                    projection: Some(&output_schema),
                    state,
                    database_id,
                    tenant_id: identity.tenant_id,
                    redaction: Some(redaction.ctx(&state.redaction)),
                    sequences: Some(&sequences),
                })
                .await
                .map_err(|e| DdlError::from_error(&crate::Error::from(e)))?;

                if let ShapeOutcome::Rows(shaped) = outcome {
                    match &mut combined {
                        Some(acc) => acc.append(shaped),
                        None => combined = Some(shaped),
                    }
                }
            }
            Ok::<_, DdlError>(combined)
        })
        .await
        .map_err(|error| DdlError::from_error(&error))??;

    let Some(shaped) = combined else {
        let columns = output_schema
            .columns
            .iter()
            .map(|c| c.display_name.clone())
            .collect();
        return Ok((columns, Vec::new()));
    };
    let columns = if shaped.columns.is_empty() {
        output_schema
            .columns
            .iter()
            .map(|c| c.display_name.clone())
            .collect()
    } else {
        shaped.columns.clone()
    };
    let keys = shaped.cell_keys();
    let rows = shaped
        .rows
        .iter()
        .map(|row| {
            keys.iter()
                .map(|key| row.get(key).cloned().unwrap_or(Value::Null))
                .collect()
        })
        .collect();
    Ok((columns, rows))
}

pub(super) fn require_ok_response(
    response: &crate::bridge::envelope::Response,
) -> Result<(), DdlError> {
    if matches!(
        response.status,
        crate::bridge::envelope::Status::Ok | crate::bridge::envelope::Status::NotFound
    ) {
        return Ok(());
    }

    match response.error_code.as_deref() {
        Some(code) => {
            let (_, sqlstate_code, message) = error_code_to_sqlstate(code);
            Err(err(
                sqlstate_code,
                format!("data-plane refresh task failed: {message}"),
            ))
        }
        None => {
            let detail = String::from_utf8_lossy(response.payload.as_ref()).into_owned();
            Err(err(
                sqlstate::INTERNAL_ERROR,
                format!("data-plane refresh task failed: {detail}"),
            ))
        }
    }
}
