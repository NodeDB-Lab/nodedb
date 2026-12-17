// SPDX-License-Identifier: BUSL-1.1

//! Response builders for the NDJSON query route.

use std::sync::Arc;

use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use nodedb_physical::physical_task::PhysicalTask;

use crate::bridge::envelope::PhysicalPlan;
use crate::control::gateway::core::QueryContext;
use crate::control::mirror::source::sync::await_mirror_sync;
use crate::control::security::audit::ArcAuditEmitter;
use crate::control::security::identity::AuthenticatedIdentity;
use crate::control::security::request_scope::RequestAuthScope;
use crate::control::server::exchange::resolve::materialize_task_providers;
use crate::control::server::http::routes::ndjson_error::{
    error_line, error_value, runner_error_line,
};
use crate::control::server::http::routes::result_shape::runner_error_to_api;
use crate::control::server::shared::clone_write::{
    CloneCheckedOutcome, InterceptAndAuthorizeParams, intercept_and_authorize,
};
use crate::control::server::shared::cluster_array_dispatch::{is_cluster_array, run_cluster_array};
use crate::control::server::shared::metering::{DetachedMeterGuard, PlanMeteringInfo};
use crate::control::server::shared::request_runner::{
    ErrorPhase, RunnerRequest, render_output_ndjson, run_stateless,
};
use crate::control::server::shared::session::commit::restart_identity::restart_plan_identity;
use crate::control::server::shared::session::read_scope;
use crate::control::server::shared::sql_split::Statement;
use crate::control::server::shared::statement_exec::authorize_one_task;
use crate::control::state::SharedState;
use crate::types::{DatabaseId, TenantId, TraceId};
use nodedb_physical::physical_plan::DocumentOp;

/// Execute a multi-statement NDJSON request sequentially via the unified runner.
pub(super) async fn run_ndjson_multi(
    state: &Arc<SharedState>,
    identity: &AuthenticatedIdentity,
    scope: &RequestAuthScope<'_>,
    database_id: DatabaseId,
    sql: &str,
    statements: &[Statement],
    rate_limit_headers: axum::http::HeaderMap,
) -> Response {
    let trace_id = crate::control::trace_context::generate_trace_id();
    match run_stateless(RunnerRequest {
        state,
        identity,
        scope,
        database_id,
        trace_id,
        sql,
        statements,
        allow_wrapper: state.sql_policy.txn_wrapper_stateless,
        session_overrides: None,
    })
    .await
    {
        Ok(output) => ndjson_response(render_output_ndjson(&output), rate_limit_headers),
        Err(err) => {
            state.database_metrics.record_error(database_id);
            if err.phase == ErrorPhase::Admission {
                runner_error_to_api(err, identity.tenant_id).into_response()
            } else {
                ndjson_response(
                    runner_error_line(&err, identity.tenant_id),
                    rate_limit_headers,
                )
            }
        }
    }
}

/// One line per row.
pub(super) fn rows_to_ndjson(rows: Vec<serde_json::Value>) -> String {
    let mut ndjson = String::new();
    for row in rows {
        ndjson.push_str(&row.to_string());
        ndjson.push('\n');
    }
    ndjson
}

/// The guard a streaming body owns, so only rows actually sent are billed. A
/// stream holds a single task.
pub(super) fn stream_meter_guard(
    state: &Arc<SharedState>,
    scope: &RequestAuthScope<'_>,
    tasks: &[PhysicalTask],
) -> Option<DetachedMeterGuard> {
    if !state.metering_config.enabled {
        return None;
    }
    let [task] = tasks else {
        return None;
    };
    DetachedMeterGuard::new(state, scope, &PlanMeteringInfo::extract(&task.plan))
}

/// The error line of a statement whose sync mirror did not confirm it.
pub(super) async fn sync_timeout_line(
    state: &SharedState,
    database: Option<DatabaseId>,
) -> Option<String> {
    await_mirror_sync(state, database?)
        .await
        .err()
        .map(|error| error_line(&error))
}

/// A materialized NDJSON body with the request's rate-limit headers.
pub(super) fn ndjson_response(
    ndjson: String,
    rate_limit_headers: axum::http::HeaderMap,
) -> Response {
    let mut response = Response::builder()
        .header("Content-Type", "application/x-ndjson")
        .body(axum::body::Body::from(ndjson))
        .unwrap_or_else(|_| (StatusCode::INTERNAL_SERVER_ERROR, "encoding error").into_response());
    response.headers_mut().extend(rate_limit_headers);
    response
}

/// The `429` JSON body for a tenant quota refusal.
pub(super) fn quota_rejection(error: &crate::Error) -> Response {
    Response::builder()
        .status(StatusCode::TOO_MANY_REQUESTS)
        .header("Retry-After", "1")
        .header("Content-Type", "application/json")
        .body(axum::body::Body::from(error_value(error).to_string()))
        .unwrap_or_else(|_| (StatusCode::INTERNAL_SERVER_ERROR, "encoding error").into_response())
}

/// Dispatch one fallback NDJSON task with clone-write interception before write resolution.
#[allow(clippy::too_many_arguments)]
pub(super) async fn dispatch_ndjson_task(
    shared: &Arc<SharedState>,
    identity: &AuthenticatedIdentity,
    tenant_id: TenantId,
    database_id: DatabaseId,
    task_database_id: DatabaseId,
    trace_id: TraceId,
    plan_for_shape: &PhysicalPlan,
    task: PhysicalTask,
) -> crate::Result<(Vec<Vec<u8>>, bool)> {
    let task = materialize_task_providers(shared, identity, task).await?;
    if crate::control::array_catalog::ddl::is_array_ddl(&task.plan) {
        let authorized_task = authorize_one_task(shared, identity, &task)?;
        return crate::control::array_catalog::ddl::run_authorized_array_ddl(
            shared,
            authorized_task,
        )
        .await
        .map(|response| (vec![response.payload.to_vec()], true));
    }
    if is_cluster_array(&task.plan) {
        let authorized_task = authorize_one_task(shared, identity, &task)?;
        return run_cluster_array(shared, authorized_task)
            .await
            .map(|payload| (vec![payload], true));
    }
    if matches!(
        &task.plan,
        PhysicalPlan::Document(
            DocumentOp::InsertSelect { .. }
                | DocumentOp::Merge {
                    resolved_inserts: None,
                    ..
                }
                | DocumentOp::UpdateFromJoin {
                    source_rows: None,
                    ..
                }
        )
    ) {
        return Err(crate::Error::Internal {
            detail: "autocommit INSERT ... SELECT / MERGE / UPDATE ... FROM must execute inside \
                     an implicit transaction"
                .into(),
        });
    }

    let emitter = ArcAuditEmitter(Arc::clone(&shared.audit));
    let checked = match intercept_and_authorize(InterceptAndAuthorizeParams {
        state: shared,
        task,
        identity,
        tenant_id,
        permissions: &shared.permissions,
        roles: &shared.roles,
        emitter: &emitter,
    })
    .await?
    {
        CloneCheckedOutcome::Handled(resp) => {
            let found = resp.status != crate::bridge::envelope::Status::NotFound;
            return Ok((vec![resp.payload.to_vec()], found));
        }
        CloneCheckedOutcome::Proceed(checked) => checked,
    };

    if checked.txn_id().is_none()
        && let Some(resolver) = crate::control::write_resolve::resolver_for_plan(checked.plan())
    {
        let resp = crate::control::write_resolve::resolve_checked_write(
            shared, checked, resolver, trace_id,
        )
        .await?;
        let found = resp.status != crate::bridge::envelope::Status::NotFound;
        return Ok((vec![resp.payload.to_vec()], found));
    }

    let gateway = shared.installed_gateway()?;
    let gw_ctx = QueryContext {
        tenant_id: checked.tenant_id(),
        trace_id,
        database_id,
        txn_id: None,
        linearizable: read_scope::linearizable(),
    };
    let resp = gateway.execute_response(&gw_ctx, checked).await?;
    restart_plan_identity(shared, task_database_id, tenant_id, plan_for_shape)?;
    let found = resp.status != crate::bridge::envelope::Status::NotFound;
    Ok((vec![resp.payload.to_vec()], found))
}
