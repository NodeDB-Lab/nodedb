// SPDX-License-Identifier: BUSL-1.1

//! SQL execution via the SPSC gateway for WebSocket RPC.

use std::sync::Arc;

use crate::control::gateway::core::QueryContext;
use crate::control::security::audit::ArcAuditEmitter;
use crate::control::security::identity::AuthenticatedIdentity;
use crate::control::security::request_scope::RequestAuthScope;
use crate::control::sequence::SessionSequenceAccess;
use crate::control::server::response_shape::redaction::{QueryRedaction, redact_decoded_value};
use crate::control::server::shared::authorization::authorize_database;
use crate::control::server::shared::cluster_array_dispatch::{is_cluster_array, run_cluster_array};
use crate::control::server::shared::metering::{PlanMeteringInfo, meter_dispatch};
use crate::control::server::shared::plan_admission::{
    PlanAdmissionRequest, plan_authorize_and_admit,
};
use crate::control::server::shared::quota_admission::admit_quota_for_dispatch;
use crate::control::server::shared::session::commit::restart_identity::restart_collection_identity;
use crate::control::server::shared::statement_exec::{
    AtomicStatement, StatementExec, authorize_one_task,
};
use crate::control::state::SharedState;
use crate::types::{DatabaseId, TraceId};

use super::super::atomic_statement::{RoutedStatement, route_http_statement};
use super::super::graph_statement::try_graph_rows;

use crate::control::server::shared::request_runner::{
    RunnerError, RunnerRequest, render_request_rows_json, run_stateless,
};
use crate::control::server::shared::sql_split::split_statements;

/// Error returned by [`execute_sql_rpc`], preserving [`RunnerError`] statement
/// location context for WebSocket JSON-RPC error formatting.
pub(super) enum WsSqlError {
    Engine(crate::Error),
    Runner(RunnerError),
}

impl From<crate::Error> for WsSqlError {
    fn from(error: crate::Error) -> Self {
        Self::Engine(error)
    }
}

impl WsSqlError {
    pub(super) fn into_crate_error(self, tenant_id: crate::types::TenantId) -> crate::Error {
        match self {
            Self::Engine(error) => error,
            Self::Runner(error) => error.into_crate_error(tenant_id),
        }
    }
}

/// Execute SQL and return result as JSON.
///
/// A statement whose tasks commit together takes the shared atomic routes.
/// A Control-Plane orchestrated task (array DDL, a cluster array op,
/// `MERGE`, `UPDATE ... FROM`) runs here. Every other task routes through the
/// gateway.
pub async fn execute_sql(
    shared: &Arc<SharedState>,
    query_ctx: &crate::control::planner::context::QueryContext,
    identity: &AuthenticatedIdentity,
    database_id: DatabaseId,
    sql: &str,
    trace_id: TraceId,
    peer_addr: &str,
) -> crate::Result<serde_json::Value> {
    let tenant_id = identity.tenant_id;
    execute_sql_rpc(
        shared,
        query_ctx,
        identity,
        database_id,
        sql,
        trace_id,
        peer_addr,
    )
    .await
    .map_err(|error| error.into_crate_error(tenant_id))
}

pub(super) async fn execute_sql_rpc(
    shared: &Arc<SharedState>,
    query_ctx: &crate::control::planner::context::QueryContext,
    identity: &AuthenticatedIdentity,
    database_id: DatabaseId,
    sql: &str,
    trace_id: TraceId,
    peer_addr: &str,
) -> Result<serde_json::Value, WsSqlError> {
    let tenant_id = identity.tenant_id;
    let emitter = ArcAuditEmitter(Arc::clone(&shared.audit));
    authorize_database(identity, database_id, &emitter).map_err(crate::Error::from)?;
    // The statement's DDL proposals carry its text. Array DDL is the DDL this route runs.
    let _audit = crate::control::server::shared::session::audit_context::AuditScope::statement(
        identity,
        sql.trim(),
    );

    // Quota enforcement — reject before planning or dispatch.
    shared.check_tenant_quota(tenant_id)?;

    // RPC-selected database is authoritative for RLS; passed as the session
    // database so `scope.database_id()` resolves to `database_id`.
    let request = RequestAuthScope::builder(identity, shared.auth_stores())
        .with_session_database(Some(database_id))
        .build_for_client(peer_addr)?;

    // Admission gate runs before planning/dispatch. WebSocket has no headers for
    // `X-RateLimit-*`, so the outcome is discarded on success; a denial still fails closed.
    crate::control::server::session_auth::check_request_admission(shared, &request, "sql")?;

    let statements = split_statements(sql);
    if statements.len() > 1 {
        let scope = request.into_resolved_scope();
        let output = run_stateless(RunnerRequest {
            state: shared,
            identity,
            scope: &scope,
            database_id,
            trace_id,
            sql,
            statements: &statements,
            allow_wrapper: shared.sql_policy.txn_wrapper_stateless,
            session_overrides: None,
        })
        .await
        .map_err(WsSqlError::Runner)?;
        return Ok(rows_result(render_request_rows_json(&output)));
    }

    if let Some(done) = try_graph_rows(shared, identity, sql, database_id).await {
        return done.map(rows_result).map_err(WsSqlError::Engine);
    }

    let (clean_sql, scope) = crate::control::server::session_auth::apply_per_query_on_deny(
        sql,
        request.into_resolved_scope(),
    );
    // Planning and lease admission run as one retried unit so a descriptor drain
    // between them is absorbed.
    let admission = plan_authorize_and_admit(PlanAdmissionRequest {
        state: shared,
        query_ctx,
        scope: &scope,
        sql: clean_sql,
        trace_id,
    })
    .await?;
    let output_schema = admission.output_schema;

    // A statement admitted under a lease this node then loses ends with a
    // retryable error: a read mid-flight, a write only before dispatch.
    admission.lease_scope.check_not_revoked()?;

    // The shared atomic routes run a statement whose tasks commit together:
    // the implicit transaction, the implicit-edge gate, and a Calvin commit
    // for a write that spans vShards. WebSocket RPC carries no session:
    // `nextval` advances the registry, `currval` reports "not yet called in
    // this session".
    let sequences = SessionSequenceAccess::for_session(shared, None, database_id, tenant_id);
    let exec = StatementExec {
        state: shared,
        identity,
        scope: &scope,
        output_schema: Some(&output_schema),
        database_id,
        sequences: &sequences,
    };
    let routed = {
        let _request = shared.tenant_request_guard(tenant_id);
        // Boxed: the atomic routes nest the Calvin commit future, and inlining
        // it here nests past the layout limit.
        Box::pin(route_http_statement(
            &exec,
            AtomicStatement {
                tasks: admission.tasks,
                lease_scope: admission.lease_scope,
                sum_target_reads: admission.sum_target_reads,
            },
        ))
        .await?
    };
    let AtomicStatement {
        tasks, lease_scope, ..
    } = match routed {
        RoutedStatement::Answered(rows) => return Ok(rows_result(rows)),
        RoutedStatement::PerTask(statement) => statement,
    };

    let sync_database = crate::control::mirror::source::sync::sync_database_of(shared, &tasks);
    let read_only = tasks
        .iter()
        .all(|task| !crate::control::server::shared::write_admission::plan_is_write(&task.plan));
    let body = async {
        let _request = shared.tenant_request_guard(tenant_id);

        // Resolved once and reused at every decode site — orchestrated rows and plain
        // dispatch rows must be redacted by the same policy snapshot.
        let redaction = QueryRedaction::for_plans(
            tenant_id,
            scope.auth(),
            tasks.iter().map(|t| (&t.plan, t.database_id)),
        );

        let mut results = Vec::new();
        // Checked once, not per task: keeps per-task extraction a no-op when metering
        // is disabled (the default).
        let metering_enabled = shared.metering_config.enabled;
        for task in tasks {
            // Extracted before `task.plan` is cloned/moved; `results.len()` gives this
            // task's row-count baseline for the delta metered below.
            let plan_metering_info =
                metering_enabled.then(|| PlanMeteringInfo::extract(&task.plan));
            // A spent hard quota refuses the task before it runs; charging below is
            // success-path only and never refuses.
            if let Some(info) = &plan_metering_info {
                admit_quota_for_dispatch(shared, &scope, info)?;
            }
            let rows_before = results.len();
            // The row shape of this task's payloads, from its plan.
            let row_context = crate::bridge::envelope::describe_row_context(&task.plan);

            // Array DDL proposes a replicated catalog entry, never a core task.
            if crate::control::array_catalog::ddl::is_array_ddl(&task.plan) {
                let authorized_task = authorize_one_task(shared, identity, &task)?;
                let resp = crate::control::array_catalog::ddl::run_authorized_array_ddl(
                    shared,
                    authorized_task,
                )
                .await?;
                let json = crate::data::executor::response_codec::decode_row_payload_to_json(
                    &resp.payload,
                    row_context,
                )?;
                match sonic_rs::from_str::<serde_json::Value>(&json) {
                    Ok(value) => results.push(value),
                    Err(_) => results.push(serde_json::Value::String(json)),
                }
                continue;
            }

            // A cluster array op runs through this node's array coordinator,
            // which routes it to the shards that own its cells.
            if is_cluster_array(&task.plan) {
                let authorized_task = authorize_one_task(shared, identity, &task)?;
                let payload = run_cluster_array(shared, authorized_task).await?;
                if !payload.is_empty() {
                    let json = crate::data::executor::response_codec::decode_row_payload_to_json(
                        &payload,
                        row_context,
                    )?;
                    match sonic_rs::from_str::<serde_json::Value>(&json) {
                        Ok(mut v) => {
                            redact_decoded_value(
                                Some(&redaction),
                                &shared.redaction,
                                row_context,
                                &mut v,
                            );
                            results.push(v);
                        }
                        Err(_) => results.push(serde_json::Value::String(json)),
                    }
                }
                meter_task(shared, &scope, &plan_metering_info, rows_before, &results);
                continue;
            }

            // Orchestrated bulk DMLs always enter an implicit transaction before dispatch.
            if matches!(
                &task.plan,
                crate::bridge::envelope::PhysicalPlan::Document(
                    nodedb_physical::physical_plan::DocumentOp::InsertSelect { .. }
                        | nodedb_physical::physical_plan::DocumentOp::Merge {
                            resolved_inserts: None,
                            ..
                        }
                        | nodedb_physical::physical_plan::DocumentOp::UpdateFromJoin {
                            source_rows: None,
                            ..
                        },
                )
            ) {
                return Err(crate::Error::Internal {
                    detail: "autocommit INSERT ... SELECT / MERGE / UPDATE ... FROM must execute \
                             inside an implicit transaction"
                        .into(),
                });
            }

            // A governed columnar predicate UPDATE/DELETE resolves to a concrete row set
            // before proposing.
            if let Some(resolver) = crate::control::write_resolve::resolver_for_plan(&task.plan) {
                let authorized_task = authorize_one_task(shared, identity, &task)?;
                match crate::control::write_resolve::run_authorized_write_resolve(
                    shared,
                    authorized_task,
                    resolver,
                )
                .await
                {
                    Ok(resp) => {
                        let payload = resp.payload.to_vec();
                        if !payload.is_empty() {
                            let json =
                                crate::data::executor::response_codec::decode_row_payload_to_json(
                                    &payload,
                                    row_context,
                                )?;
                            match sonic_rs::from_str::<serde_json::Value>(&json) {
                                Ok(mut v) => {
                                    redact_decoded_value(
                                        Some(&redaction),
                                        &shared.redaction,
                                        row_context,
                                        &mut v,
                                    );
                                    results.push(v);
                                }
                                Err(_) => results.push(serde_json::Value::String(json)),
                            }
                        }
                    }
                    Err(e) => return Err(e),
                }
                meter_task(shared, &scope, &plan_metering_info, rows_before, &results);
                continue;
            }

            // A provider relation's rows are filled here, where the identity
            // is. The node the gateway runs the task on cannot fill them.
            let task = crate::control::server::exchange::resolve::materialize_task_providers(
                shared, identity, task,
            )
            .await?;
            // Clone CoW write-path interception, then authorization, run once per
            // task before dispatch — same protocol-neutral gate every transport runs.
            let emitter =
                crate::control::security::audit::ArcAuditEmitter(Arc::clone(&shared.audit));
            let checked =
                match crate::control::server::shared::clone_write::intercept_and_authorize(
                    crate::control::server::shared::clone_write::InterceptAndAuthorizeParams {
                        state: shared,
                        task,
                        identity,
                        tenant_id,
                        permissions: &shared.permissions,
                        roles: &shared.roles,
                        emitter: &emitter,
                    },
                )
                .await?
                {
                    crate::control::server::shared::clone_write::CloneCheckedOutcome::Handled(
                        resp,
                    ) => {
                        let payload = resp.payload.to_vec();
                        if !payload.is_empty() {
                            let json =
                                crate::data::executor::response_codec::decode_row_payload_to_json(
                                    &payload,
                                    row_context,
                                )?;
                            match sonic_rs::from_str::<serde_json::Value>(&json) {
                                Ok(mut v) => {
                                    redact_decoded_value(
                                        Some(&redaction),
                                        &shared.redaction,
                                        row_context,
                                        &mut v,
                                    );
                                    results.push(v);
                                }
                                Err(_) => results.push(serde_json::Value::String(json)),
                            }
                        }
                        meter_task(shared, &scope, &plan_metering_info, rows_before, &results);
                        continue;
                    }
                    crate::control::server::shared::clone_write::CloneCheckedOutcome::Proceed(
                        checked,
                    ) => checked,
                };

            // WebSocket RPC has no session transaction (no BEGIN / COMMIT), so
            // every task is autocommit and forwards with no transaction id.
            let restart_collection = checked
                .plan()
                .truncate_target()
                .and_then(|(collection, restart)| restart.then(|| collection.as_str().to_owned()));
            let gw_ctx = QueryContext {
                tenant_id: checked.tenant_id(),
                trace_id,
                database_id: checked.database_id(),
                txn_id: None,
                linearizable: crate::control::server::shared::session::read_scope::linearizable(),
            };
            let payloads: crate::Result<Vec<Vec<u8>>> = match shared.installed_gateway() {
                Ok(gateway) => gateway.execute(&gw_ctx, checked).await,
                Err(error) => Err(error),
            };

            match payloads {
                Ok(vecs) => {
                    if let Some(collection) = &restart_collection {
                        restart_collection_identity(
                            shared,
                            gw_ctx.database_id,
                            gw_ctx.tenant_id,
                            collection,
                        )?;
                    }
                    for payload in vecs {
                        if !payload.is_empty() {
                            let json =
                                crate::data::executor::response_codec::decode_row_payload_to_json(
                                    &payload,
                                    row_context,
                                )?;
                            match sonic_rs::from_str::<serde_json::Value>(&json) {
                                Ok(mut v) => {
                                    redact_decoded_value(
                                        Some(&redaction),
                                        &shared.redaction,
                                        row_context,
                                        &mut v,
                                    );
                                    results.push(v);
                                }
                                Err(_) => results.push(serde_json::Value::String(json)),
                            }
                        }
                    }
                }
                Err(e) => return Err(e),
            }
            meter_task(shared, &scope, &plan_metering_info, rows_before, &results);
        }

        Ok(rows_result(results))
    };
    if read_only {
        lease_scope
            .guard(body)
            .await
            .map_err(WsSqlError::Engine)?
            .map_err(WsSqlError::Engine)
    } else {
        let answer = body.await.map_err(WsSqlError::Engine)?;
        if let Some(database) = sync_database {
            crate::control::mirror::source::sync::await_mirror_sync(shared, database)
                .await
                .map_err(WsSqlError::Engine)?;
        }
        Ok(answer)
    }
}

/// The RPC result for a statement's JSON rows: `null` for none, the row
/// itself for one, an array for more.
fn rows_result(mut rows: Vec<serde_json::Value>) -> serde_json::Value {
    match rows.len() {
        0 => serde_json::Value::Null,
        1 => rows.pop().unwrap_or(serde_json::Value::Null),
        _ => serde_json::Value::Array(rows),
    }
}

/// Meter one task's dispatch after its rows are pushed onto `results` —
/// the row count is the delta since `rows_before`.
fn meter_task(
    shared: &SharedState,
    scope: &RequestAuthScope<'_>,
    info: &Option<PlanMeteringInfo>,
    rows_before: usize,
    results: &[serde_json::Value],
) {
    if let Some(info) = info {
        let task_rows = (results.len() - rows_before) as u64;
        meter_dispatch(shared, scope, info, Some(task_rows));
    }
}

#[cfg(test)]
#[path = "execute_sql_tests.rs"]
mod tests;
