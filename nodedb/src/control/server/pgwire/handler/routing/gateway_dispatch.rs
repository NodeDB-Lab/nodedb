// SPDX-License-Identifier: BUSL-1.1

//! Gateway-based dispatch: routes tasks through `Gateway::execute`, which
//! ships each pre-planned `PhysicalPlan` to the leader that owns it over QUIC
//! via `ExecuteRequest`, rather than raw SQL text.
//!
//! Where a task set runs is decided in `placement`; this file carries it out.
//! Shaping the forwarded payloads into the statement's one answer lives in
//! `gateway_fold`.

use pgwire::api::portal::Format;
use pgwire::api::results::Response;
use pgwire::error::{ErrorInfo, PgWireError, PgWireResult};

use crate::control::gateway::GatewayErrorMap;
use crate::control::security::identity::AuthenticatedIdentity;
use crate::control::security::request_scope::RequestAuthScope;
use crate::control::server::response_shape::redaction::QueryRedaction;
use crate::control::server::response_shape::schema::OutputSchema;
use crate::control::server::shared::metering::{PlanMeteringInfo, meter_dispatch};
use crate::control::server::shared::session::SessionId;
use crate::types::{TenantId, TraceId};
use nodedb_physical::physical_task::PhysicalTask;

use super::super::core::NodeDbPgHandler;
use super::super::plan::describe_plan;
use super::gateway_fold::{GatewayFold, GatewayShaping, plan_produces_rows};

/// Meter one gateway-forwarded task, once its response has already shaped
/// successfully — mirrors `calvin_dispatch::meter_calvin_task`, the sibling
/// remote-dispatch door that bypasses `dispatch_task_loop` the same way.
///
/// `rows` is the row count the shaping step decoded, `None` for a
/// passthrough payload (no decoded row count) — `meter_dispatch` charges one
/// unit for `None`, correct for a write or a zero-row read.
fn meter_gateway_task(
    state: &crate::control::state::SharedState,
    scope: Option<&RequestAuthScope<'_>>,
    info: &PlanMeteringInfo,
    rows: Option<u64>,
) {
    if let Some(scope) = scope {
        meter_dispatch(state, scope, info, rows);
    }
}

/// Resolve the scope the gateway tasks of one request are metered against.
///
/// Resolved before any task dispatches, so a scope error refuses the request
/// instead of surfacing after its work has happened. `None` when metering is
/// disabled.
fn resolve_gateway_metering_scope<'a>(
    state: &'a crate::control::state::SharedState,
    identity: &'a AuthenticatedIdentity,
    database_id: nodedb_types::id::DatabaseId,
) -> crate::Result<Option<RequestAuthScope<'a>>> {
    if !state.metering_config.enabled {
        return Ok(None);
    }
    RequestAuthScope::builder(identity, state.auth_stores())
        .with_session_database(Some(database_id))
        .build()
        .map(Some)
}

/// Everything a gateway dispatch needs besides the tasks themselves.
///
/// These travel together because they all describe the same request: the
/// principal it runs as, the tenant and database it is scoped to, and how its
/// rows are shaped back to the client.
pub(super) struct GatewayDispatchParams<'a> {
    pub(super) identity: &'a AuthenticatedIdentity,
    pub(super) tenant_id: TenantId,
    pub(super) database_id: nodedb_types::id::DatabaseId,
    /// Receives a shaped row set's NOTICE.
    pub(super) session_id: SessionId,
    pub(super) projection: Option<&'a OutputSchema>,
    pub(super) result_formats: &'a Format,
    /// The requester's resolved context; its roles drive column-level
    /// redaction of the forwarded rows.
    pub(super) auth: &'a crate::control::security::auth_context::AuthContext,
}

impl NodeDbPgHandler {
    /// Execute all tasks via the gateway. Each task's plan is dispatched
    /// through `gateway.execute()` which ships the pre-planned physical
    /// plan to the target node via `ExecuteRequest`.
    ///
    /// Clone-check runs here, per task, immediately before forwarding — the
    /// remote leader's own receive side never re-runs it (see
    /// `exec_receiver::executor`), so the sending node is the only place the
    /// copy-up can happen for a task headed off-node.
    ///
    /// The statement answers exactly as a local dispatch does: rows as they
    /// arrive, `RETURNING` rows as one result set, and one command tag
    /// folded over every write task.
    pub(super) async fn dispatch_tasks_via_gateway(
        &self,
        tasks: Vec<PhysicalTask>,
        params: GatewayDispatchParams<'_>,
    ) -> PgWireResult<Vec<Response>> {
        let GatewayDispatchParams {
            identity,
            tenant_id,
            database_id,
            session_id,
            projection,
            result_formats,
            auth,
        } = params;
        // Resolved once for the whole forwarded task set, before the loop.
        let redaction = QueryRedaction::for_plans(
            tenant_id,
            auth,
            tasks.iter().map(|t| (&t.plan, t.database_id)),
        );
        let shaping = GatewayShaping {
            tenant_id,
            database_id,
            projection,
            result_formats,
            redaction: &redaction,
            session_id,
        };
        let gateway = self
            .state
            .installed_gateway()
            .map_err(|e| super::super::super::types::error_to_pg(&e))?;

        // Forwarding is autocommit only: an in-block statement never reaches
        // here (`maybe_dispatch_tasks_via_gateway`), so no transaction id.
        // A strong session's forwarded reads confirm on the node that serves
        // them. Writes ignore the flag: Raft orders them.
        let gw_ctx = crate::control::gateway::core::QueryContext {
            tenant_id,
            trace_id: TraceId::generate(),
            database_id,
            txn_id: None,
            linearizable: self.sessions.read_consistency(session_id).requires_leader(),
        };

        // A derived write beside the user's own never answers the statement,
        // exactly as Calvin's deposit rule has it.
        let mut fold = GatewayFold::for_tasks(&tasks);
        let metering_scope = resolve_gateway_metering_scope(&self.state, identity, database_id)
            .map_err(|e| super::super::super::types::error_to_pg(&e))?;
        for task in tasks {
            let plan_kind = describe_plan(&task.plan);
            // The task moves into authorization below; a row-producing task
            // keeps its plan for shaping the rows it answers with.
            let shape_plan = plan_produces_rows(plan_kind).then(|| task.plan.clone());
            let tag_role = fold.role_of(&task.plan);
            let metering_info = PlanMeteringInfo::extract(&task.plan);
            let emitter = crate::control::security::audit::ArcAuditEmitter(std::sync::Arc::clone(
                &self.state.audit,
            ));
            // A provider relation's rows are filled here, where the identity
            // is. The node the task forwards to cannot fill them.
            let task = crate::control::server::exchange::resolve::materialize_task_providers(
                &self.state,
                identity,
                task,
            )
            .await
            .map_err(|e| super::super::super::types::error_to_pg(&e))?;
            let checked =
                match crate::control::server::shared::clone_write::intercept_and_authorize(
                    crate::control::server::shared::clone_write::InterceptAndAuthorizeParams {
                        state: &self.state,
                        task,
                        identity,
                        tenant_id,
                        permissions: &self.state.permissions,
                        roles: &self.state.roles,
                        emitter: &emitter,
                    },
                )
                .await
                .map_err(|e| super::super::super::types::error_to_pg(&e))?
                {
                    crate::control::server::shared::clone_write::CloneCheckedOutcome::Handled(
                        resp,
                    ) => {
                        // The clone-write hook fully handled this task locally —
                        // never forwarded — so its one payload folds exactly
                        // like a forwarded one.
                        let rows = self
                            .fold_gateway_payload(
                                &mut fold,
                                resp.payload.as_ref(),
                                plan_kind,
                                shape_plan.as_ref(),
                                tag_role,
                                &shaping,
                            )
                            .await?;
                        meter_gateway_task(
                            &self.state,
                            metering_scope.as_ref(),
                            &metering_info,
                            rows,
                        );
                        continue;
                    }
                    crate::control::server::shared::clone_write::CloneCheckedOutcome::Proceed(
                        checked,
                    ) => {
                        if checked.txn_id().is_none()
                            && let Some(resolver) =
                                crate::control::write_resolve::resolver_for_plan(checked.plan())
                        {
                            let resp = crate::control::write_resolve::resolve_checked_write(
                                &self.state,
                                checked,
                                resolver,
                                gw_ctx.trace_id,
                            )
                            .await
                            .map_err(|e| super::super::super::types::error_to_pg(&e))?;
                            let rows = self
                                .fold_gateway_payload(
                                    &mut fold,
                                    resp.payload.as_ref(),
                                    plan_kind,
                                    shape_plan.as_ref(),
                                    tag_role,
                                    &shaping,
                                )
                                .await?;
                            meter_gateway_task(
                                &self.state,
                                metering_scope.as_ref(),
                                &metering_info,
                                rows,
                            );
                            continue;
                        }
                        checked
                    }
                };
            let payloads = gateway.execute(&gw_ctx, checked).await.map_err(|e| {
                let (code, msg) = GatewayErrorMap::to_pgwire(&e);
                PgWireError::UserError(Box::new(ErrorInfo::new(
                    "ERROR".to_owned(),
                    code.to_owned(),
                    msg,
                )))
            })?;

            // One task can yield several payloads (e.g. a multi-page scan).
            // Metered once per task, on the total row count across every
            // payload — never per payload, which bills a single task
            // multiple times. A task with no payload at all folds one empty
            // payload: an opaque execution folds as such, a count-bearing
            // write is refused by the count reader.
            let mut task_rows: Option<u64> = None;
            if payloads.is_empty() {
                task_rows = self
                    .fold_gateway_payload(
                        &mut fold,
                        &[],
                        plan_kind,
                        shape_plan.as_ref(),
                        tag_role,
                        &shaping,
                    )
                    .await?;
            }
            for payload in &payloads {
                if let Some(rows) = self
                    .fold_gateway_payload(
                        &mut fold,
                        payload,
                        plan_kind,
                        shape_plan.as_ref(),
                        tag_role,
                        &shaping,
                    )
                    .await?
                {
                    task_rows = Some(task_rows.unwrap_or(0) + rows);
                }
            }
            meter_gateway_task(
                &self.state,
                metering_scope.as_ref(),
                &metering_info,
                task_rows,
            );
        }

        Ok(self.finish_gateway_fold(fold, &shaping))
    }
}
