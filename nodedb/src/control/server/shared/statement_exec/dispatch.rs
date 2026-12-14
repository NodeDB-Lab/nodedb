// SPDX-License-Identifier: BUSL-1.1

//! The single-task dispatch primitive a planned statement's loop calls.
//!
//! Decides HOW one already-planned task reaches an engine: a Control-Plane
//! orchestrator, Exchange resolution, then the gateway. The statement loop
//! decides what to do with the answers.

use std::sync::Arc;

use nodedb_physical::physical_plan::DocumentOp;
use nodedb_physical::physical_task::PhysicalTask;

use crate::bridge::envelope::{PhysicalPlan, Response};
use crate::control::gateway::core::QueryContext as GatewayQueryContext;
use crate::control::gateway::router::is_task_vshard_scoped;
use crate::control::security::audit::ArcAuditEmitter;
use crate::control::security::identity::{AuthenticatedIdentity, Permission, required_permission};
use crate::control::server::exchange::resolve::{Resolved, resolve_and_materialize};
use crate::control::server::exchange::{DistributedReadCapture, ReadRequester, ReadScope};
use crate::control::server::shared::authorization::{AuthorizedTask, authorize_task_set};
use crate::control::server::shared::clone_read::{
    CloneReadInterceptParams, CloneReadOutcome, maybe_intercept_clone_read,
};
use crate::control::server::shared::clone_write::{
    CloneCheckedOutcome, InterceptAndAuthorizeParams, intercept_and_authorize,
};
use crate::control::server::shared::session::read_scope;
use crate::control::server::shared::write_admission::check_mirror_read;
use crate::control::state::SharedState;
use crate::types::TraceId;

/// One dispatched task's answer.
pub(crate) struct DispatchedTask {
    pub(crate) response: Response,
    /// The reads a distributed gather captured.
    pub(crate) distributed_reads: Vec<DistributedReadCapture>,
}

impl DispatchedTask {
    fn answered(response: Response) -> Self {
        Self {
            response,
            distributed_reads: Vec::new(),
        }
    }
}

/// Authorize one task with no clone-write check. Used only for the
/// Control-Plane orchestrated plans (`Merge`, `UpdateFromJoin`, a governed
/// predicate resolution, array DDL, a cluster array op), which are never
/// clone-write shapes.
pub(crate) fn authorize_one_task(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    task: &PhysicalTask,
) -> crate::Result<AuthorizedTask> {
    let emitter = ArcAuditEmitter(Arc::clone(&state.audit));
    authorize_task_set(
        identity,
        std::slice::from_ref(task),
        &state.permissions,
        &state.roles,
        &emitter,
    )
    .map_err(crate::Error::from)?
    .into_tasks()
    .into_iter()
    .next()
    .ok_or_else(|| crate::Error::Internal {
        detail: "authorization returned an empty capability set".into(),
    })
}

/// Dispatch one `PhysicalTask` and return its answer.
///
/// Multi-arm writes run through Control-Plane orchestrators. Everything else
/// resolves its Exchange nodes, then routes through
/// [`dispatch_task_via_gateway`].
pub(crate) async fn dispatch_statement_task(
    state: &Arc<SharedState>,
    identity: &AuthenticatedIdentity,
    mut task: PhysicalTask,
) -> crate::Result<DispatchedTask> {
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

    // Array DDL proposes a replicated catalog entry.
    if crate::control::array_catalog::ddl::is_array_ddl(&task.plan) {
        let authorized = authorize_one_task(state, identity, &task)?;
        let response =
            crate::control::array_catalog::ddl::run_authorized_array_ddl(state, authorized).await?;
        return Ok(DispatchedTask::answered(response));
    }

    // Exchange legs run below, ahead of the dispatch capability gate's mirror
    // read check, so a read checks here first.
    if required_permission(&task.plan) == Permission::Read && !identity.is_internal_service() {
        check_mirror_read(state, task.database_id)?;
    }

    // Materialize catalog providers and resolve Exchange nodes before
    // dispatch. Every leg of a read at a leader-confirming level confirms its
    // group where it is served.
    let linearizable = read_scope::linearizable();

    // A clone read runs first: resolving Exchange nodes below dispatches
    // straight to the Data Plane, past the clone gate.
    let emitter = ArcAuditEmitter(Arc::clone(&state.audit));
    if required_permission(&task.plan) == Permission::Read
        && let CloneReadOutcome::Handled(answer) =
            maybe_intercept_clone_read(CloneReadInterceptParams {
                state,
                task: &task,
                identity,
                tenant_id: task.tenant_id,
                permissions: &state.permissions,
                roles: &state.roles,
                emitter: &emitter,
                linearizable,
            })
            .await?
    {
        return Ok(DispatchedTask {
            response: answer.response,
            distributed_reads: answer.distributed_reads,
        });
    }

    let mut spill_guard =
        crate::control::server::exchange::PlanSpillGuard::new(Arc::clone(&state.spill_quota));
    let requester = ReadRequester::for_statement(identity);
    let scope = ReadScope {
        database_id: task.database_id,
        tenant_id: task.tenant_id,
        trace_id: TraceId::ZERO,
        txn_id: task.txn_id,
        linearizable,
        requester: Some(&requester),
        allow_local_spill: true,
    };
    let distributed_reads = match resolve_and_materialize(state, identity, task.plan, scope).await?
    {
        Resolved::Gathered(response, _watermarks, distributed_reads) => {
            return Ok(DispatchedTask {
                response,
                distributed_reads,
            });
        }
        Resolved::Plan(resolved_plan, caps) => {
            spill_guard.collect_from_plan(&resolved_plan);
            task.plan = *resolved_plan;
            caps
        }
        // A materialized statement gathers the stream into one response.
        Resolved::Stream(stream) => {
            let response =
                crate::control::server::exchange::gather::stream_to_response(stream).await?;
            return Ok(DispatchedTask::answered(response));
        }
    };

    let response = dispatch_task_via_gateway(state, identity, task).await?;
    Ok(DispatchedTask {
        response,
        distributed_reads,
    })
}

/// Dispatch one `PhysicalTask` through the gateway.
///
/// The task takes the clone copy-on-write gate and authorization first. A
/// staged write and the other transaction meta-ops run on the core of the
/// task's own vShard. Every other task routes through
/// `Gateway::execute_response`, which handles cluster-aware routing, typed
/// `NotLeader` retry and plan caching. A `NotFound` verdict comes back as an
/// error status.
pub(crate) async fn dispatch_task_via_gateway(
    state: &Arc<SharedState>,
    identity: &AuthenticatedIdentity,
    task: PhysicalTask,
) -> crate::Result<Response> {
    let tenant_id = task.tenant_id;
    let emitter = ArcAuditEmitter(Arc::clone(&state.audit));
    let checked = match intercept_and_authorize(InterceptAndAuthorizeParams {
        state,
        task,
        identity,
        tenant_id,
        permissions: &state.permissions,
        roles: &state.roles,
        emitter: &emitter,
    })
    .await?
    {
        CloneCheckedOutcome::Handled(response) => return Ok(response),
        CloneCheckedOutcome::Proceed(checked) => checked,
    };
    if checked.txn_id().is_none()
        && let Some(resolver) = crate::control::write_resolve::resolver_for_plan(checked.plan())
    {
        return crate::control::write_resolve::resolve_checked_write(
            state,
            checked,
            resolver,
            TraceId::generate(),
        )
        .await;
    }
    let database_id = checked.database_id();
    let txn_id = checked.txn_id();

    let gateway = state.installed_gateway()?;
    // The gateway routes a vShard-scoped meta-op to vShard 0. A write takes
    // the durable route, a read the read route.
    if is_task_vshard_scoped(checked.plan()) {
        return crate::control::server::dispatch_utils::dispatch_authorized_task_by_class(
            state,
            checked,
            TraceId::generate(),
        )
        .await;
    }
    let gw_ctx = GatewayQueryContext {
        tenant_id,
        trace_id: TraceId::generate(),
        database_id,
        // The in-block transaction id lets local dispatch resolve the
        // per-transaction staging overlay.
        txn_id,
        linearizable: read_scope::linearizable(),
    };
    gateway.execute_response(&gw_ctx, checked).await
}

#[cfg(test)]
mod tests {
    use nodedb_physical::physical_plan::{
        DocumentOp, ExchangeMode, ExchangeOp, PhysicalPlan, QueryOp, SetOpKind,
    };
    use nodedb_physical::physical_task::{PhysicalTask, PostSetOp};
    use nodedb_types::id::TxnId;
    use nodedb_types::{DatabaseId, Lsn, QualifiedCollection, SystemTimeScope, TenantId};

    use super::*;
    use crate::bridge::Status;
    use crate::bridge::dispatch::{BridgeResponse, CoreChannelDataSide, Dispatcher};
    use crate::control::security::catalog::StoredCollection;
    use crate::control::security::identity::{
        AuthMethod, AuthenticatedIdentity, DatabaseSet, Role,
    };
    use crate::types::VShardId;
    use crate::wal::WalManager;

    fn gather_scan(collection: &str) -> PhysicalPlan {
        PhysicalPlan::Query(QueryOp::Exchange(ExchangeOp {
            child: Box::new(PhysicalPlan::Document(DocumentOp::Scan {
                collection: QualifiedCollection::new(DatabaseId::DEFAULT, collection),
                filters: Vec::new(),
                rls_filters: Vec::new(),
                limit: 10,
                offset: 0,
                sort_keys: Vec::new(),
                distinct: false,
                projection: Vec::new(),
                computed_columns: Vec::new(),
                window_functions: Vec::new(),
                system_time: SystemTimeScope::Current,
                valid_at_ms: None,
                prefilter: None,
            })),
            mode: ExchangeMode::Gather {
                as_aggregate: false,
            },
        }))
    }

    async fn empty_rows_core(state: Arc<SharedState>, mut side: CoreChannelDataSide) {
        loop {
            while let Ok(request) = side.request_rx.try_pop() {
                let request_id = request.inner.request_id;
                let _ = side.response_tx.try_push(BridgeResponse {
                    inner: Response {
                        request_id,
                        status: Status::Ok,
                        attempt: 1,
                        partial: false,
                        payload: vec![0x90].into(),
                        watermark_lsn: Lsn::ZERO,
                        error_code: None,
                        stage_vote: None,
                        read_vshards: crate::types::ReadShards::new(),
                        write_set: Vec::new(),
                    },
                });
            }
            state.poll_and_route_responses();
            tokio::task::yield_now().await;
        }
    }

    #[tokio::test]
    async fn dispatch_statement_task_preserves_captures_across_resolved_plan() {
        let dir = tempfile::tempdir().expect("tempdir");
        let wal =
            Arc::new(WalManager::open_for_testing(&dir.path().join("dispatch.wal")).expect("wal"));
        let (dispatcher, mut data_sides) = Dispatcher::new(1, 64);
        let side = data_sides.pop().expect("one data side");
        let state = SharedState::new(dispatcher, wal).expect("shared state");
        crate::bootstrap::state_wiring::install_gateway(&state).expect("install gateway");
        let tenant_id = TenantId::new(7);
        for name in ["left_col", "right_col"] {
            let mut stored = StoredCollection::stamped_for_test(tenant_id.as_u64(), name, "tester");
            stored.is_active = true;
            state
                .credentials
                .catalog()
                .put_collection(DatabaseId::DEFAULT, &stored)
                .expect("put collection");
        }

        let core_handle = tokio::spawn(empty_rows_core(Arc::clone(&state), side));
        let task = PhysicalTask {
            tenant_id,
            vshard_id: VShardId::new(0),
            database_id: DatabaseId::DEFAULT,
            plan: PhysicalPlan::Query(QueryOp::SetOp {
                inputs: vec![gather_scan("left_col"), gather_scan("right_col")],
                op: SetOpKind::UnionAll,
                columns: vec![vec!["x".into()], vec!["x".into()]],
                computed: Vec::new(),
            }),
            post_set_op: PostSetOp::None,
            txn_id: Some(TxnId::new(1)),
        };
        let identity = AuthenticatedIdentity::new_regular(
            100,
            "user",
            tenant_id,
            AuthMethod::Trust,
            vec![Role::TenantAdmin],
            None,
            DatabaseSet::All,
        );

        let out = dispatch_statement_task(&state, &identity, task)
            .await
            .expect("dispatch set_op task");
        core_handle.abort();

        assert_eq!(out.distributed_reads.len(), 2);
    }
}
