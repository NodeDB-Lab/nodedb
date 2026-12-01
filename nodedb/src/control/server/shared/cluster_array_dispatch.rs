// SPDX-License-Identifier: BUSL-1.1

//! Protocol-neutral `ClusterArray` plan dispatch, shared by every transport.
//!
//! Autocommit `ClusterArrayOp::{Put, Delete}` plans expand into per-vShard
//! `ArrayOp::{Put, Delete}` tasks and commit atomically through Calvin. Read
//! and maintenance ops (`Slice`, `Agg`, `Elementwise`, `Flush`, `Compact`)
//! run on the Control Plane through `ClusterArrayExecutor`. Neither path sends a
//! `PhysicalPlan::ClusterArray` directly across the SPSC bridge:
//!
//! - pgwire, native and the shared statement loop
//!   (`shared::statement_exec`) call [`execute_cluster_array`] and render the
//!   [`ClusterArrayShaped`] outcome in their own shape. The protocol
//!   adapters live in `pgwire::handler::routing::cluster_array` and
//!   `native::dispatch::cluster_array`.
//! - HTTP and WebSocket RPC call [`run_cluster_array`] and shape the raw
//!   payload the way they shape a gateway payload.

use std::sync::Arc;

use nodedb_physical::physical_plan::{ClusterArrayOp, PhysicalPlan};
use nodedb_physical::physical_task::PhysicalTask;

use crate::control::cluster::ClusterArrayExecutor;
use crate::control::planner::calvin::{
    TxnDispatchPosition, TxnProvenance, TxnReads, dispatch_strict_atomic_tasks_to_calvin,
};
use crate::control::security::auth_context::AuthContext;
use crate::control::server::response_shape::compose::{self, ShapeOutcome};
use crate::control::server::response_shape::redaction::QueryRedaction;
use crate::control::server::response_shape::schema::OutputSchema;
use crate::control::server::response_shape::types::{
    DmlOutcome, PlanKind, ShapedRows, describe_plan,
};
use crate::control::server::shared::authorization::AuthorizedTask;
use crate::control::server::shared::session::txn_expand::expand_cluster_array_write;
use crate::control::server::shared::sql::staging_predicates::require_affected_count;
use crate::control::state::SharedState;
use crate::data::executor::response_codec;

/// What one `ClusterArrayOp` answers with, before any protocol renders it.
pub(crate) enum ClusterArrayShaped {
    /// A read's rows (`Slice` / `Agg`). Any carried client-facing notice
    /// lives on `ShapedRows::notice`.
    Rows(ShapedRows),
    /// A write's count (`Put` / `Delete`), with the verb the tag names it.
    Affected(DmlOutcome),
}

/// Whether `plan` is a `ClusterArray` plan. Every transport tests this after
/// authorization and runs a match through [`run_cluster_array`] or
/// [`execute_cluster_array`], never through the gateway.
pub(crate) fn is_cluster_array(plan: &PhysicalPlan) -> bool {
    matches!(plan, PhysicalPlan::ClusterArray(_))
}

/// Execute one authorized `ClusterArrayOp` and return its raw payload.
///
/// Autocommit `Put` and `Delete` expand to per-vShard `ArrayOp` tasks and
/// commit through Calvin; all other ops run through `ClusterArrayExecutor`.
/// The payload matches the local `ArrayOp` shape so transports shape it with
/// `describe_plan` of the task's plan.
pub(crate) async fn run_cluster_array(
    state: &Arc<SharedState>,
    authorized: AuthorizedTask,
) -> crate::Result<Vec<u8>> {
    let user_roles = authorized.identity().role_names();
    run_cluster_array_inner(state, authorized.into_physical_task(), user_roles).await
}

/// [`run_cluster_array`] for a task whose authority comes from an already
/// admitted operation, such as a read inside a trigger or procedure body's
/// system transaction.
pub(crate) async fn run_trusted_cluster_array(
    state: &Arc<SharedState>,
    task: PhysicalTask,
) -> crate::Result<Vec<u8>> {
    run_cluster_array_inner(state, task, Vec::new()).await
}

async fn run_cluster_array_inner(
    state: &Arc<SharedState>,
    task: PhysicalTask,
    user_roles: Vec<String>,
) -> crate::Result<Vec<u8>> {
    // An in-transaction `Slice`/`Agg` carries the transaction id, and each
    // shard folds that transaction's staged cells into its result.
    let txn_id = task.txn_id;
    let PhysicalPlan::ClusterArray(ref cluster_op) = task.plan else {
        return Err(crate::Error::Internal {
            detail: "authorized task is not a ClusterArray operation".to_owned(),
        });
    };

    let op = match cluster_op {
        ClusterArrayOp::Put {
            array_id, cells, ..
        } => {
            return dispatch_calvin_array_write(
                state,
                &task,
                user_roles,
                "put",
                &array_id.name,
                "inserted",
                Some(cells.len() as u64),
            )
            .await;
        }
        ClusterArrayOp::Delete { array_id, .. } => {
            return dispatch_calvin_array_write(
                state,
                &task,
                user_roles,
                "delete",
                &array_id.name,
                "deleted",
                None,
            )
            .await;
        }
        ClusterArrayOp::Slice { .. } => "slice",
        ClusterArrayOp::Agg { .. } => "agg",
        ClusterArrayOp::Elementwise { .. } => "elementwise",
        ClusterArrayOp::Flush { .. } => "flush",
        ClusterArrayOp::Compact { .. } => "compact",
    };

    let transport = state
        .cluster_transport
        .as_ref()
        .ok_or_else(|| crate::Error::Internal {
            detail: "cluster transport not available for ClusterArray dispatch".to_owned(),
        })?;
    let routing = state
        .cluster_routing
        .as_ref()
        .ok_or_else(|| crate::Error::Internal {
            detail: "cluster routing not available for ClusterArray dispatch".to_owned(),
        })?;
    let executor = ClusterArrayExecutor::new(
        Arc::clone(transport),
        Arc::clone(routing),
        state.node_id,
        Arc::clone(state),
    );
    tracing::debug!(
        op,
        ?txn_id,
        array = %cluster_op.array_id().name,
        "cluster array dispatch"
    );
    executor.execute(cluster_op, txn_id).await
}

async fn dispatch_calvin_array_write(
    state: &Arc<SharedState>,
    task: &PhysicalTask,
    user_roles: Vec<String>,
    op: &str,
    array_name: &str,
    empty_count_key: &str,
    expected_put_cells: Option<u64>,
) -> crate::Result<Vec<u8>> {
    if task.txn_id.is_some() {
        return Err(crate::Error::Internal {
            detail: format!(
                "in-transaction ClusterArrayOp::{op} must stage per shard before commit"
            ),
        });
    }
    let Some((_tag, shard_tasks)) = expand_cluster_array_write(task)? else {
        return Err(crate::Error::Internal {
            detail: format!("failed to expand ClusterArrayOp::{op} into per-shard tasks"),
        });
    };
    if shard_tasks.is_empty() {
        return response_codec::encode_count(empty_count_key, 0);
    }
    tracing::debug!(
        op,
        array = array_name,
        shard_count = shard_tasks.len(),
        "cluster array calvin dispatch"
    );
    let response = dispatch_strict_atomic_tasks_to_calvin(
        state,
        &shard_tasks,
        task.tenant_id,
        TxnDispatchPosition::Autocommit,
        TxnReads::none(),
        None,
        TxnProvenance::client(user_roles),
    )
    .await?
    .ok_or_else(|| crate::Error::Internal {
        detail: format!("Calvin dispatch returned no response for ClusterArrayOp::{op}"),
    })?;
    let payload = response.payload.to_vec();
    if let Some(expected) = expected_put_cells {
        let affected = require_affected_count(&payload)?;
        if affected != expected {
            return Err(crate::Error::Internal {
                detail: format!("array put: the shards wrote {affected} of {expected} cells"),
            });
        }
    }
    Ok(payload)
}

/// Execute one authorized `ClusterArrayOp` through [`run_cluster_array`] and
/// shape its payload into protocol-neutral rows or a count-bearing outcome.
pub(crate) async fn execute_cluster_array(
    state: &Arc<SharedState>,
    auth: &AuthContext,
    authorized: AuthorizedTask,
    projection: Option<&OutputSchema>,
) -> crate::Result<ClusterArrayShaped> {
    let tenant_id = authorized.tenant_id();
    let cluster_plan_kind = describe_plan(authorized.plan());
    // The coordinator path builds no `PhysicalPlan` per shard, so the source
    // collection comes straight off the op's array name. A single source
    // means bare-key matching, which is what an array's cell rows carry.
    let PhysicalPlan::ClusterArray(cluster_op) = authorized.plan() else {
        return Err(crate::Error::Internal {
            detail: "authorized task is not a ClusterArray operation".to_owned(),
        });
    };
    let array_name = cluster_op.array_id().name.clone();
    let payload_bytes = run_cluster_array(state, authorized).await?;
    let redaction =
        QueryRedaction::for_collections(tenant_id, auth, vec![(String::new(), array_name)]);
    // A cluster array plan projects attribute names only, never a
    // Control-Plane computed column, so no session sequence access.
    match compose::shape_payload_no_plan(
        &payload_bytes,
        cluster_plan_kind,
        // Array cells answer flat rows.
        crate::data::executor::response_codec::RowContext::Flat,
        projection,
        Some(redaction.ctx(&state.redaction)),
        None,
        &crate::control::crs_context::crs_set_for(state),
    )? {
        ShapeOutcome::Rows(shaped) => Ok(ClusterArrayShaped::Rows(shaped)),
        ShapeOutcome::Passthrough => match cluster_plan_kind {
            PlanKind::DmlResult(verb) => {
                let affected = require_affected_count(&payload_bytes)?;
                Ok(ClusterArrayShaped::Affected(DmlOutcome { verb, affected }))
            }
            // `cluster_plan_kind` above is only ever `ArraySlice`, `MultiRow`
            // or `DmlResult(_)`; the remaining `PlanKind` variants can never
            // reach this arm. Kept exhaustive (no `_ =>`) so a future
            // `PlanKind` desync surfaces as a typed error rather than a panic.
            PlanKind::DmlResultByOp
            | PlanKind::Execution
            | PlanKind::ArraySlice
            | PlanKind::GraphRag
            | PlanKind::ReturningRows
            | PlanKind::SingleDocument
            | PlanKind::MultiRow => Err(crate::Error::Internal {
                detail: format!(
                    "ClusterArray dispatch produced an unreachable passthrough plan kind: \
                     {cluster_plan_kind:?}"
                ),
            }),
        },
    }
}

#[cfg(test)]
mod tests {
    use nodedb_array::types::ArrayId;
    use nodedb_physical::physical_task::PostSetOp;
    use nodedb_types::{DatabaseId, TenantId};

    use super::*;
    use crate::bridge::dispatch::Dispatcher;
    use crate::control::security::identity::{AuthenticatedIdentity, DatabaseSet};
    use crate::control::server::shared::statement_exec::authorize_one_task;
    use crate::types::{TxnId, VShardId};
    use crate::wal::WalManager;

    fn test_state(dir: &tempfile::TempDir) -> Arc<SharedState> {
        let wal =
            Arc::new(WalManager::open_for_testing(&dir.path().join("dispatch.wal")).expect("wal"));
        let (dispatcher, _data_sides) = Dispatcher::new(1, 64);
        SharedState::new(dispatcher, wal).expect("state")
    }

    fn system_identity() -> AuthenticatedIdentity {
        AuthenticatedIdentity::new_internal_service(
            0,
            "system",
            TenantId::new(1),
            Vec::new(),
            true,
            None,
            DatabaseSet::All,
        )
    }

    fn empty_put_task(txn_id: Option<TxnId>) -> PhysicalTask {
        let array_id = ArrayId::new(TenantId::new(1), "grid");
        PhysicalTask {
            tenant_id: TenantId::new(1),
            vshard_id: VShardId::new(0),
            database_id: DatabaseId::DEFAULT,
            plan: PhysicalPlan::ClusterArray(ClusterArrayOp::Put {
                array_id,
                array_id_msgpack: Vec::new(),
                cells: Vec::new(),
                wal_lsn: 0,
                prefix_bits: 8,
            }),
            post_set_op: PostSetOp::None,
            txn_id,
        }
    }

    fn empty_delete_task(txn_id: Option<TxnId>) -> PhysicalTask {
        let array_id = ArrayId::new(TenantId::new(1), "grid");
        PhysicalTask {
            tenant_id: TenantId::new(1),
            vshard_id: VShardId::new(0),
            database_id: DatabaseId::DEFAULT,
            plan: PhysicalPlan::ClusterArray(ClusterArrayOp::Delete {
                array_id,
                array_id_msgpack: Vec::new(),
                coords: Vec::new(),
                wal_lsn: 0,
                prefix_bits: 8,
            }),
            post_set_op: PostSetOp::None,
            txn_id,
        }
    }

    #[tokio::test]
    async fn empty_put_returns_zero_without_calvin_submit() {
        let dir = tempfile::tempdir().expect("tempdir");
        let state = test_state(&dir);
        assert!(state.cluster_transport.is_none());

        let task = empty_put_task(None);
        let authorized = authorize_one_task(&state, &system_identity(), &task).expect("authorize");
        let payload = run_cluster_array(&state, authorized)
            .await
            .expect("empty put succeeds without Calvin");
        assert_eq!(
            require_affected_count(&payload).expect("count"),
            0,
            "empty put must report 0 inserted"
        );

        let trusted = run_trusted_cluster_array(&state, empty_put_task(None))
            .await
            .expect("trusted empty put succeeds without Calvin");
        assert_eq!(require_affected_count(&trusted).expect("count"), 0);
    }

    #[tokio::test]
    async fn empty_delete_returns_zero_without_calvin_submit() {
        let dir = tempfile::tempdir().expect("tempdir");
        let state = test_state(&dir);
        assert!(state.cluster_transport.is_none());

        let task = empty_delete_task(None);
        let authorized = authorize_one_task(&state, &system_identity(), &task).expect("authorize");
        let payload = run_cluster_array(&state, authorized)
            .await
            .expect("empty delete succeeds without Calvin");
        assert_eq!(
            require_affected_count(&payload).expect("count"),
            0,
            "empty delete must report 0 deleted"
        );

        let trusted = run_trusted_cluster_array(&state, empty_delete_task(None))
            .await
            .expect("trusted empty delete succeeds without Calvin");
        assert_eq!(require_affected_count(&trusted).expect("count"), 0);
    }

    #[tokio::test]
    async fn in_transaction_write_is_rejected() {
        let dir = tempfile::tempdir().expect("tempdir");
        let state = test_state(&dir);
        let put_err = run_trusted_cluster_array(&state, empty_put_task(Some(TxnId::new(9))))
            .await
            .expect_err("in-txn put must be refused");
        assert!(
            matches!(put_err, crate::Error::Internal { .. }),
            "expected Internal error, got {put_err:?}"
        );

        let delete_err = run_trusted_cluster_array(&state, empty_delete_task(Some(TxnId::new(9))))
            .await
            .expect_err("in-txn delete must be refused");
        assert!(
            matches!(delete_err, crate::Error::Internal { .. }),
            "expected Internal error, got {delete_err:?}"
        );
    }
}
