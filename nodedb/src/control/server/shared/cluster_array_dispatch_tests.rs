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
