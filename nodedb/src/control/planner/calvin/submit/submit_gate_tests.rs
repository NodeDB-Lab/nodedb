use std::sync::Arc;

use nodedb_physical::physical_plan::{KvOp, PhysicalPlan};
use nodedb_physical::physical_task::{PhysicalTask, PostSetOp};
use nodedb_types::{QualifiedCollection, Surrogate};

use crate::bridge::dispatch::Dispatcher;
use crate::control::planner::calvin::build_single_vshard_tx_class;
use crate::types::{DatabaseId, TenantId};
use crate::wal::WalManager;

use super::super::{submit_calvin_routed, submit_calvin_routed_assign};
use super::*;

const DATABASE: DatabaseId = DatabaseId::new(1100);
const TENANT: TenantId = TenantId::new(1);

fn state() -> (Arc<SharedState>, tempfile::TempDir) {
    let directory = tempfile::tempdir().expect("temporary WAL directory");
    let wal = Arc::new(
        WalManager::open_for_testing(&directory.path().join("submit-gate.wal")).expect("test WAL"),
    );
    let (dispatcher, _data_sides) = Dispatcher::new(1, 64);
    let state = SharedState::new(dispatcher, wal).expect("shared state");
    (state, directory)
}

fn tx_class() -> TxClass {
    let task = PhysicalTask {
        tenant_id: TENANT,
        database_id: DATABASE,
        vshard_id: nodedb_types::CollectionKey::from_bare(DATABASE, "cache").vshard(),
        plan: PhysicalPlan::Kv(KvOp::Put {
            declared_columns: nodedb_physical::physical_plan::KvDeclaredColumns::none(),
            collection: QualifiedCollection::new(DATABASE, "cache"),
            key: b"k".to_vec(),
            value: b"v".to_vec(),
            ttl_ms: 0,
            surrogate: Surrogate::new(1),
            rls_write_check: nodedb_types::RlsWriteCheck::NoPolicyApplies,
            returning: None,
            rls_filters: Vec::new(),
            provenance: None,
        }),
        post_set_op: PostSetOp::None,
        txn_id: None,
    };
    build_single_vshard_tx_class(&[task], TENANT, &[]).expect("tx class")
}

fn over_quota(state: &SharedState) {
    state.database_metrics.ensure_database(DATABASE);
    state.database_metrics.set_storage_limit(DATABASE, 100);
    state
        .cluster_storage_totals
        .publish([((DATABASE, TENANT), 100)].into_iter().collect(), true);
}

#[tokio::test]
async fn the_awaited_submit_refuses_a_mirror() {
    let (state, _directory) = state();
    state
        .mirror
        .fence
        .mark_read_only_for_test(DATABASE, "mirror_db");
    let result = submit_calvin_routed(&state, tx_class()).await;
    assert!(matches!(result, Err(crate::Error::MirrorReadOnly { .. })));
}

#[tokio::test]
async fn the_ollp_submit_refuses_a_mirror() {
    let (state, _directory) = state();
    state
        .mirror
        .fence
        .mark_read_only_for_test(DATABASE, "mirror_db");
    let result = submit_calvin_routed_assign(&state, tx_class()).await;
    assert!(matches!(result, Err(crate::Error::MirrorReadOnly { .. })));
}

#[tokio::test]
async fn the_ollp_submit_refuses_a_full_database() {
    let (state, _directory) = state();
    over_quota(&state);
    let result = submit_calvin_routed_assign(&state, tx_class()).await;
    assert!(matches!(
        result,
        Err(crate::Error::StorageQuotaExceeded { .. })
    ));
}

#[tokio::test]
async fn both_calvin_submits_refuse_a_read_only_wal() {
    let (state, _directory) = state();
    state.wal.trip_read_only_for_testing("device full");
    assert!(matches!(
        submit_calvin_routed(&state, tx_class()).await,
        Err(crate::Error::WalReadOnly { .. })
    ));
    assert!(matches!(
        submit_calvin_routed_assign(&state, tx_class()).await,
        Err(crate::Error::WalReadOnly { .. })
    ));
}
