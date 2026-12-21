use nodedb_physical::physical_plan::{PhysicalPlan, TimeseriesOp};
use nodedb_physical::physical_task::{PhysicalTask, PostSetOp};

use super::super::super::store::SessionStore;
use crate::types::{DatabaseId, TenantId, VShardId};

fn ingest_task() -> PhysicalTask {
    PhysicalTask {
        tenant_id: TenantId::new(1),
        vshard_id: VShardId::new(0),
        database_id: DatabaseId::DEFAULT,
        plan: PhysicalPlan::Timeseries(TimeseriesOp::Ingest {
            collection: nodedb_types::QualifiedCollection::new(DatabaseId::DEFAULT, "metrics"),
            payload: b"metrics value=1".to_vec(),
            format: "ilp".to_owned(),
            wal_lsn: None,
            surrogates: Vec::new(),
            provenance: None,
            rls_write_check: nodedb_types::RlsWriteCheck::NoPolicyApplies,
            returning: None,
            rls_filters: Vec::new(),
        }),
        post_set_op: PostSetOp::None,
        txn_id: None,
    }
}

/// A staged ingest's preview count is kept against its buffer index
/// until the transaction ends. A preview that rejected nothing keeps no
/// entry.
#[test]
fn a_preview_rejection_is_kept_until_the_transaction_ends() {
    let store = SessionStore::new();
    let addr: std::net::SocketAddr = "127.0.0.1:5311".parse().expect("addr");
    store.ensure_session(addr);
    store.begin(addr).expect("begin");

    assert!(store.buffer_write(addr, ingest_task()));
    store.note_ts_preview_rejected(addr, 0);
    assert!(store.buffer_write(addr, ingest_task()));
    store.note_ts_preview_rejected(addr, 2);
    assert_eq!(
        store.ts_preview_rejected(addr),
        std::collections::BTreeMap::from([(1usize, 2u64)])
    );

    store.rollback(addr).expect("rollback");
    assert!(store.ts_preview_rejected(addr).is_empty());
}

fn dp_marker(
    vshard_id: u32,
    collection: &str,
    lease_scope: Option<std::sync::Arc<crate::control::lease::QueryLeaseScope>>,
) -> super::super::super::state::DpStagedMarker {
    super::super::super::state::DpStagedMarker {
        vshard_id: VShardId::new(vshard_id),
        database_id: DatabaseId::DEFAULT,
        collection: nodedb_types::QualifiedCollection::new(DatabaseId::DEFAULT, collection),
        incarnation_kind: nodedb_cluster::calvin::types::IncarnationKind::Collection,
        sum_targets: Vec::new(),
        adds_storage: true,
        lease_scope,
    }
}

#[tokio::test]
async fn record_dp_staged_tracks_vshards_leases_and_clears_on_commit_and_rollback() {
    use crate::bridge::dispatch::Dispatcher;
    use crate::control::lease::QueryLeaseScope;
    use crate::control::state::SharedState;
    use crate::wal::WalManager;
    use nodedb_cluster::{DescriptorId, DescriptorKind};
    use std::sync::Arc;

    let dir = tempfile::tempdir().expect("tempdir");
    let wal = Arc::new(
        WalManager::open_for_testing(&dir.path().join("dp-staged-buffer.wal")).expect("wal"),
    );
    let (dispatcher, _data_sides) = Dispatcher::new(1, 64);
    let state = SharedState::new(dispatcher, wal).expect("state");

    let desc_a = DescriptorId::new(
        DatabaseId::DEFAULT.as_u64(),
        1,
        DescriptorKind::Collection,
        "orders",
    );
    let desc_b = DescriptorId::new(
        DatabaseId::DEFAULT.as_u64(),
        1,
        DescriptorKind::Collection,
        "items",
    );
    state.lease_refcount.increment(&desc_a, 3);
    state.lease_refcount.increment(&desc_b, 5);
    let scope_a = Arc::new(QueryLeaseScope::new(vec![(desc_a.clone(), 3)], &state).expect("a"));
    let scope_b = Arc::new(QueryLeaseScope::new(vec![(desc_b.clone(), 5)], &state).expect("b"));

    let store = SessionStore::new();
    let addr: std::net::SocketAddr = "127.0.0.1:5312".parse().expect("addr");
    store.ensure_session(addr);

    // Outside a transaction block, recording does nothing.
    assert!(!store.record_dp_staged(addr, dp_marker(4, "orders", Some(Arc::clone(&scope_a)))));
    assert!(store.dp_staged_markers(addr).is_empty());

    store.begin(addr).expect("begin");
    assert!(store.record_dp_staged(addr, dp_marker(4, "orders", Some(Arc::clone(&scope_a)))));
    // Sharing the same scope across markers must deduplicate descriptor versions.
    assert!(store.record_dp_staged(addr, dp_marker(7, "orders", Some(Arc::clone(&scope_a)))));
    assert!(store.record_dp_staged(addr, dp_marker(7, "items", Some(Arc::clone(&scope_b)))));

    let (_txn_id, mut vshards) = store.txn_identity(addr);
    vshards.sort_by_key(|v| v.as_u32());
    assert_eq!(vshards, vec![VShardId::new(4), VShardId::new(7)]);
    assert_eq!(store.dp_staged_markers(addr).len(), 3);
    assert_eq!(
        store.tx_descriptor_versions(addr),
        vec![(desc_a.clone(), 3), (desc_b.clone(), 5)]
    );
    assert_eq!(store.own_lease_hold_count(addr, &desc_a, 3), 1);
    assert!(store.tx_lease_revoked(addr).is_none());

    state.lease_runtime.holders.revoke(&[desc_b]);
    assert!(matches!(
        store.tx_lease_revoked(addr),
        Some(crate::Error::RetryableSchemaChanged { .. })
    ));

    let (tasks, holders) = store.commit(addr);
    assert!(tasks.is_empty());
    assert_eq!(holders.len(), 3);
    assert!(store.dp_staged_markers(addr).is_empty());
    assert!(store.txn_identity(addr).1.is_empty());
    assert!(store.tx_descriptor_versions(addr).is_empty());
    assert!(store.tx_lease_revoked(addr).is_none());
    // Drained lease holders keep the scopes alive until `post_commit` drops them.
    assert_eq!(Arc::strong_count(&scope_a), 3);
    drop(holders);
    assert_eq!(Arc::strong_count(&scope_a), 1);
    assert_eq!(Arc::strong_count(&scope_b), 1);

    // Rollback also clears `tx_dp_staged` and releases its scope holds.
    store.begin(addr).expect("begin 2");
    let scope_c = Arc::new(QueryLeaseScope::empty());
    assert!(store.record_dp_staged(addr, dp_marker(9, "orders", Some(Arc::clone(&scope_c)))));
    assert_eq!(Arc::strong_count(&scope_c), 2);
    store.rollback(addr).expect("rollback");
    assert!(store.dp_staged_markers(addr).is_empty());
    assert!(store.txn_identity(addr).1.is_empty());
    assert_eq!(Arc::strong_count(&scope_c), 1);
}
