use std::sync::Arc;

use nodedb_types::{DatabaseId, TenantId};

use super::*;
use crate::bridge::dispatch::Dispatcher;
use crate::wal::WalManager;

fn totals(rows: &[(u64, u64, u64)]) -> TenantTotals {
    rows.iter()
        .map(|(d, t, b)| ((DatabaseId::new(*d), TenantId::new(*t)), *b))
        .collect()
}

/// The totals reach the store, the database gauge and tenant usage. A
/// tenant in two databases sums both, and one that leaves reads zero.
#[test]
fn totals_reach_the_store_gauges_and_tenant_usage() {
    let dir = tempfile::tempdir().expect("tempdir");
    let wal = Arc::new(WalManager::open_for_testing(&dir.path().join("p.wal")).expect("wal"));
    let (dispatcher, _sides) = Dispatcher::new(1, 64);
    let state = SharedState::new(dispatcher, wal).expect("shared state");
    let (a, b) = (DatabaseId::new(41), DatabaseId::new(42));
    state.database_metrics.ensure_database(a);
    state.database_metrics.ensure_database(b);
    state.database_metrics.set_storage_bytes(b, 99);
    let usage = |t: u64| {
        state
            .tenants
            .lock()
            .expect("tenants")
            .usage(TenantId::new(t))
            .map_or(0, |u| u.storage_bytes)
    };

    publish_cluster_totals(
        &state,
        totals(&[(41, 1, 100), (41, 2, 20), (43, 1, 5)]),
        true,
    );
    assert!(state.cluster_storage_totals.has_total());
    assert_eq!(state.cluster_storage_totals.bytes(a, TenantId::new(2)), 20);
    assert_eq!(state.database_metrics.storage_bytes(a), 120);
    assert_eq!(state.database_metrics.storage_bytes(b), 0);
    assert_eq!(usage(1), 105);
    assert_eq!(usage(2), 20);

    publish_cluster_totals(&state, totals(&[(41, 1, 40)]), false);
    assert_eq!(state.database_metrics.storage_bytes(a), 40);
    assert_eq!(usage(1), 40);
    assert_eq!(usage(2), 0);
}
