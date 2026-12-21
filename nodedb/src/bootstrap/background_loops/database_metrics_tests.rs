use super::*;
use crate::bridge::dispatch::Dispatcher;
use crate::wal::WalManager;
use nodedb_mem::EngineId;
use nodedb_types::TenantId;

fn make_state() -> (Arc<SharedState>, tempfile::TempDir) {
    let dir = tempfile::tempdir().expect("tmpdir");
    let wal = Arc::new(WalManager::open_for_testing(&dir.path().join("test.wal")).expect("wal"));
    let (dispatcher, _data_sides) = Dispatcher::new(1, 64);
    let shared = SharedState::new(dispatcher, wal).expect("shared state");
    (shared, dir)
}

fn hold_lease(shared: &SharedState, db: DatabaseId) {
    let lease = shared
        .maintenance_budget
        .try_acquire(db, 0.0)
        .expect("lease");
    std::thread::sleep(Duration::from_millis(5));
    drop(lease);
}

#[test]
fn sample_once_publishes_gauges_and_lease_deltas() {
    let (shared, _dir) = make_state();
    let (a, b) = (DatabaseId::new(21), DatabaseId::new(22));
    shared.database_metrics.ensure_database(a);
    shared.database_metrics.ensure_database(b);
    let _ma = shared
        .governor
        .try_reserve(a, TenantId::new(1), EngineId::Vector, 4096)
        .expect("reserve a");
    let _mb = shared
        .governor
        .try_reserve(b, TenantId::new(1), EngineId::Vector, 1024)
        .expect("reserve b");
    let _conn = shared.connection_tracker.track_native(a);
    shared.database_metrics.set_bridge_queue_depth(b, 9);
    hold_lease(&shared, a);

    let mut prev = SamplerState::default();
    sample_once(&shared, &mut prev).expect("first sample");
    let reg = &shared.database_metrics;
    assert_eq!(reg.memory_bytes(a), 4096);
    assert_eq!(reg.memory_bytes(b), 1024);
    let counters_a = reg.get(a).expect("entry a");
    let counters_b = reg.get(b).expect("entry b");
    let load = |v: &std::sync::atomic::AtomicU64| v.load(std::sync::atomic::Ordering::Relaxed);
    assert_eq!(load(&counters_a.connections), 1);
    assert_eq!(load(&counters_b.connections), 0);
    assert_eq!(load(&counters_b.bridge_queue_depth), 0);
    let first = load(&counters_a.maintenance_lease_micros_total);
    assert!(first > 0);
    assert_eq!(load(&counters_b.maintenance_lease_micros_total), 0);

    // The WAL p99 covers only the window since the previous sample.
    for _ in 0..100 {
        reg.observe_wal_commit(a, 800_000);
    }
    sample_once(&shared, &mut prev).expect("slow window");
    assert!(reg.wal_commit_latency_p99_us(a) > 500_000);
    for _ in 0..100 {
        reg.observe_wal_commit(a, 40);
    }
    sample_once(&shared, &mut prev).expect("fast window");
    assert!(reg.wal_commit_latency_p99_us(a) <= 50);
    sample_once(&shared, &mut prev).expect("empty window");
    assert_eq!(reg.wal_commit_latency_p99_us(a), 0);
    let after_wal = load(&counters_a.maintenance_lease_micros_total);
    assert_eq!(after_wal, first);

    // An unchanged counter adds nothing. A new lease adds only its delta.
    sample_once(&shared, &mut prev).expect("second sample");
    assert_eq!(load(&counters_a.maintenance_lease_micros_total), first);
    hold_lease(&shared, a);
    sample_once(&shared, &mut prev).expect("third sample");
    let third = load(&counters_a.maintenance_lease_micros_total);
    assert!(third > first);

    // A cleared counter restarts from its new value.
    shared.maintenance_budget.clear_database(a);
    hold_lease(&shared, a);
    sample_once(&shared, &mut prev).expect("fourth sample");
    assert!(load(&counters_a.maintenance_lease_micros_total) > third);
}

#[test]
fn relation_counts_scan_only_when_the_catalog_or_the_database_set_moved() {
    let (shared, _dir) = make_state();
    let db = DatabaseId::new(41);
    let catalog = shared.credentials.catalog();
    shared.database_metrics.ensure_database(db);
    let mut prev = SamplerState::default();
    let ids = |shared: &SharedState| shared.database_metrics.database_ids();

    assert!(publish_relation_counts(&shared, &ids(&shared), &mut prev).expect("first"));
    assert!(!publish_relation_counts(&shared, &ids(&shared), &mut prev).expect("unchanged"));

    let stored =
        crate::control::security::catalog::StoredCollection::stamped_for_test(7, "c", "admin");
    catalog.put_collection(db, &stored).expect("put");
    assert!(publish_relation_counts(&shared, &ids(&shared), &mut prev).expect("moved"));
    let counters = shared.database_metrics.get(db).expect("entry");
    let load = |v: &std::sync::atomic::AtomicU64| v.load(std::sync::atomic::Ordering::Relaxed);
    assert_eq!(load(&counters.collections), 1);
    assert_eq!(load(&counters.tenants), 1);
    assert!(!publish_relation_counts(&shared, &ids(&shared), &mut prev).expect("unchanged"));

    catalog.delete_collection(db, 7, "c").expect("delete");
    assert!(publish_relation_counts(&shared, &ids(&shared), &mut prev).expect("deleted"));
    assert_eq!(load(&counters.collections), 0);

    // A database added since the last scan draws a scan with no catalog write.
    shared.database_metrics.ensure_database(DatabaseId::new(42));
    assert!(publish_relation_counts(&shared, &ids(&shared), &mut prev).expect("new database"));
}

#[test]
fn sample_once_zeroes_gauges_of_databases_without_usage() {
    let (shared, _dir) = make_state();
    let db = DatabaseId::new(31);
    shared.database_metrics.ensure_database(db);
    shared.database_metrics.set_memory_bytes(db, 77);
    let mut prev = SamplerState::default();
    sample_once(&shared, &mut prev).expect("sample");
    assert_eq!(shared.database_metrics.memory_bytes(db), 0);
    assert!(shared.database_metrics.get(db).is_some());
}
