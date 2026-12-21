use super::*;

fn db(n: u64) -> DatabaseId {
    DatabaseId::new(n)
}

#[test]
fn ensure_database_is_idempotent() {
    let reg = DatabaseMetricsRegistry::new();
    let a = reg.ensure_database(db(1));
    let b = reg.ensure_database(db(1));
    assert!(Arc::ptr_eq(&a, &b));
}

#[test]
fn record_qps_increments_existing_entry() {
    let reg = DatabaseMetricsRegistry::new();
    reg.ensure_database(db(1));
    reg.record_qps(db(1));
    reg.record_qps(db(1));
    assert_eq!(reg.qps_total(db(1)), 2);
}

#[test]
fn a_tenant_series_counts_each_database_apart() {
    let reg = DatabaseMetricsRegistry::new();
    reg.ensure_database(db(1));
    reg.ensure_database(db(2));
    reg.record_tenant_qps(db(1), 7);
    reg.record_tenant_qps(db(1), 7);
    reg.record_tenant_qps(db(2), 7);
    assert_eq!(reg.tenant_qps_total(db(1), 7), 2);
    assert_eq!(reg.tenant_qps_total(db(2), 7), 1);
    assert_eq!(reg.qps_total(db(1)), 2);

    reg.remove_tenant(7);
    assert_eq!(reg.tenant_qps_total(db(1), 7), 0);
    assert_eq!(reg.qps_total(db(1)), 2);
}

#[test]
fn record_qps_on_unknown_id_creates_nothing() {
    let reg = DatabaseMetricsRegistry::new();
    reg.record_qps(db(9));
    reg.record_error(db(9));
    reg.set_memory_bytes(db(9), 5);
    reg.observe_wal_commit(db(9), 5);
    reg.add_maintenance_lease_secs(db(9), 1.0);
    assert!(reg.get(db(9)).is_none());
    assert!(reg.counters.read().unwrap().is_empty());
}

#[test]
fn remove_database_drops_every_series() {
    let reg = DatabaseMetricsRegistry::new();
    reg.ensure_database(db(1));
    reg.record_qps(db(1));
    reg.set_storage_bytes(db(1), 10);
    reg.remove_database(db(1));
    let names = HashMap::from([(db(1), "a".to_string())]);
    let mut out = String::new();
    reg.render_prometheus(&names, &mut out);
    assert!(!out.contains(r#"database="a""#));
    assert_eq!(reg.storage_bytes(db(1)), 0);
    reg.record_qps(db(1));
    assert!(reg.get(db(1)).is_none());
}

#[test]
fn wal_commit_p99_gauge_reads_back() {
    let reg = DatabaseMetricsRegistry::new();
    reg.ensure_database(db(1));
    assert_eq!(reg.wal_commit_latency_p99_us(db(1)), 0);
    for _ in 0..100 {
        reg.observe_wal_commit(db(1), 400);
    }
    assert_eq!(reg.wal_commit_latency_p99_us(db(1)), 0);
    reg.set_wal_commit_p99_us(db(1), 480);
    assert_eq!(reg.wal_commit_latency_p99_us(db(1)), 480);
    reg.set_wal_commit_p99_us(db(2), 5);
    assert!(reg.get(db(2)).is_none());
}

#[test]
fn storage_limit_round_trips_and_defaults_to_zero() {
    let reg = DatabaseMetricsRegistry::new();
    assert_eq!(reg.storage_limit(db(1)), 0);
    reg.ensure_database(db(1));
    reg.set_storage_limit(db(1), 4096);
    assert_eq!(reg.storage_limit(db(1)), 4096);
}

#[test]
fn maintenance_lease_ignores_non_positive_input() {
    let reg = DatabaseMetricsRegistry::new();
    reg.ensure_database(db(1));
    reg.add_maintenance_lease_secs(db(1), -1.0);
    reg.add_maintenance_lease_secs(db(1), f64::NAN);
    reg.add_maintenance_lease_secs(db(1), 1.5);
    let c = reg.ensure_database(db(1));
    assert_eq!(
        c.maintenance_lease_micros_total.load(Ordering::Relaxed),
        1_500_000
    );
}

#[test]
fn over_quota_detection() {
    let m = DatabaseQuotaMetrics {
        database_id: DatabaseId::DEFAULT,
        database_name: "test".into(),
        qps_total: 0,
        memory_bytes_used: 200,
        memory_bytes_limit: 100,
        storage_bytes_used: 0,
        storage_bytes_limit: 0,
        connections_active: 0,
        connections_limit: 0,
        bridge_queue_depth: 0,
        wal_commit_latency_p99_us: 0,
        maintenance_lease_seconds_used: 0.0,
        maintenance_lease_pct_limit: 25,
    };
    assert!(m.is_over_quota());
}
