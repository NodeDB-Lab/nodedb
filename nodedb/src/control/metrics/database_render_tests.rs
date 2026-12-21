use super::*;

fn db(n: u64) -> DatabaseId {
    DatabaseId::new(n)
}

#[test]
fn render_resolves_names_and_skips_unknown_ids() {
    let reg = DatabaseMetricsRegistry::new();
    reg.ensure_database(db(1));
    reg.ensure_database(db(2));
    reg.record_qps(db(1));
    reg.record_qps(db(1));
    reg.record_qps(db(2));
    let names = HashMap::from([(db(1), "alpha".to_string())]);
    let mut out = String::new();
    reg.render_prometheus(&names, &mut out);
    assert!(out.contains(r#"nodedb_database_qps_total{database="alpha"} 2"#));
    assert_eq!(out.matches("nodedb_database_qps_total{").count(), 1);
}

#[test]
fn render_follows_rename() {
    let reg = DatabaseMetricsRegistry::new();
    reg.ensure_database(db(1));
    let mut out = String::new();
    reg.render_prometheus(&HashMap::from([(db(1), "new".to_string())]), &mut out);
    assert!(out.contains(r#"database="new""#));
}

#[test]
fn render_emits_lease_seconds_and_wal_p99() {
    let reg = DatabaseMetricsRegistry::new();
    reg.ensure_database(db(1));
    reg.add_maintenance_lease_secs(db(1), 2.5);
    reg.observe_wal_commit(db(1), 90);
    let mut out = String::new();
    reg.render_prometheus(&HashMap::from([(db(1), "a".to_string())]), &mut out);
    assert!(
        out.contains(r#"nodedb_database_maintenance_lease_seconds_total{database="a"} 2.500000"#)
    );
    assert!(out.contains("wall seconds each database held a maintenance lease"));
    assert!(out.contains("nodedb_database_wal_commit_latency_p99_us{database=\"a\"}"));
}

#[test]
fn a_tenant_series_names_the_database_that_admitted_it() {
    let reg = DatabaseMetricsRegistry::new();
    reg.ensure_database(db(1));
    reg.ensure_database(db(2));
    reg.record_tenant_qps(db(1), 7);
    reg.record_tenant_qps(db(2), 7);
    reg.record_tenant_qps(db(2), 7);
    let names = HashMap::from([(db(1), "prod".to_string()), (db(2), "stage".to_string())]);
    let mut out = String::new();
    reg.render_prometheus(&names, &mut out);
    assert!(out.contains(r#"nodedb_tenant_qps_total{tenant_id="7",database="prod"} 1"#));
    assert!(out.contains(r#"nodedb_tenant_qps_total{tenant_id="7",database="stage"} 2"#));
    assert!(!out.contains(r#"database="default""#), "{out}");
}

#[test]
fn render_empty_registry_writes_nothing() {
    let reg = DatabaseMetricsRegistry::new();
    let mut out = String::new();
    reg.render_prometheus(&HashMap::new(), &mut out);
    assert!(out.is_empty());
}
