use super::*;

#[test]
fn pending_renders_per_tenant() {
    let m = PurgeMetrics::new();
    let mut snap = HashMap::new();
    snap.insert(1_u64, 3);
    snap.insert(7_u64, 0);
    m.set_pending_by_tenant(snap);
    let mut out = String::new();
    m.write_prometheus(&mut out);
    assert!(out.contains(r#"nodedb_deactivated_collections_pending_purge{tenant="1"} 3"#));
    assert!(out.contains(r#"nodedb_deactivated_collections_pending_purge{tenant="7"} 0"#));
}

#[test]
fn bytes_reclaimed_accumulates_per_tier() {
    let m = PurgeMetrics::new();
    m.add_bytes_reclaimed(2_u64, "columnar", "l1", 1_000);
    m.add_bytes_reclaimed(2_u64, "columnar", "l1", 500);
    m.add_bytes_reclaimed(2_u64, "columnar", "l2", 9_000);
    let mut out = String::new();
    m.write_prometheus(&mut out);
    assert!(out.contains(
        r#"nodedb_collection_purge_bytes_reclaimed_total{tenant="2",engine="columnar",tier="l1"} 1500"#
    ));
    assert!(out.contains(
        r#"nodedb_collection_purge_bytes_reclaimed_total{tenant="2",engine="columnar",tier="l2"} 9000"#
    ));
}

#[test]
fn l2_queue_gauge_renders() {
    let m = PurgeMetrics::new();
    let mut snap = HashMap::new();
    snap.insert(4_u64, 17);
    m.set_l2_cleanup_queue_depth(snap);
    let mut out = String::new();
    m.write_prometheus(&mut out);
    assert!(out.contains(r#"nodedb_l2_cleanup_queue_depth{tenant="4"} 17"#));
}

#[test]
fn empty_renders_nothing() {
    let m = PurgeMetrics::new();
    let mut out = String::new();
    m.write_prometheus(&mut out);
    assert!(out.is_empty());
}

#[test]
fn duration_histogram_emits() {
    let m = PurgeMetrics::new();
    m.record_purge_duration(1_u64, "document_schemaless", 12_000);
    m.record_purge_duration(1_u64, "document_schemaless", 34_000);
    let mut out = String::new();
    m.write_prometheus(&mut out);
    assert!(out.contains(r#"tenant="1""#));
    assert!(out.contains(r#"engine="document_schemaless""#));
}

// ── Cardinality-cap tests ────────────────────────────────────────────────

#[test]
fn pending_under_cap_emits_all_rows() {
    let m = PurgeMetrics::new();
    // Insert exactly MAX_PROM_TENANTS tenants — all should appear.
    let snap: HashMap<u64, u64> = (0..MAX_PROM_TENANTS as u64).map(|i| (i, i)).collect();
    m.set_pending_by_tenant(snap);
    let mut out = String::new();
    m.write_prometheus(&mut out);
    // Count individual tenant rows (not the overflow bucket).
    let individual = out
        .lines()
        .filter(|l| {
            l.starts_with("nodedb_deactivated_collections_pending_purge")
                && !l.contains(TENANT_OVERFLOW_BUCKET)
                && !l.starts_with('#')
        })
        .count();
    assert_eq!(individual, MAX_PROM_TENANTS);
    assert!(!out.contains(TENANT_OVERFLOW_BUCKET));
}

#[test]
fn pending_over_cap_produces_overflow_row() {
    let m = PurgeMetrics::new();
    // 300 tenants: tenant 0..299 each with value equal to their id + 1
    // so that value sums are predictable.
    let total = 300_u64;
    let snap: HashMap<u64, u64> = (0..total).map(|i| (i, i + 1)).collect();
    m.set_pending_by_tenant(snap);
    let mut out = String::new();
    m.write_prometheus(&mut out);

    // Count individual rows.
    let individual: Vec<&str> = out
        .lines()
        .filter(|l| {
            l.starts_with("nodedb_deactivated_collections_pending_purge")
                && !l.contains(TENANT_OVERFLOW_BUCKET)
                && !l.starts_with('#')
        })
        .collect();
    assert_eq!(
        individual.len(),
        MAX_PROM_TENANTS,
        "expected 256 individual rows"
    );

    // Overflow row must exist.
    let overflow_line = out
        .lines()
        .find(|l| {
            l.starts_with("nodedb_deactivated_collections_pending_purge")
                && l.contains(TENANT_OVERFLOW_BUCKET)
        })
        .expect("overflow row missing");

    // The top 256 tenants by descending value are tenants 44..299 (values 45..300).
    // The 44 dropped tenants are 0..43 (values 1..44). Their sum = 44*45/2 = 990.
    let expected_overflow: u64 = (1..=44).sum();
    assert!(
        overflow_line.ends_with(&format!(" {expected_overflow}")),
        "overflow value wrong: {overflow_line}"
    );
}

#[test]
fn overflow_value_equals_sum_of_dropped_tenants() {
    // Verify via cap_simple_tenant_map directly with known data.
    // 10 tenants, cap = 3 for this logic check (we test the real cap
    // via the PurgeMetrics path above; here we check the arithmetic).
    // We can't change MAX_PROM_TENANTS, but we can pick 300 tenants
    // with known values and check the overflow value matches exactly.
    let total: u64 = 300;
    let map: HashMap<u64, u64> = (0..total).map(|i| (i, i + 1)).collect();
    let rows = cap_simple_tenant_map(&map);

    // Exactly 256 individual + 1 overflow.
    assert_eq!(rows.len(), MAX_PROM_TENANTS + 1);

    let overflow_row = rows
        .iter()
        .find(|(label, _)| label == TENANT_OVERFLOW_BUCKET)
        .expect("no overflow row");

    // Top 256 tenants by value are tenants 43..299 (values 44..300).
    // Dropped: tenants 0..43 with values 1..44. Sum = 44*45/2 = 990.
    let expected: u64 = (1..=44).sum();
    assert_eq!(overflow_row.1, expected);
}
