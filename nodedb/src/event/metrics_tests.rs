use super::*;

#[test]
fn core_metrics_basics() {
    let m = CoreMetrics::new();
    m.record_emit();
    m.record_emit();
    m.record_process(100, 1);
    m.record_process(200, 2);
    m.record_drop(3);

    assert_eq!(m.events_emitted.load(Ordering::Relaxed), 2);
    assert_eq!(m.events_processed.load(Ordering::Relaxed), 2);
    assert_eq!(m.events_dropped.load(Ordering::Relaxed), 3);
    assert_eq!(m.last_processed_lsn.load(Ordering::Relaxed), 200);
    assert_eq!(m.last_sequence.load(Ordering::Relaxed), 2);
}

#[test]
fn per_tenant_tracking() {
    let m = CoreMetrics::new();
    m.record_process_for_tenant(10, 1, 1);
    m.record_process_for_tenant(20, 2, 1);
    m.record_process_for_tenant(30, 3, 2);

    let counts = m.tenant_event_counts();
    assert_eq!(counts.get(&1), Some(&2));
    assert_eq!(counts.get(&2), Some(&1));
    assert_eq!(counts.get(&99), None);

    // Global counter should also reflect all 3 events.
    assert_eq!(m.events_processed.load(Ordering::Relaxed), 3);
}

#[test]
fn tenant_tracking_bounded() {
    let m = CoreMetrics::new();
    // Fill up the tenant map to MAX_TRACKED_TENANTS.
    for i in 0..MAX_TRACKED_TENANTS as u64 {
        m.record_process_for_tenant(i, i, i);
    }
    let counts = m.tenant_event_counts();
    assert_eq!(counts.len(), MAX_TRACKED_TENANTS);

    // One more tenant should be silently skipped.
    m.record_process_for_tenant(9999, 9999, MAX_TRACKED_TENANTS as u64 + 1);
    let counts = m.tenant_event_counts();
    assert_eq!(counts.len(), MAX_TRACKED_TENANTS);
    // But global counter still incremented.
    assert_eq!(
        m.events_processed.load(Ordering::Relaxed),
        MAX_TRACKED_TENANTS as u64 + 1
    );
}

#[test]
fn aggregate_from_cores() {
    let c0 = std::sync::Arc::new(CoreMetrics::new());
    let c1 = std::sync::Arc::new(CoreMetrics::new());
    c0.record_emit();
    c0.record_process_for_tenant(10, 1, 1);
    c1.record_emit();
    c1.record_emit();
    c1.record_process_for_tenant(20, 1, 1);
    c1.record_process_for_tenant(30, 2, 2);
    c1.record_drop(5);

    let agg = AggregateMetrics::from_cores(&[c0, c1]);
    assert_eq!(agg.total_emitted, 3);
    assert_eq!(agg.total_processed, 3);
    assert_eq!(agg.total_dropped, 5);

    // Per-tenant aggregation across cores.
    assert_eq!(agg.tenant_events.get(&1), Some(&2)); // 1 from c0 + 1 from c1
    assert_eq!(agg.tenant_events.get(&2), Some(&1)); // 1 from c1
}

#[test]
fn tenant_id_above_u32_max_tracked() {
    let big_tid: u64 = u32::MAX as u64 + 1; // 4_294_967_296
    let m = CoreMetrics::new();
    m.record_process_for_tenant(1, 1, big_tid);
    m.record_process_for_tenant(2, 2, big_tid);

    let counts = m.tenant_event_counts();
    assert_eq!(
        counts.get(&big_tid),
        Some(&2),
        "tenant_id above u32::MAX must be tracked correctly"
    );
}
