use super::*;

fn test_event(user: &str, tokens: u64) -> UsageEvent {
    UsageEvent {
        auth_user_id: user.into(),
        org_id: "acme".into(),
        tenant_id: 1,
        collection: "orders".into(),
        engine: "document_schemaless".into(),
        operation: "point_get".into(),
        tokens,
        timestamp_secs: 1700000000,
    }
}

fn test_event_for(user: &str, org: &str, tenant_id: u64, tokens: u64) -> UsageEvent {
    UsageEvent {
        auth_user_id: user.into(),
        org_id: org.into(),
        tenant_id,
        collection: "orders".into(),
        engine: "document_schemaless".into(),
        operation: "point_get".into(),
        tokens,
        timestamp_secs: 1700000000,
    }
}

#[test]
fn ingest_and_query() {
    let store = UsageStore::new(1000);
    store.ingest(vec![test_event("u1", 10), test_event("u2", 20)]);

    assert_eq!(store.count(), 2);
    assert_eq!(store.user_total("u1"), 10);
    assert_eq!(store.user_total("u2"), 20);
    assert_eq!(store.org_total("acme"), 30);
}

#[test]
fn query_with_filter() {
    let store = UsageStore::new(1000);
    store.ingest(vec![test_event("u1", 10), test_event("u2", 20)]);

    let u1_events = store.query(Some("u1"), None, 0);
    assert_eq!(u1_events.len(), 1);
    assert_eq!(u1_events[0].tokens, 10);
}

#[test]
fn ring_buffer_drops_oldest() {
    let store = UsageStore::new(2);
    store.ingest(vec![
        test_event("u1", 1),
        test_event("u2", 2),
        test_event("u3", 3),
    ]);

    assert_eq!(store.count(), 2); // Only last 2 retained.
}

#[test]
fn ring_buffer_retains_newest_and_stays_stable_across_many_inserts() {
    let store = UsageStore::new(3);
    for i in 0..10u64 {
        store.ingest(vec![test_event(&format!("u{i}"), i)]);
        assert!(store.count() <= 3, "ring buffer must never exceed capacity");
    }

    assert_eq!(store.count(), 3);
    let all: Vec<u64> = store
        .query(None, None, 0)
        .into_iter()
        .map(|e| e.tokens)
        .collect();
    // Oldest (0..=6) dropped; newest 3 (7, 8, 9) retained, order preserved.
    assert_eq!(all, vec![7, 8, 9]);
}

#[test]
fn totals_stop_growing_past_bound_and_overflow_is_observable() {
    let store = UsageStore::with_bounds(10_000, 2);

    store.ingest(vec![
        test_event_for("u1", "org1", 1, 10),
        test_event_for("u2", "org2", 2, 10),
    ]);
    assert_eq!(store.dropped_user_entries(), 0);
    assert_eq!(store.dropped_tenant_entries(), 0);

    // A third distinct user/org/tenant exceeds the cap of 2.
    store.ingest(vec![test_event_for("u3", "org3", 3, 10)]);

    assert_eq!(store.dropped_user_entries(), 1);
    assert_eq!(store.dropped_org_entries(), 1);
    assert_eq!(store.dropped_tenant_entries(), 1);
    // The dropped entity's totals were never recorded — not silently
    // fabricated as zero-and-forgotten, genuinely absent.
    assert_eq!(store.user_total("u3"), 0);

    // Existing entries keep updating past the cap being hit.
    store.ingest(vec![test_event_for("u1", "org1", 1, 5)]);
    assert_eq!(store.user_total("u1"), 15);
    assert_eq!(store.dropped_user_entries(), 1); // No new drop for an existing key.
}

#[test]
fn configured_read_operations_classify_as_reads() {
    for op in [
        "point_get",
        "range_scan",
        "document_scan",
        "kv_get",
        "kv_scan",
        "text_search",
        "vector_search",
        "hybrid_search",
        "graph_hop",
        "graph_path",
        "aggregate",
        "timeseries_scan",
        "columnar_scan",
    ] {
        assert!(is_read_operation(op), "{op} must classify as read");
    }
    assert!(!is_read_operation("point_put"));
    assert!(!is_read_operation("batch_insert"));
}
