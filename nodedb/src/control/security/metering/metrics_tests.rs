use super::*;

#[test]
fn renders_zero_drops_when_under_capacity() {
    let usage_store = UsageStore::with_bounds(1000, 100);
    let quota_manager = QuotaManager::with_bounds(100);

    let mut out = String::new();
    render_prometheus(&usage_store, &quota_manager, &mut out);

    assert!(out.contains("map=\"usage_store_users\"} 0"));
    assert!(out.contains("map=\"usage_store_orgs\"} 0"));
    assert!(out.contains("map=\"usage_store_tenants\"} 0"));
    assert!(out.contains("map=\"quota_manager_grantees\"} 0"));
    assert!(out.contains("nodedb_metering_tracked_scopes_max{map=\"usage_store\"} 100"));
    assert!(out.contains("nodedb_metering_tracked_scopes_max{map=\"quota_manager\"} 100"));
}

#[test]
fn surfaces_dropped_entries_reachable_through_the_prometheus_surface() {
    let usage_store = UsageStore::with_bounds(1000, 1);
    usage_store.ingest(vec![super::super::counter::UsageEvent {
        auth_user_id: "u1".into(),
        org_id: "org1".into(),
        tenant_id: 1,
        collection: "orders".into(),
        engine: "document_schemaless".into(),
        operation: "point_get".into(),
        access: super::super::access::UsageAccess::Read,
        tokens: 1,
        timestamp_secs: 0,
    }]);
    // A second distinct user exceeds the cap of 1.
    usage_store.ingest(vec![super::super::counter::UsageEvent {
        auth_user_id: "u2".into(),
        org_id: "org2".into(),
        tenant_id: 2,
        collection: "orders".into(),
        engine: "document_schemaless".into(),
        operation: "point_get".into(),
        access: super::super::access::UsageAccess::Read,
        tokens: 1,
        timestamp_secs: 0,
    }]);

    let quota_manager = QuotaManager::with_bounds(1);
    quota_manager.record_usage("free", "g1", 1, 0);
    quota_manager.record_usage("free", "g2", 1, 0); // Refused, cap of 1.

    let mut out = String::new();
    render_prometheus(&usage_store, &quota_manager, &mut out);

    assert!(out.contains("map=\"usage_store_users\"} 1"));
    assert!(out.contains("map=\"usage_store_orgs\"} 1"));
    assert!(out.contains("map=\"usage_store_tenants\"} 1"));
    assert!(out.contains("map=\"quota_manager_grantees\"} 1"));
}
