use super::*;

#[test]
fn ceiling_enforcement() {
    let store = CeilingStore::new();
    store.define(TenantCeiling {
        tenant_id: 1,
        max_collections: 10,
        max_storage_bytes: 1024 * 1024 * 1024,
        audit_min_retention_days: 365,
    });

    assert!(store.check_collection_limit(1, 5).is_ok());
    assert!(store.check_collection_limit(1, 10).is_err());
    assert!(store.check_collection_limit(2, 999).is_ok()); // No ceiling for tenant 2.
}

#[test]
fn audit_always_forbidden() {
    assert!(CeilingStore::is_audit_deletion_forbidden());
}

#[test]
fn parse_sizes() {
    assert_eq!(parse_storage_size("1TiB"), Some(1024 * 1024 * 1024 * 1024));
    assert_eq!(parse_storage_size("100GiB"), Some(100 * 1024 * 1024 * 1024));
    assert_eq!(parse_storage_size("500MiB"), Some(500 * 1024 * 1024));
}
