use super::*;

#[test]
fn key_with_accessible_databases_persists_through_stored_roundtrip() {
    let db1 = DatabaseId::new(1);
    let db2 = DatabaseId::new(2);
    let record = ApiKeyRecord {
        key_id: "testkey1".into(),
        secret_hash: vec![0u8; 32],
        username: "alice".into(),
        user_id: 1,
        tenant_id: TenantId::new(1),
        expires_at: 0,
        is_revoked: false,
        created_at: 100,
        scope: vec![],
        accessible_databases: vec![db1, db2],
    };
    let stored = record.to_stored();
    assert_eq!(stored.accessible_databases, vec![1u64, 2u64]);
    let recovered = ApiKeyRecord::from_stored(stored);
    assert_eq!(recovered.accessible_databases, vec![db1, db2]);
}

#[test]
fn inherit_default_uses_empty_accessible_databases() {
    // Empty accessible_databases signals "inherit from owner at bind time"
    let record = ApiKeyRecord {
        key_id: "testkey2".into(),
        secret_hash: vec![0u8; 32],
        username: "bob".into(),
        user_id: 2,
        tenant_id: TenantId::new(1),
        expires_at: 0,
        is_revoked: false,
        created_at: 100,
        scope: vec![],
        accessible_databases: vec![],
    };
    let stored = record.to_stored();
    assert!(stored.accessible_databases.is_empty());
    let recovered = ApiKeyRecord::from_stored(stored);
    assert!(recovered.accessible_databases.is_empty());
}
