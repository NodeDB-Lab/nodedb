use super::*;
use nodedb_types::TenantId;

fn entry(name: &str) -> ArrayCatalogEntry {
    ArrayCatalogEntry {
        array_id: ArrayId::new(TenantId::new(1), name),
        name: name.to_string(),
        schema_msgpack: vec![0x80], // empty msgpack map
        schema_hash: 0xDEAD_BEEF,
        created_at_ms: 1_700_000_000_000,
        prefix_bits: 8,
        audit_retain_ms: None,
        minimum_audit_retain_ms: None,
        modification_hlc: nodedb_types::Hlc::ZERO,
        incarnation: nodedb_types::Hlc::ZERO,
    }
}

#[test]
fn register_lookup_roundtrip() {
    let mut cat = ArrayCatalog::new();
    let e = entry("genomes");
    cat.register(e.clone()).unwrap();

    assert_eq!(cat.lookup_by_id(&e.array_id), Some(e.clone()));
    assert_eq!(cat.all_entries(), vec![e]);
    assert_eq!(cat.len(), 1);
}

#[test]
fn same_name_in_different_databases_is_isolated() {
    let mut cat = ArrayCatalog::new();
    let mut db1 = entry("same");
    db1.array_id = ArrayId::in_database(TenantId::new(1), nodedb_types::DatabaseId::new(1), "same");
    let mut db2 = entry("same");
    db2.array_id = ArrayId::in_database(TenantId::new(1), nodedb_types::DatabaseId::new(2), "same");
    cat.register(db1.clone()).unwrap();
    cat.register(db2.clone()).unwrap();
    assert_eq!(cat.lookup_by_id(&db1.array_id), Some(db1));
    assert_eq!(cat.lookup_by_id(&db2.array_id), Some(db2));
    assert_eq!(cat.len(), 2);
}

#[test]
fn duplicate_name_is_rejected() {
    let mut cat = ArrayCatalog::new();
    cat.register(entry("a")).unwrap();
    let err = cat.register(entry("a")).unwrap_err();
    assert!(err.to_string().contains("already registered"));
}

#[test]
fn unregister_removes_both_sides() {
    let mut cat = ArrayCatalog::new();
    let e = entry("x");
    cat.register(e.clone()).unwrap();
    let removed = cat
        .unregister_in_database(TenantId::new(1), nodedb_types::DatabaseId::DEFAULT, "x")
        .expect("existed");
    assert_eq!(removed.array_id, e.array_id);
    assert!(cat.lookup_by_id(&e.array_id).is_none());
}
