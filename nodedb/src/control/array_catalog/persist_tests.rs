use super::*;
use crate::control::security::catalog::SystemCatalog;
use nodedb_array::types::ArrayId;
use nodedb_types::TenantId;
use tempfile::TempDir;

fn entry(name: &str) -> ArrayCatalogEntry {
    ArrayCatalogEntry {
        array_id: ArrayId::new(TenantId::new(7), name),
        name: name.to_string(),
        schema_msgpack: vec![0x80],
        schema_hash: 0xCAFE_F00D,
        created_at_ms: 1_700_000_000_000,
        prefix_bits: 8,
        audit_retain_ms: None,
        minimum_audit_retain_ms: None,
        modification_hlc: nodedb_types::Hlc::ZERO,
        incarnation: nodedb_types::Hlc::ZERO,
    }
}

#[test]
fn same_tenant_same_name_in_two_databases_survives_catalog_roundtrip() {
    let dir = TempDir::new().unwrap();
    let cat = SystemCatalog::open(&dir.path().join("system.redb")).unwrap();
    let mut db1 = entry("same");
    db1.array_id = ArrayId::in_database(TenantId::new(7), nodedb_types::DatabaseId::new(1), "same");
    let mut db2 = entry("same");
    db2.array_id = ArrayId::in_database(TenantId::new(7), nodedb_types::DatabaseId::new(2), "same");
    persist(&cat, &db1).unwrap();
    persist(&cat, &db2).unwrap();
    assert_eq!(
        cat.get_array_in_database(TenantId::new(7), nodedb_types::DatabaseId::new(1), "same")
            .unwrap(),
        Some(db1.clone())
    );
    assert_eq!(
        cat.get_array_in_database(TenantId::new(7), nodedb_types::DatabaseId::new(2), "same")
            .unwrap(),
        Some(db2.clone())
    );
    remove(&cat, &db1.array_id).unwrap();
    assert!(
        cat.get_array_in_database(TenantId::new(7), nodedb_types::DatabaseId::new(1), "same")
            .unwrap()
            .is_none()
    );
    assert_eq!(
        cat.get_array_in_database(TenantId::new(7), nodedb_types::DatabaseId::new(2), "same")
            .unwrap(),
        Some(db2)
    );
}

#[test]
fn persist_then_load_roundtrip() {
    let dir = TempDir::new().unwrap();
    let cat = SystemCatalog::open(&dir.path().join("system.redb")).unwrap();

    persist(&cat, &entry("a")).unwrap();
    persist(&cat, &entry("b")).unwrap();

    let reg = load_all(&cat).unwrap();
    assert_eq!(reg.len(), 2);
    assert_eq!(reg.lookup_by_id(&entry("a").array_id), Some(entry("a")));
    assert_eq!(reg.lookup_by_id(&entry("b").array_id), Some(entry("b")));

    remove(&cat, &entry("a").array_id).unwrap();
    let reg = load_all(&cat).unwrap();
    assert_eq!(reg.len(), 1);
    assert!(reg.lookup_by_id(&entry("a").array_id).is_none());
    assert!(reg.lookup_by_id(&entry("b").array_id).is_some());
}

#[test]
fn drop_finalization_removes_array_and_surrogate_bindings_together() {
    let dir = TempDir::new().unwrap();
    let cat = SystemCatalog::open(&dir.path().join("system.redb")).unwrap();
    let array = entry("cells");
    persist(&cat, &array).unwrap();
    cat.put_surrogate(
        nodedb_types::CollectionKey::from_bare(array.array_id.database_id, &array.name),
        array.array_id.tenant_id,
        b"coord:1",
        nodedb_types::Surrogate::new(42),
    )
    .unwrap();

    // Before successful Data-Plane DROP, the deferred finalizer leaves
    // both durable sides present, so a failed broadcast needs no mapping
    // reconstruction.
    assert!(
        cat.get_array_in_database(
            array.array_id.tenant_id,
            array.array_id.database_id,
            &array.name
        )
        .unwrap()
        .is_some()
    );
    assert_eq!(
        cat.get_surrogate_for_pk(
            nodedb_types::CollectionKey::from_bare(array.array_id.database_id, &array.name),
            array.array_id.tenant_id,
            b"coord:1"
        )
        .unwrap(),
        Some(nodedb_types::Surrogate::new(42))
    );

    remove_with_surrogates(&cat, &array.array_id).unwrap();
    assert!(
        cat.get_array_in_database(
            array.array_id.tenant_id,
            array.array_id.database_id,
            &array.name
        )
        .unwrap()
        .is_none()
    );
    assert!(
        cat.get_surrogate_for_pk(
            nodedb_types::CollectionKey::from_bare(array.array_id.database_id, &array.name),
            array.array_id.tenant_id,
            b"coord:1"
        )
        .unwrap()
        .is_none()
    );
}
