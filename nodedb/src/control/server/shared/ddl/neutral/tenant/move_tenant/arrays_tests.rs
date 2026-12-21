use super::*;
use nodedb_array::types::ArrayId;

fn catalog() -> (tempfile::TempDir, SystemCatalog) {
    let dir = tempfile::tempdir().expect("tmpdir");
    let catalog = SystemCatalog::open(&dir.path().join("system.redb")).expect("open");
    (dir, catalog)
}

fn array(db: DatabaseId, name: &str) -> ArrayCatalogEntry {
    ArrayCatalogEntry {
        array_id: ArrayId::in_database(TenantId::new(5), db, name),
        name: name.to_string(),
        schema_msgpack: vec![0x90],
        schema_hash: 7,
        created_at_ms: 0,
        prefix_bits: 8,
        audit_retain_ms: Some(60_000),
        minimum_audit_retain_ms: None,
        modification_hlc: Hlc::new(9, 0),
        incarnation: nodedb_types::Hlc::ZERO,
    }
}

/// Each source array becomes a moving delete at the source key followed
/// by a put of the same definition at the target key.
#[test]
fn rekey_deletes_the_source_then_puts_the_target() {
    let (_dir, catalog) = catalog();
    let (src, tgt) = (DatabaseId::new(10), DatabaseId::new(11));
    catalog.put_array(&array(src, "grid")).expect("seed");
    catalog.put_array(&array(tgt, "other")).expect("seed");

    let entries = rekey_entries(&catalog, TenantId::new(77), src, tgt).expect("plan");

    let [
        CatalogEntry::DeleteArray {
            database_id,
            tenant_id,
            name,
            moved_to: Some(moved),
            ..
        },
        CatalogEntry::PutArray(put),
    ] = entries.as_slice()
    else {
        unreachable!("expected one delete and one put, got {entries:?}");
    };
    assert_eq!((*database_id, *tenant_id, name.as_str()), (10, 5, "grid"));
    assert_eq!(
        *moved,
        ArrayMove {
            target_db_id: 11,
            mover_tenant_id: 77,
        }
    );
    assert_eq!(
        put.array_id,
        ArrayId::in_database(TenantId::new(5), tgt, "grid")
    );
    assert_eq!(put.audit_retain_ms, Some(60_000));
    assert_eq!(put.modification_hlc, Hlc::ZERO);
}

#[test]
fn preflight_refuses_an_occupied_target_key() {
    let (_dir, catalog) = catalog();
    let (src, tgt) = (DatabaseId::new(10), DatabaseId::new(11));
    catalog.put_array(&array(src, "grid")).expect("seed");
    preflight(&catalog, src, tgt, "t", "tgt").expect("a free target key passes");

    catalog.put_array(&array(tgt, "grid")).expect("seed");
    assert!(preflight(&catalog, src, tgt, "t", "tgt").is_err());
}

#[test]
fn preflight_refuses_a_target_collection_with_a_source_array_name() {
    let (_dir, catalog) = catalog();
    let (src, tgt) = (DatabaseId::new(10), DatabaseId::new(11));
    catalog.put_array(&array(src, "grid")).expect("seed");
    let mut collection =
        crate::control::security::catalog::StoredCollection::stamped_for_test(5, "grid", "admin");
    for is_active in [true, false] {
        collection.is_active = is_active;
        catalog.put_collection(tgt, &collection).expect("seed");
        assert!(
            preflight(&catalog, src, tgt, "t", "tgt").is_err(),
            "a target collection named like a source array refuses the move \
             (active: {is_active})"
        );
    }
}
