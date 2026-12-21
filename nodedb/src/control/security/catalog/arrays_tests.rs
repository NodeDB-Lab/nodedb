use super::*;
use nodedb_array::types::ArrayId;
use nodedb_types::{DatabaseId, TenantId};

fn catalog() -> SystemCatalog {
    let dir = tempfile::tempdir().unwrap();
    SystemCatalog::open(&dir.path().join("system.redb")).unwrap()
}

fn entry(
    tenant_id: u64,
    database_id: DatabaseId,
    name: &str,
    schema_hash: u64,
) -> ArrayCatalogEntry {
    ArrayCatalogEntry {
        array_id: ArrayId::in_database(TenantId::new(tenant_id), database_id, name),
        name: name.into(),
        schema_msgpack: vec![0x80],
        schema_hash,
        created_at_ms: 1,
        prefix_bits: 8,
        audit_retain_ms: None,
        minimum_audit_retain_ms: None,
        modification_hlc: nodedb_types::Hlc::ZERO,
        incarnation: nodedb_types::Hlc::ZERO,
    }
}

#[test]
fn same_name_is_isolated_across_tenants_and_databases() {
    let catalog = catalog();
    let tenant_one_db_one = entry(1, DatabaseId::new(1), "same", 1);
    let tenant_two_db_one = entry(2, DatabaseId::new(1), "same", 2);
    let tenant_one_db_two = entry(1, DatabaseId::new(2), "same", 3);
    catalog.put_array(&tenant_one_db_one).unwrap();
    catalog.put_array(&tenant_two_db_one).unwrap();
    catalog.put_array(&tenant_one_db_two).unwrap();

    assert_eq!(
        catalog
            .get_array_in_database(TenantId::new(1), DatabaseId::new(1), "same")
            .unwrap(),
        Some(tenant_one_db_one)
    );
    assert_eq!(
        catalog
            .get_array_in_database(TenantId::new(2), DatabaseId::new(1), "same")
            .unwrap(),
        Some(tenant_two_db_one)
    );
    assert_eq!(
        catalog
            .get_array_in_database(TenantId::new(1), DatabaseId::new(2), "same")
            .unwrap(),
        Some(tenant_one_db_two)
    );
}

#[test]
fn a_replacing_put_is_visible_to_both_read_paths() {
    let catalog = catalog();
    catalog
        .put_array(&entry(1, DatabaseId::DEFAULT, "same", 1))
        .unwrap();
    let replacement = entry(1, DatabaseId::DEFAULT, "same", 2);
    catalog.put_array(&replacement).unwrap();

    assert_eq!(
        catalog
            .get_array_in_database(TenantId::new(1), DatabaseId::DEFAULT, "same")
            .unwrap(),
        Some(replacement.clone())
    );
    assert_eq!(catalog.load_all_arrays().unwrap(), vec![replacement]);
}

#[test]
fn delete_is_scoped_to_one_tenant_and_database() {
    let catalog = catalog();
    let kept = entry(2, DatabaseId::DEFAULT, "same", 1);
    catalog.put_array(&kept).unwrap();

    assert!(
        !catalog
            .delete_array_in_database(TenantId::new(1), DatabaseId::DEFAULT, "same")
            .unwrap()
    );
    assert!(
        !catalog
            .delete_array_in_database(TenantId::new(2), DatabaseId::new(7), "same")
            .unwrap()
    );
    assert_eq!(
        catalog
            .get_array_in_database(TenantId::new(2), DatabaseId::DEFAULT, "same")
            .unwrap(),
        Some(kept)
    );
    assert!(
        catalog
            .delete_array_in_database(TenantId::new(2), DatabaseId::DEFAULT, "same")
            .unwrap()
    );
}

/// A MOVE TENANT rekey carries every surrogate binding to the target
/// database and leaves none under the source.
#[test]
fn move_carries_surrogates_to_the_target_database() {
    let catalog = catalog();
    let (from, to) = (DatabaseId::new(3), DatabaseId::new(4));
    catalog.put_array(&entry(1, from, "cells", 1)).unwrap();
    let key = |db| nodedb_types::CollectionKey::from_bare(db, "cells");
    catalog
        .put_surrogate(
            key(from),
            TenantId::new(1),
            b"coord:1",
            nodedb_types::Surrogate::new(9),
        )
        .unwrap();

    assert!(
        catalog
            .move_array_surrogates_in_database(TenantId::new(1), from, to, "cells")
            .unwrap()
    );

    assert!(
        catalog
            .get_array_in_database(TenantId::new(1), from, "cells")
            .unwrap()
            .is_none()
    );
    assert!(
        catalog
            .get_surrogate_for_pk(key(from), TenantId::new(1), b"coord:1")
            .unwrap()
            .is_none()
    );
    assert_eq!(
        catalog
            .get_surrogate_for_pk(key(to), TenantId::new(1), b"coord:1")
            .unwrap(),
        Some(nodedb_types::Surrogate::new(9))
    );
    assert_eq!(
        catalog
            .get_pk_for_surrogate(key(to), TenantId::new(1), nodedb_types::Surrogate::new(9))
            .unwrap(),
        Some(b"coord:1".to_vec())
    );
}

/// A move into a database that already binds keys of the same name merges
/// the moved bindings into it, both directions.
#[test]
fn move_into_a_bound_target_merges_both_directions() {
    let catalog = catalog();
    let (from, to) = (DatabaseId::new(3), DatabaseId::new(4));
    let t1 = TenantId::new(1);
    catalog.put_array(&entry(1, from, "cells", 1)).unwrap();
    let key = |db| nodedb_types::CollectionKey::from_bare(db, "cells");
    let s = nodedb_types::Surrogate::new;
    catalog
        .put_surrogate(key(from), t1, b"moved", s(9))
        .unwrap();
    catalog.put_surrogate(key(to), t1, b"kept", s(4)).unwrap();

    catalog
        .move_array_surrogates_in_database(t1, from, to, "cells")
        .unwrap();

    let mut got = catalog.scan_surrogates_for_collection(key(to), t1).unwrap();
    got.sort();
    assert_eq!(
        got,
        vec![(b"kept".to_vec(), s(4)), (b"moved".to_vec(), s(9))]
    );
    assert_eq!(
        catalog.get_pk_for_surrogate(key(to), t1, s(9)).unwrap(),
        Some(b"moved".to_vec())
    );
    assert!(
        catalog
            .scan_surrogates_for_collection(key(from), t1)
            .unwrap()
            .is_empty()
    );
}
