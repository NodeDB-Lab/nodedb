use nodedb_types::Hlc;

use super::*;
use crate::control::security::catalog::StoredCollection;

fn purge_entry(name: &str) -> CatalogEntry {
    CatalogEntry::PurgeCollection {
        database_id: DatabaseId::DEFAULT.as_u64(),
        tenant_id: 1,
        name: name.to_string(),
        target_descriptor_version: 0,
        target_hlc: Hlc::ZERO,
    }
}

#[test]
fn a_purge_of_a_held_row_names_its_incarnation() {
    let catalog = SystemCatalog::open_in_memory().unwrap();
    let stored = StoredCollection::stamped_for_test(1, "orders", "admin");
    catalog
        .put_collection(DatabaseId::DEFAULT, &stored)
        .unwrap();

    let purges = purged_by(&purge_entry("orders"), 42, 7, &catalog).unwrap();
    assert_eq!(purges.len(), 1);
    assert_eq!(purges[0].purge_index, 42);
    assert_eq!(purges[0].name, "orders");
    assert_eq!(purges[0].record.incarnation, stored.incarnation);
    assert_eq!(purges[0].record.purged_at_ms, 7);
}

#[test]
fn a_purge_of_an_absent_row_records_nothing() {
    let catalog = SystemCatalog::open_in_memory().unwrap();
    assert!(
        purged_by(&purge_entry("never"), 42, 7, &catalog)
            .unwrap()
            .is_empty()
    );
}

#[test]
fn a_tenant_move_purges_every_moved_collection_from_the_source() {
    let catalog = SystemCatalog::open_in_memory().unwrap();
    let entry = CatalogEntry::MoveTenantCutover {
        tenant_id: 1,
        source_db_id: 5,
        target_db_id: 6,
        collections: vec![
            StoredCollection::stamped_for_test(1, "a", "admin"),
            StoredCollection::stamped_for_test(1, "b", "admin"),
        ],
    };
    let purges = purged_by(&entry, 9, 7, &catalog).unwrap();
    let names: Vec<_> = purges
        .iter()
        .map(|p| (p.database_id, p.name.as_str()))
        .collect();
    assert_eq!(names, vec![(5, "a"), (5, "b")]);
}

#[test]
fn a_mirror_rebootstrap_collects_purges_from_its_sub_entries() {
    let catalog = SystemCatalog::open_in_memory().unwrap();
    let stored = StoredCollection::stamped_for_test(1, "orders", "admin");
    catalog.put_collection(DatabaseId::new(8), &stored).unwrap();
    let entry = CatalogEntry::RebootstrapMirror {
        database_id: 8,
        entries: vec![CatalogEntry::PurgeCollection {
            database_id: 8,
            tenant_id: 1,
            name: "orders".to_string(),
            target_descriptor_version: 0,
            target_hlc: Hlc::ZERO,
        }],
    };
    let purges = purged_by(&entry, 55, 9, &catalog).unwrap();
    assert_eq!(purges.len(), 1);
    assert_eq!(purges[0].database_id, 8);
    assert_eq!(purges[0].name, "orders");
    assert_eq!(purges[0].purge_index, 55);
}
