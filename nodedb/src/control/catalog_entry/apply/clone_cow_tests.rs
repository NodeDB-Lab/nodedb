use nodedb_types::{CloneOrigin, CloneStatus, Lsn};

use super::*;
use crate::control::security::catalog::StoredCollection;

fn open_catalog() -> (tempfile::TempDir, SystemCatalog) {
    let dir = tempfile::tempdir().unwrap();
    let catalog = SystemCatalog::open(&dir.path().join("system.redb")).unwrap();
    (dir, catalog)
}

fn clone_collection(db: DatabaseId) -> StoredCollection {
    let mut coll = StoredCollection::stamped_for_test(1, "orders", "admin");
    coll.database_id = db;
    coll.cloned_from = Some(CloneOrigin {
        source_database: DatabaseId::new(1024),
        source_collection: "orders".into(),
        as_of_lsn: Lsn::new(1),
        clone_created_at: Lsn::new(2),
        kv_surrogate_ceiling: None,
    });
    coll
}

/// Rows land while the collection is a clone, twice without change, and
/// never once it is materialized.
#[test]
fn writes_only_while_the_collection_is_a_clone() {
    let (_dir, catalog) = open_catalog();
    let db = DatabaseId::new(1030);
    let mut coll = clone_collection(db);
    catalog.put_collection(db, &coll).unwrap();
    let target = CloneTarget {
        database_id: db.as_u64(),
        tenant_id: 1,
        collection: "orders",
    };
    let key = db_qualified(db, "orders");

    for _ in 0..2 {
        put_tombstone(target, 7, &catalog).unwrap();
        put_kv_tombstone(target, "k1", &catalog).unwrap();
        put_copyup(target, 9, 90, &catalog).unwrap();
    }
    assert!(catalog.is_clone_tombstoned(&key, 7).unwrap());
    assert!(
        catalog
            .list_kv_clone_tombstones(&key)
            .unwrap()
            .contains("k1")
    );
    assert!(catalog.get_clone_copyup(&key, 9).unwrap().is_some());

    coll.cloned_from = None;
    coll.clone_status = CloneStatus::Materialized;
    catalog.put_collection(db, &coll).unwrap();
    put_tombstone(target, 8, &catalog).unwrap();
    assert!(!catalog.is_clone_tombstoned(&key, 8).unwrap());
}
