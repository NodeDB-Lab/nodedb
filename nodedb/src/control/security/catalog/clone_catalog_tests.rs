use super::*;

fn open_catalog() -> (tempfile::TempDir, SystemCatalog) {
    let dir = tempfile::tempdir().unwrap();
    let cat = SystemCatalog::open(&dir.path().join("system.redb")).unwrap();
    (dir, cat)
}

fn db(n: u64) -> DatabaseId {
    DatabaseId::new(n)
}

#[test]
fn copyup_roundtrip() {
    let (_dir, cat) = open_catalog();
    cat.put_clone_copyup("db1:0:users", 42, 99).unwrap();
    assert_eq!(cat.get_clone_copyup("db1:0:users", 42).unwrap(), Some(99));
    assert_eq!(cat.get_clone_copyup("db1:0:users", 43).unwrap(), None);
}

#[test]
fn copyup_delete() {
    let (_dir, cat) = open_catalog();
    cat.put_clone_copyup("db1:0:users", 1, 10).unwrap();
    cat.delete_clone_copyup("db1:0:users", 1).unwrap();
    assert_eq!(cat.get_clone_copyup("db1:0:users", 1).unwrap(), None);
}

#[test]
fn copyup_delete_all_for_collection() {
    let (_dir, cat) = open_catalog();
    cat.put_clone_copyup("db1:0:users", 1, 10).unwrap();
    cat.put_clone_copyup("db1:0:users", 2, 11).unwrap();
    cat.put_clone_copyup("db1:0:posts", 5, 50).unwrap();
    let removed = cat
        .delete_all_clone_copyups_for_collection("db1:0:users")
        .unwrap();
    assert_eq!(removed, 2);
    assert_eq!(cat.get_clone_copyup("db1:0:users", 1).unwrap(), None);
    assert_eq!(cat.get_clone_copyup("db1:0:posts", 5).unwrap(), Some(50));
}

#[test]
fn copyup_list_is_scoped_to_one_collection() {
    let (_dir, cat) = open_catalog();
    cat.put_clone_copyup("db1:0:users", 1, 10).unwrap();
    cat.put_clone_copyup("db1:0:users", 2, 11).unwrap();
    cat.put_clone_copyup("db1:0:posts", 5, 50).unwrap();
    let set = cat.list_clone_copyups("db1:0:users").unwrap();
    assert_eq!(set.len(), 2);
    assert!(set.contains(&1));
    assert!(set.contains(&2));
    assert!(!set.contains(&5));
    assert!(cat.list_clone_copyups("db1:0:absent").unwrap().is_empty());
}

#[test]
fn tombstone_roundtrip() {
    let (_dir, cat) = open_catalog();
    assert!(!cat.is_clone_tombstoned("db1:0:users", 7).unwrap());
    cat.put_clone_tombstone("db1:0:users", 7).unwrap();
    assert!(cat.is_clone_tombstoned("db1:0:users", 7).unwrap());
    assert!(!cat.is_clone_tombstoned("db1:0:users", 8).unwrap());
}

#[test]
fn tombstone_delete_all_for_collection() {
    let (_dir, cat) = open_catalog();
    cat.put_clone_tombstone("db1:0:users", 1).unwrap();
    cat.put_clone_tombstone("db1:0:users", 2).unwrap();
    cat.put_clone_tombstone("db1:0:posts", 9).unwrap();
    let removed = cat
        .delete_all_clone_tombstones_for_collection("db1:0:users")
        .unwrap();
    assert_eq!(removed, 2);
    assert!(!cat.is_clone_tombstoned("db1:0:users", 1).unwrap());
    assert!(cat.is_clone_tombstoned("db1:0:posts", 9).unwrap());
}

#[test]
fn lineage_empty_by_default() {
    let (_dir, cat) = open_catalog();
    assert!(cat.get_clone_children(db(1)).unwrap().is_empty());
}

#[test]
fn lineage_add_and_remove() {
    let (_dir, cat) = open_catalog();
    cat.add_clone_child(db(1), db(2)).unwrap();
    cat.add_clone_child(db(1), db(3)).unwrap();
    let children = cat.get_clone_children(db(1)).unwrap();
    assert!(children.contains(&db(2)));
    assert!(children.contains(&db(3)));

    cat.remove_clone_child(db(1), db(2)).unwrap();
    let children = cat.get_clone_children(db(1)).unwrap();
    assert!(!children.contains(&db(2)));
    assert!(children.contains(&db(3)));
}

#[test]
fn lineage_add_idempotent() {
    let (_dir, cat) = open_catalog();
    cat.add_clone_child(db(1), db(2)).unwrap();
    cat.add_clone_child(db(1), db(2)).unwrap();
    assert_eq!(cat.get_clone_children(db(1)).unwrap().len(), 1);
}

#[test]
fn lineage_remove_last_cleans_up() {
    let (_dir, cat) = open_catalog();
    cat.add_clone_child(db(1), db(2)).unwrap();
    cat.remove_clone_child(db(1), db(2)).unwrap();
    assert!(cat.get_clone_children(db(1)).unwrap().is_empty());
    // Idempotent — removing absent child is fine.
    cat.remove_clone_child(db(1), db(2)).unwrap();
}

/// A dropped child keeps its edge but leaves the live listing.
#[test]
fn live_children_skip_a_dropped_child() {
    use crate::control::security::catalog::database_types::{DatabaseDescriptor, DatabaseStatus};

    let (_dir, cat) = open_catalog();
    for child in [db(2), db(3)] {
        cat.put_database(&DatabaseDescriptor {
            id: child,
            name: format!("child_{}", child.as_u64()),
            status: DatabaseStatus::Active,
            created_at_lsn: 0,
            quota_ref: 0,
            parent_clone: None,
            mirror_origin: None,
            audit_dml: nodedb_types::AuditDmlMode::None,
            idle_session_timeout_secs: 0,
        })
        .unwrap();
        cat.add_clone_child(db(1), child).unwrap();
    }
    cat.delete_database(db(2)).unwrap();

    assert_eq!(cat.get_clone_children(db(1)).unwrap(), vec![db(2), db(3)]);
    assert_eq!(cat.get_live_clone_children(db(1)).unwrap(), vec![db(3)]);
}
