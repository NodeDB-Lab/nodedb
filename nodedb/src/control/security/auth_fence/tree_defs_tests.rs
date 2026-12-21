use super::*;
use crate::types::DatabaseId;

fn def() -> PermissionTreeDef {
    sonic_rs::from_str(
        r#"{"resource_column":"id","graph_index":"tree","permission_table":"grants"}"#,
    )
    .expect("tree def")
}

fn key(collection: &str) -> TreeKey {
    TreeKey::new(DatabaseId::DEFAULT, 1, collection)
}

#[test]
fn queued_changes_apply_in_commit_order() {
    let pending = PendingTreeDefs::default();
    pending.push(TreeDefChange::Register {
        key: key("docs"),
        def: def(),
    });
    pending.push(TreeDefChange::Unregister { key: key("docs") });
    pending.push(TreeDefChange::Register {
        key: key("notes"),
        def: def(),
    });
    assert!(!pending.is_empty());

    let mut cache = PermissionCache::new();
    pending.apply_to(&mut cache);

    assert!(pending.is_empty());
    assert!(cache.get_tree_def(&key("docs")).is_none());
    assert_eq!(cache.get_tree_def(&key("notes")), Some(&def()));
}

/// A tree on a named database's collection registers under that
/// database, never the default one. Boot and the metadata applier both
/// read collections through this path.
#[test]
fn a_named_database_collection_registers_its_tree() {
    let db = DatabaseId::new(7);
    let mut stored = StoredCollection::new(1, "docs", "alice");
    stored.database_id = db;
    stored.is_active = true;
    stored.permission_tree_def = Some(sonic_rs::to_string(&def()).expect("serialize tree def"));
    let change = TreeDefChange::from_collection(&stored).expect("parse tree def");
    assert_eq!(
        change,
        TreeDefChange::Register {
            key: TreeKey::new(db, 1, "docs"),
            def: def(),
        }
    );

    let mut cache = PermissionCache::new();
    change.apply(&mut cache);
    assert!(cache.get_tree_def(&TreeKey::new(db, 1, "docs")).is_some());
    assert!(cache.get_tree_def(&key("docs")).is_none());
}

/// Boot registers the tree of a named database's collection under that
/// database.
#[test]
fn boot_loads_trees_of_every_database() {
    let dir = tempfile::tempdir().expect("tempdir");
    let catalog =
        SystemCatalog::open(&dir.path().join("system.redb")).expect("open system catalog");
    let db = DatabaseId::new(7);
    let json = sonic_rs::to_string(&def()).expect("serialize tree def");
    for (database_id, name) in [(db, "docs"), (DatabaseId::DEFAULT, "notes")] {
        let mut stored = StoredCollection::stamped_for_test(1, name, "alice");
        stored.database_id = database_id;
        stored.is_active = true;
        stored.permission_tree_def = Some(json.clone());
        catalog
            .put_collection(database_id, &stored)
            .expect("put collection");
    }

    let cache = cache_from_catalog(&catalog).expect("load tree defs");

    assert_eq!(
        cache.get_tree_def(&TreeKey::new(db, 1, "docs")),
        Some(&def())
    );
    assert!(cache.get_tree_def(&key("docs")).is_none());
    assert_eq!(cache.get_tree_def(&key("notes")), Some(&def()));
    assert!(cache.get_tree_def(&TreeKey::new(db, 1, "notes")).is_none());
}
