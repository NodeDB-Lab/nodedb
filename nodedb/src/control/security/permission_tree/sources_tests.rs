use super::*;
use crate::types::DatabaseId;

fn def() -> PermissionTreeDef {
    sonic_rs::from_str(
        r#"{"resource_column":"id","graph_index":"tree","permission_table":"grants"}"#,
    )
    .expect("tree def")
}

#[test]
fn the_index_names_governed_collections_and_permission_tables() {
    let mut defs = HashMap::new();
    defs.insert(TreeKey::new(DatabaseId::DEFAULT, 1, "docs"), def());
    let index = SourceIndex::default();
    assert!(index.is_empty());
    index.rebuild(&defs);
    assert!(index.is_source_collection("docs"));
    assert!(index.is_source_collection("grants"));
    assert!(!index.is_source_collection("other"));
    let grants_vshard = TreeKey::new(DatabaseId::DEFAULT, 1, "grants")
        .vshard()
        .as_u32();
    assert!(index.is_source_vshard(grants_vshard));
    defs.clear();
    index.rebuild(&defs);
    assert!(index.is_empty());
    assert!(!index.is_source_vshard(grants_vshard));
}

/// A tree in a named database names its sources by their qualified
/// names and their own vShards, never the default database's.
#[test]
fn a_named_database_tree_names_its_own_sources() {
    let db = DatabaseId::new(7);
    let mut defs = HashMap::new();
    defs.insert(TreeKey::new(db, 1, "docs"), def());
    let index = SourceIndex::default();
    index.rebuild(&defs);
    assert!(index.is_source_collection("7/docs"));
    assert!(index.is_source_collection("7/grants"));
    assert!(!index.is_source_collection("docs"));
    assert!(!index.is_source_collection("grants"));
    let vshards = index.source_vshards();
    assert!(vshards.contains(&TreeKey::new(db, 1, "grants").vshard().as_u32()));
    assert!(vshards.contains(&TreeKey::new(db, 1, "docs").vshard().as_u32()));
}

#[test]
fn a_committed_tree_counts_before_the_cache_takes_it() {
    let key = TreeKey::new(DatabaseId::DEFAULT, 1, "docs");
    let index = SourceIndex::default();
    index.note_committed(&key, Some(&def()));
    assert!(index.is_source_collection("grants"));
    assert!(index.is_source_collection("docs"));
    index.note_committed(&key, None);
    assert!(index.is_empty());
}
