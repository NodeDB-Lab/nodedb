use super::*;

#[test]
fn a_tree_is_collected_in_path_order_with_relative_paths() {
    let dir = tempfile::tempdir().unwrap();
    let root = Path::new("kv-ckpt/core-0");
    std::fs::create_dir_all(dir.path().join(root).join("gen-1")).unwrap();
    std::fs::write(dir.path().join(root).join("MANIFEST"), b"m").unwrap();
    std::fs::write(dir.path().join(root).join("gen-1/a.ckpt"), b"a").unwrap();

    let mut out = Vec::new();
    collect_tree(dir.path(), root, SnapshotComponent::Kv, &mut out).unwrap();
    let paths: Vec<_> = out.iter().map(|f| f.path.as_str()).collect();
    assert_eq!(
        paths,
        ["kv-ckpt/core-0/MANIFEST", "kv-ckpt/core-0/gen-1/a.ckpt"]
    );

    let mut none = Vec::new();
    collect_tree(
        dir.path(),
        Path::new("absent"),
        SnapshotComponent::Kv,
        &mut none,
    )
    .unwrap();
    assert!(none.is_empty());
}

#[test]
fn clearing_leaves_the_directory_empty() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::create_dir_all(dir.path().join("a/b")).unwrap();
    std::fs::write(dir.path().join("a/b/f"), b"x").unwrap();
    std::fs::write(dir.path().join("g"), b"y").unwrap();
    clear_dir_contents(dir.path()).unwrap();
    require_empty_dir(dir.path()).unwrap();
}

#[test]
fn a_non_empty_target_is_refused_by_path() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(dir.path().join("stale"), b"x").unwrap();
    match require_empty_dir(dir.path()) {
        Err(crate::Error::RestoreTargetNotEmpty { path }) => assert_eq!(path, dir.path()),
        other => panic!("expected RestoreTargetNotEmpty, got {other:?}"),
    }
}

#[test]
fn an_absent_target_is_created_and_an_empty_one_accepted() {
    let dir = tempfile::tempdir().unwrap();
    let target = dir.path().join("fresh");
    require_empty_dir(&target).unwrap();
    assert!(target.is_dir());
    require_empty_dir(&target).unwrap();
}

#[test]
fn a_redb_image_opens_with_its_committed_rows() {
    const T: redb::TableDefinition<&str, u64> = redb::TableDefinition::new("t");
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("a.redb");
    let db = redb::Database::create(&path).unwrap();
    let txn = db.begin_write().unwrap();
    txn.open_table(T).unwrap().insert("k", 7).unwrap();
    txn.commit().unwrap();

    let image = read_redb_image(&db, &path).unwrap();
    let copy = dir.path().join("b.redb");
    std::fs::write(&copy, image).unwrap();
    drop(db);

    use redb::{ReadableDatabase, ReadableTable};
    let reopened = redb::Database::create(&copy).unwrap();
    let read = reopened.begin_read().unwrap();
    let table = read.open_table(T).unwrap();
    assert_eq!(table.get("k").unwrap().map(|v| v.value()), Some(7));
}
