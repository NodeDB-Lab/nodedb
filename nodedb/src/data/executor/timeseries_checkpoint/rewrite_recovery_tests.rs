use super::*;

fn make(dir: &Path, name: &str) {
    std::fs::create_dir_all(dir.join(name)).expect("create");
}

#[test]
fn a_backup_beside_its_live_partition_is_removed() {
    let dir = tempfile::tempdir().expect("tempdir");
    make(dir.path(), "ts-a");
    make(dir.path(), "old-ts-a");
    recover_interrupted_rewrites(dir.path()).expect("recovers");
    assert!(dir.path().join("ts-a").is_dir());
    assert!(!dir.path().join("old-ts-a").exists());
}

#[test]
fn a_backup_without_its_live_partition_is_restored() {
    let dir = tempfile::tempdir().expect("tempdir");
    make(dir.path(), "old-ts-a");
    make(dir.path(), "rewrite-ts-a");
    recover_interrupted_rewrites(dir.path()).expect("recovers");
    assert!(dir.path().join("ts-a").is_dir());
    assert!(!dir.path().join("old-ts-a").exists());
    assert!(!dir.path().join("rewrite-ts-a").exists());
}

#[test]
fn a_staged_copy_is_removed() {
    let dir = tempfile::tempdir().expect("tempdir");
    make(dir.path(), "ts-a");
    make(dir.path(), "rewrite-ts-a");
    recover_interrupted_rewrites(dir.path()).expect("recovers");
    assert!(dir.path().join("ts-a").is_dir());
    assert!(!dir.path().join("rewrite-ts-a").exists());
}
