use super::*;

fn stage(dir: &Path, name: &str) {
    std::fs::create_dir_all(dir.join(name)).expect("stage");
    std::fs::write(dir.join(name).join("partition.meta"), b"meta").expect("meta");
}

fn manifest() -> FlushManifest {
    FlushManifest {
        moves: vec![
            FlushMove {
                pending: pending_name("f1", 0),
                installed: "ts-a".into(),
            },
            FlushMove {
                pending: pending_name("f1", 1),
                installed: "ts-b".into(),
            },
        ],
    }
}

#[test]
fn a_flush_staged_but_not_committed_is_removed() {
    let dir = tempfile::tempdir().expect("tempdir");
    stage(dir.path(), &pending_name("f1", 0));
    stage(dir.path(), &pending_name("f1", 1));
    recover_interrupted_flushes(dir.path()).expect("recovers");
    assert!(!dir.path().join(pending_name("f1", 0)).exists());
    assert!(!dir.path().join("ts-a").exists());
}

#[test]
fn a_committed_flush_is_installed_whole() {
    let dir = tempfile::tempdir().expect("tempdir");
    stage(dir.path(), &pending_name("f1", 0));
    stage(dir.path(), &pending_name("f1", 1));
    commit_flush(dir.path(), &manifest()).expect("commit");
    assert!(has_uninstalled_flush(dir.path()).expect("probe"));
    assert_eq!(read_manifest(dir.path()).expect("read"), Some(manifest()));
    recover_interrupted_flushes(dir.path()).expect("recovers");
    assert!(dir.path().join("ts-a").is_dir());
    assert!(dir.path().join("ts-b").is_dir());
    assert!(!has_uninstalled_flush(dir.path()).expect("probe"));
}

#[test]
fn a_flush_stopped_mid_rename_completes() {
    let dir = tempfile::tempdir().expect("tempdir");
    stage(dir.path(), &pending_name("f1", 0));
    stage(dir.path(), &pending_name("f1", 1));
    commit_flush(dir.path(), &manifest()).expect("commit");
    std::fs::rename(
        dir.path().join(pending_name("f1", 0)),
        dir.path().join("ts-a"),
    )
    .expect("first rename");
    let moves = manifest().moves;
    assert_eq!(current_dir(dir.path(), &moves[0]), dir.path().join("ts-a"));
    assert_eq!(
        current_dir(dir.path(), &moves[1]),
        dir.path().join(pending_name("f1", 1))
    );
    recover_interrupted_flushes(dir.path()).expect("recovers");
    assert!(dir.path().join("ts-a").is_dir());
    assert!(dir.path().join("ts-b").is_dir());
    assert!(!dir.path().join(MANIFEST_FILE).exists());
}

#[test]
fn a_committed_flush_missing_a_staged_partition_is_refused() {
    let dir = tempfile::tempdir().expect("tempdir");
    stage(dir.path(), &pending_name("f1", 0));
    commit_flush(dir.path(), &manifest()).expect("commit");
    assert!(recover_interrupted_flushes(dir.path()).is_err());
}
