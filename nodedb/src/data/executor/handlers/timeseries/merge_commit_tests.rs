use super::*;

fn manifest() -> MergeManifest {
    MergeManifest {
        staged: staged_name("ts-m"),
        installed: "ts-m".into(),
        sources: vec!["ts-a".into(), "ts-b".into()],
    }
}

fn make(dir: &Path, name: &str) {
    std::fs::create_dir_all(dir.join(name)).expect("mkdir");
}

#[test]
fn a_manifest_round_trips() {
    let dir = tempfile::tempdir().expect("tempdir");
    commit_merge(dir.path(), &manifest()).expect("commit");
    assert_eq!(
        read_merge_manifest(dir.path()).expect("read"),
        Some(manifest())
    );
}

#[test]
fn a_manifest_naming_a_foreign_directory_is_refused() {
    let dir = tempfile::tempdir().expect("tempdir");
    let mut bad = manifest();
    bad.sources.push("../escape".into());
    assert!(commit_merge(dir.path(), &bad).is_err());
}

/// Without a manifest, a staged merge never committed: it goes and the
/// sources stay.
#[test]
fn an_uncommitted_merge_is_dropped() {
    let dir = tempfile::tempdir().expect("tempdir");
    for name in ["ts-a", "ts-b", "merge-ts-m"] {
        make(dir.path(), name);
    }
    recover_interrupted_merges(dir.path()).expect("recover");
    assert!(dir.path().join("ts-a").is_dir());
    assert!(dir.path().join("ts-b").is_dir());
    assert!(!dir.path().join("merge-ts-m").exists());
}

/// A committed merge at each step rolls forward to the merged partition
/// alone.
#[test]
fn a_committed_merge_rolls_forward_from_every_step() {
    // (staged present, installed present, sources present)
    for (staged, installed, sources) in [
        (true, false, true),
        (false, true, true),
        (false, true, false),
    ] {
        let dir = tempfile::tempdir().expect("tempdir");
        if staged {
            make(dir.path(), "merge-ts-m");
        }
        if installed {
            make(dir.path(), "ts-m");
        }
        if sources {
            make(dir.path(), "ts-a");
            make(dir.path(), "ts-b");
        }
        commit_merge(dir.path(), &manifest()).expect("commit");
        recover_interrupted_merges(dir.path()).expect("recover");
        assert!(dir.path().join("ts-m").is_dir());
        assert!(!dir.path().join("ts-a").exists());
        assert!(!dir.path().join("ts-b").exists());
        assert!(!dir.path().join("merge-ts-m").exists());
        assert!(!dir.path().join(MERGE_MANIFEST_FILE).exists());
    }
}

#[test]
fn merged_names_skip_taken_ones() {
    let dir = tempfile::tempdir().expect("tempdir");
    let first = merged_partition_name(dir.path(), 1, 2, 3).expect("name");
    make(dir.path(), &first);
    let second = merged_partition_name(dir.path(), 1, 2, 3).expect("name");
    assert_ne!(first, second);
    assert!(first.starts_with("ts-") && second.starts_with("ts-"));
}
