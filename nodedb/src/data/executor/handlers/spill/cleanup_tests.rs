use super::*;

#[test]
fn sweep_removes_every_spill_root_of_the_core_only() {
    let data = tempfile::tempdir().unwrap();
    for kind in SpillKind::ALL {
        let mine = kind.core_dir(data.path(), 3).join("leftover");
        std::fs::create_dir_all(&mine).unwrap();
        std::fs::write(mine.join("run-0.spill"), b"x").unwrap();
        std::fs::create_dir_all(kind.core_dir(data.path(), 4)).unwrap();
    }

    sweep_core_spill_dirs(data.path(), 3).unwrap();

    for kind in SpillKind::ALL {
        assert!(!kind.core_dir(data.path(), 3).exists());
        assert!(kind.core_dir(data.path(), 4).exists());
    }
}

#[test]
fn sweep_of_a_core_with_no_spill_dirs_succeeds() {
    let data = tempfile::tempdir().unwrap();
    sweep_core_spill_dirs(data.path(), 0).unwrap();
}

#[test]
fn a_cleanup_that_cannot_remove_returns_an_error() {
    let data = tempfile::tempdir().unwrap();
    // A non-empty directory cannot be removed as an empty one.
    let dir = data.path().join("d");
    std::fs::create_dir_all(&dir).unwrap();
    std::fs::write(dir.join("f"), b"x").unwrap();
    let err = remove_empty_spill_dir(SpillKind::Sort, &dir).unwrap_err();
    assert!(matches!(err, SpillError::NotRemoved { .. }));
    // A directory where a file is expected cannot be unlinked.
    let err = remove_spill_file(SpillKind::Txn, &dir).unwrap_err();
    assert!(matches!(err, SpillError::NotRemoved { .. }));
    assert!(
        crate::Error::from(err)
            .to_string()
            .contains("spill cleanup")
    );
}
