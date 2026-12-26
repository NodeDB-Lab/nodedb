use super::*;

/// A node without its audit WAL reports lost audit entries as durable, so it
/// does not start, and the error names the directory to repair.
#[test]
fn a_wal_does_not_open_without_its_audit_wal() {
    let dir = tempfile::tempdir().unwrap();
    let wal_dir = dir.path().join("wal");
    drop(WalManager::open_for_testing(&wal_dir).unwrap());
    let audit_dir = wal_dir.join("audit.wal");
    std::fs::remove_dir_all(&audit_dir).unwrap();
    std::fs::write(&audit_dir, b"not a directory").unwrap();

    let error = WalManager::open_for_testing(&wal_dir)
        .err()
        .expect("the audit WAL does not open")
        .to_string();
    assert!(error.contains(&audit_dir.display().to_string()), "{error}");
    assert!(
        error.contains("Check that this path is a directory"),
        "{error}"
    );
}
