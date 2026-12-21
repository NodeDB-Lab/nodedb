use super::*;

fn catalog() -> (SystemCatalog, tempfile::TempDir) {
    let dir = tempfile::tempdir().expect("create test directory");
    let catalog = SystemCatalog::open(&dir.path().join("system.redb")).expect("open catalog");
    (catalog, dir)
}

#[test]
fn a_lockdown_row_round_trips_and_clears() {
    let (catalog, _dir) = catalog();
    assert_eq!(catalog.load_emergency_lockdown().expect("load"), None);

    let record = StoredEmergencyLockdown {
        reason: "incident".into(),
        set_by: "root".into(),
        set_at_ms: 42,
    };
    catalog.put_emergency_lockdown(&record).expect("put");
    assert_eq!(
        catalog.load_emergency_lockdown().expect("load"),
        Some(record)
    );

    catalog.clear_emergency_lockdown().expect("clear");
    assert_eq!(catalog.load_emergency_lockdown().expect("load"), None);
    catalog.clear_emergency_lockdown().expect("clear twice");
}

#[test]
fn an_unreadable_row_is_an_error() {
    let (catalog, _dir) = catalog();
    let write_txn = catalog.db.begin_write().expect("write txn");
    {
        let mut table = write_txn.open_table(METADATA).expect("open");
        table
            .insert(LOCKDOWN_KEY, b"not json".as_slice())
            .expect("insert");
    }
    write_txn.commit().expect("commit");
    assert!(catalog.load_emergency_lockdown().is_err());
}

#[test]
fn the_recovery_key_row_round_trips_and_clears() {
    let (catalog, _dir) = catalog();
    assert_eq!(catalog.load_recovery_key().expect("load"), None);
    let record = StoredRecoveryKey {
        hash: "$argon2id$v=19$stub".into(),
        set_by: "root".into(),
        set_at_ms: 5,
    };
    catalog.put_recovery_key(&record).expect("put");
    assert_eq!(catalog.load_recovery_key().expect("load"), Some(record));
    catalog.clear_recovery_key().expect("clear");
    assert_eq!(catalog.load_recovery_key().expect("load"), None);
}

#[test]
fn the_two_person_record_round_trips_and_clears() {
    let (catalog, _dir) = catalog();
    assert_eq!(catalog.load_two_person_latch().expect("load"), None);
    let record = StoredTwoPersonLatch { enrolled_at_ms: 9 };
    catalog.put_two_person_latch(&record).expect("put");
    assert_eq!(catalog.load_two_person_latch().expect("load"), Some(record));
    catalog.clear_two_person_latch().expect("clear");
    assert_eq!(catalog.load_two_person_latch().expect("load"), None);
}
