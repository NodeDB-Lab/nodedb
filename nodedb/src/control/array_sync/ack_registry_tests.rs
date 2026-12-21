use super::*;

fn hlc(ms: u64) -> Hlc {
    Hlc::new(ms, 0, ReplicaId::new(1)).expect("valid test HLC")
}

fn r(n: u64) -> ReplicaId {
    ReplicaId::new(n)
}

fn registry() -> Arc<ArrayAckRegistry> {
    ArrayAckRegistry::open_in_memory().expect("in-memory registry")
}

#[test]
fn default_wrappers_use_default_database() {
    let reg = registry();
    reg.record("arr", r(1), hlc(100));
    assert_eq!(reg.min_ack_hlc("arr"), Some(hlc(100)));
    assert_eq!(
        reg.min_ack_hlc_in_database(DatabaseId::DEFAULT, 0, "arr"),
        Some(hlc(100))
    );
    assert_eq!(reg.all_replicas("arr"), vec![r(1)]);
}

#[test]
fn same_name_is_isolated_between_databases() {
    let reg = registry();
    let database_id = DatabaseId::new(1024);
    reg.record_in_database(database_id, 1, "arr", r(1), hlc(100));
    reg.record_in_database(database_id, 2, "arr", r(2), hlc(50));

    assert_eq!(
        reg.min_ack_hlc_in_database(database_id, 1, "arr"),
        Some(hlc(100))
    );
    assert_eq!(
        reg.min_ack_hlc_in_database(database_id, 2, "arr"),
        Some(hlc(50))
    );
    assert!(reg.min_ack_hlc_in_database(database_id, 3, "arr").is_none());
    assert_eq!(reg.known_arrays_in_database(database_id, 1), vec!["arr"]);
}

#[test]
fn persistence_survives_reopen() {
    let dir = tempfile::tempdir().expect("temporary directory");
    let database_id = DatabaseId::new(1024);
    {
        let reg = ArrayAckRegistry::open(dir.path()).expect("open registry");
        reg.record_in_database(database_id, 7, "arr", r(7), hlc(123));
    }
    let reloaded = ArrayAckRegistry::open(dir.path()).expect("reopen registry");
    assert_eq!(
        reloaded.min_ack_hlc_in_database(database_id, 7, "arr"),
        Some(hlc(123))
    );
}

#[test]
fn a_persisted_ack_advances_monotonically() {
    let reg = registry();
    let key = ack_key(DatabaseId::DEFAULT, 0, "arr", r(1).as_u64()).expect("ack key");
    reg.record("arr", r(1), hlc(100));
    reg.record("arr", r(1), hlc(150));
    reg.record("arr", r(1), hlc(50));

    assert_eq!(reg.min_ack_hlc("arr"), Some(hlc(150)));
    let txn = reg.db.begin_read().expect("read transaction");
    let table = txn.open_table(ACK_TABLE).expect("ack table");
    let persisted = table.get(key.as_slice()).expect("get").expect("row");
    assert_eq!(
        Hlc::from_bytes(&persisted.value().try_into().expect("HLC bytes")),
        hlc(150)
    );
}
