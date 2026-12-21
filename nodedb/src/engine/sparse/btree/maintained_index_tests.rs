use super::super::maintained_index_record::MaintainedOwner;
use super::*;
use nodedb_physical::physical_plan::DocIndexOwner;

fn engine() -> (SparseEngine, tempfile::TempDir) {
    let dir = tempfile::tempdir().expect("tempdir");
    let engine = SparseEngine::open(&dir.path().join("sparse.redb")).expect("open");
    (engine, dir)
}

fn email_set(tenant_id: u64) -> MaintainedIndexSet {
    let mut set = MaintainedIndexSet::empty(0, tenant_id, "users");
    set.add_owner(
        "$.email",
        MaintainedOwner {
            owner: DocIndexOwner::Declared,
            is_array: false,
            unique: false,
            case_insensitive: false,
            predicate: None,
        },
    );
    set
}

#[test]
fn a_set_commits_with_its_transaction_and_lists_by_tenant() {
    let (engine, _dir) = engine();
    let txn = engine.begin_write().expect("txn");
    engine
        .put_maintained_indexes_in_txn(&txn, &email_set(7))
        .expect("put");
    txn.commit().expect("commit");

    assert_eq!(
        engine.load_maintained_indexes().expect("load"),
        vec![email_set(7)]
    );
    let listed = engine.maintained_indexes_for_tenant(0, 7).expect("list");
    assert_eq!(listed.len(), 1);
    assert_eq!(listed[0].0, "0:7:users");
    assert!(
        engine
            .maintained_indexes_for_tenant(0, 8)
            .expect("list")
            .is_empty()
    );

    assert_eq!(
        engine.maintained_indexes(0, 7, "users").expect("read"),
        email_set(7)
    );
    assert!(
        engine
            .maintained_indexes(0, 8, "users")
            .expect("read")
            .is_empty()
    );

    let txn = engine.begin_write().expect("txn");
    engine
        .remove_maintained_indexes_in_txn(&txn, 0, 7, "users")
        .expect("del");
    txn.commit().expect("commit");
    assert!(engine.load_maintained_indexes().expect("load").is_empty());
}

#[test]
fn an_empty_set_leaves_no_row() {
    let (engine, _dir) = engine();
    let txn = engine.begin_write().expect("txn");
    engine
        .put_maintained_indexes_in_txn(&txn, &email_set(7))
        .expect("put");
    let mut cleared = email_set(7);
    cleared.remove_owner("$.email", &DocIndexOwner::Declared);
    engine
        .put_maintained_indexes_in_txn(&txn, &cleared)
        .expect("put empty");
    txn.commit().expect("commit");
    assert!(engine.load_maintained_indexes().expect("load").is_empty());
}

#[test]
fn a_snapshot_row_installs_and_a_mismatched_key_is_refused() {
    let (engine, _dir) = engine();
    let set = email_set(7);
    let bytes = set.to_bytes().expect("encode");
    assert_eq!(
        engine
            .put_maintained_indexes_raw(&set.key(), &bytes)
            .expect("install"),
        set
    );
    assert!(
        engine
            .put_maintained_indexes_raw("0:9:users", &bytes)
            .is_err()
    );
}
