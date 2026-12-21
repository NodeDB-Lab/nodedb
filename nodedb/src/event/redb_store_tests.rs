use super::*;

const TABLE: TableDefinition<u64, &[u8]> = TableDefinition::new("test_records");

#[derive(Debug, PartialEq, zerompk::ToMessagePack, zerompk::FromMessagePack)]
struct Record {
    id: u64,
    text: String,
}

fn record(id: u64) -> Record {
    Record {
        id,
        text: format!("r-{id}"),
    }
}

fn open(dir: &Path) -> RedbStore<Record> {
    RedbStore::open(dir, "test.redb", TABLE, "test store").expect("open")
}

#[test]
fn put_records_survive_reopen_in_key_order() {
    let dir = tempfile::tempdir().expect("tempdir");
    {
        let store = open(dir.path());
        store.put(2, &record(2)).expect("put");
        store.put(1, &record(1)).expect("put");
    }
    let loaded = open(dir.path()).load().expect("load");
    assert_eq!(loaded.records, VecDeque::from([record(1), record(2)]));
    assert_eq!(loaded.next_key, 3);
}

#[test]
fn put_evicting_removes_old_keys_with_the_write() {
    let dir = tempfile::tempdir().expect("tempdir");
    let store = open(dir.path());
    store.put(1, &record(1)).expect("put");
    store.put(2, &record(2)).expect("put");
    store.put_evicting(3, &record(3), &[1]).expect("put");
    let loaded = store.load().expect("load");
    assert_eq!(loaded.records, VecDeque::from([record(2), record(3)]));
}

#[test]
fn an_empty_store_starts_at_key_one() {
    let dir = tempfile::tempdir().expect("tempdir");
    let loaded = open(dir.path()).load().expect("load");
    assert!(loaded.records.is_empty());
    assert_eq!(loaded.next_key, 1);
}
