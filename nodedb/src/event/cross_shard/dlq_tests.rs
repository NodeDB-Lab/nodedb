use super::*;

fn make_params(collection: &str, lsn: u64) -> DlqEnqueueParams {
    make_scoped_params(0, 1, collection, lsn)
}

fn make_scoped_params(
    database_id: u64,
    tenant_id: u64,
    collection: &str,
    lsn: u64,
) -> DlqEnqueueParams {
    DlqEnqueueParams {
        database_id,
        tenant_id,
        source_collection: collection.into(),
        sql: format!("INSERT INTO audit (lsn) VALUES ({lsn})"),
        source_vshard: 3,
        target_vshard: 7,
        target_node: 2,
        source_lsn: lsn,
        source_sequence: lsn,
        origin: "trigger/1/audit".into(),
        error: "shard unavailable".into(),
        retry_count: 5,
    }
}

#[test]
fn enqueue_and_list() {
    let dir = tempfile::tempdir().unwrap();
    let mut dlq = CrossShardDlq::open(dir.path()).unwrap();

    let id = dlq.enqueue(make_params("orders", 100)).unwrap();
    assert_eq!(id, 1);
    assert_eq!(dlq.len(), 1);
    assert_eq!(dlq.unresolved_count(), 1);

    let unresolved = dlq.list_unresolved();
    assert_eq!(unresolved.len(), 1);
    assert_eq!(unresolved[0].source_lsn, 100);
}

#[test]
fn resolve_entry() {
    let dir = tempfile::tempdir().unwrap();
    let mut dlq = CrossShardDlq::open(dir.path()).unwrap();

    let id = dlq.enqueue(make_params("orders", 100)).unwrap();
    assert!(dlq.resolve(id).unwrap());
    assert_eq!(dlq.unresolved_count(), 0);
    assert_eq!(dlq.len(), 1); // Still present, just resolved.
}

#[test]
fn list_for_collection() {
    let dir = tempfile::tempdir().unwrap();
    let mut dlq = CrossShardDlq::open(dir.path()).unwrap();

    dlq.enqueue(make_params("orders", 100)).unwrap();
    dlq.enqueue(make_params("users", 200)).unwrap();
    dlq.enqueue(make_params("orders", 300)).unwrap();

    let orders = dlq.list_for_collection(0, 1, "orders", None);
    assert_eq!(orders.len(), 2);
    let users = dlq.list_for_collection(0, 1, "users", None);
    assert_eq!(users.len(), 1);
}

#[test]
fn replay_candidates() {
    let dir = tempfile::tempdir().unwrap();
    let mut dlq = CrossShardDlq::open(dir.path()).unwrap();

    dlq.enqueue(make_params("orders", 100)).unwrap();
    dlq.enqueue(make_params("orders", 200)).unwrap();

    // All candidates (since epoch 0).
    let candidates = dlq.replay_candidates(0, 1, "orders", 0);
    assert_eq!(candidates.len(), 2);
}

#[test]
fn entries_past_the_replay_window_are_not_candidates() {
    let dir = tempfile::tempdir().unwrap();
    let mut dlq = CrossShardDlq::open(dir.path()).unwrap();
    dlq.enqueue(make_params("orders", 100)).unwrap();
    for entry in dlq.entries.iter_mut() {
        entry.created_at = 0;
    }
    assert!(dlq.replay_candidates(0, 1, "orders", 0).is_empty());
}

#[test]
fn persistence_survives_reopen() {
    let dir = tempfile::tempdir().unwrap();
    {
        let mut dlq = CrossShardDlq::open(dir.path()).unwrap();
        dlq.enqueue(make_params("orders", 100)).unwrap();
        dlq.enqueue(make_params("orders", 200)).unwrap();
    }
    let dlq = CrossShardDlq::open(dir.path()).unwrap();
    assert_eq!(dlq.len(), 2);
    assert_eq!(dlq.unresolved_count(), 2);
}

#[test]
fn eviction_on_overflow() {
    let dir = tempfile::tempdir().unwrap();
    let mut dlq = CrossShardDlq::open(dir.path()).unwrap();
    dlq.max_entries = 3;

    for i in 1..=5 {
        dlq.enqueue(make_params("orders", i * 100)).unwrap();
    }
    assert_eq!(dlq.len(), 3);
    // Oldest entries evicted.
    let entries: Vec<u64> = dlq.list_unresolved().iter().map(|e| e.source_lsn).collect();
    assert_eq!(entries, vec![300, 400, 500]);
}

#[test]
fn list_and_replay_isolate_by_database_and_tenant() {
    let dir = tempfile::tempdir().unwrap();
    let mut dlq = CrossShardDlq::open(dir.path()).unwrap();

    dlq.enqueue(make_scoped_params(0, 1, "orders", 10)).unwrap();
    dlq.enqueue(make_scoped_params(7, 1, "orders", 20)).unwrap();
    dlq.enqueue(make_scoped_params(0, 2, "orders", 30)).unwrap();

    let db0_t1 = dlq.list_for_collection(0, 1, "orders", None);
    assert_eq!(db0_t1.len(), 1);
    assert_eq!(db0_t1[0].source_lsn, 10);

    let db7_t1 = dlq.replay_candidates(7, 1, "orders", 0);
    assert_eq!(db7_t1.len(), 1);
    assert_eq!(db7_t1[0].source_lsn, 20);

    let db0_t2 = dlq.replay_candidates(0, 2, "orders", 0);
    assert_eq!(db0_t2.len(), 1);
    assert_eq!(db0_t2[0].source_lsn, 30);

    assert!(dlq.list_for_collection(7, 2, "orders", None).is_empty());
}

/// The entry form stored before entries carried a database.
#[derive(zerompk::ToMessagePack)]
struct UnscopedEntry {
    entry_id: u64,
    tenant_id: u64,
    source_collection: String,
    sql: String,
    source_vshard: u32,
    target_vshard: u32,
    target_node: u64,
    source_lsn: u64,
    source_sequence: u64,
    origin: String,
    error: String,
    retry_count: u32,
    created_at: u64,
    resolved: bool,
}

fn unscoped_entry(entry_id: u64) -> UnscopedEntry {
    UnscopedEntry {
        entry_id,
        tenant_id: 4,
        source_collection: "orders".into(),
        sql: "INSERT INTO audit (lsn) VALUES (9)".into(),
        source_vshard: 3,
        target_vshard: 7,
        target_node: 2,
        source_lsn: 9,
        source_sequence: 9,
        origin: "trigger/1/audit".into(),
        error: "shard unavailable".into(),
        retry_count: 5,
        created_at: 1_700_000_000_000,
        resolved: false,
    }
}

#[test]
fn unscoped_entry_decodes_into_default_database() {
    let bytes = zerompk::to_msgpack_vec(&unscoped_entry(3)).unwrap();
    let entry: CrossShardDlqEntry = zerompk::from_msgpack(&bytes).unwrap();
    assert_eq!(entry.entry_id, 3);
    assert_eq!(
        entry.database_id,
        nodedb_types::DatabaseId::DEFAULT.as_u64()
    );
    assert_eq!(entry.tenant_id, 4);
    assert_eq!(entry.source_collection, "orders");
    assert_eq!(entry.source_lsn, 9);
    assert_eq!(entry.created_at, 1_700_000_000_000);
    assert!(!entry.resolved);
}

#[test]
fn scoped_entry_round_trips() {
    let dir = tempfile::tempdir().unwrap();
    let mut dlq = CrossShardDlq::open(dir.path()).unwrap();
    dlq.enqueue(make_scoped_params(7, 2, "orders", 10)).unwrap();
    let stored = dlq.list_unresolved()[0].clone();

    let bytes = zerompk::to_msgpack_vec(&stored).unwrap();
    let decoded: CrossShardDlqEntry = zerompk::from_msgpack(&bytes).unwrap();
    assert_eq!(decoded, stored);
}

#[test]
fn reopen_keeps_unscoped_entries() {
    let dir = tempfile::tempdir().unwrap();
    {
        let dlq = CrossShardDlq::open(dir.path()).unwrap();
        let bytes = zerompk::to_msgpack_vec(&unscoped_entry(1)).unwrap();
        let db = crate::storage::RedbBacked::redb_database(&dlq);
        let txn = db.begin_write().unwrap();
        {
            let mut table = txn.open_table(CROSS_SHARD_DLQ).unwrap();
            table.insert(1u64, bytes.as_slice()).unwrap();
        }
        txn.commit().unwrap();
    }

    let dlq = CrossShardDlq::open(dir.path()).unwrap();
    let entries = dlq.list_for_collection(
        nodedb_types::DatabaseId::DEFAULT.as_u64(),
        4,
        "orders",
        None,
    );
    assert_eq!(
        entries.len(),
        1,
        "an entry stored before scoping survives reopen"
    );
    assert_eq!(entries[0].source_lsn, 9);
}
