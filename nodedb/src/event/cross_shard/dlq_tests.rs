use super::*;

fn make_params(collection: &str, lsn: u64) -> DlqEnqueueParams {
    DlqEnqueueParams {
        tenant_id: 1,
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

    let orders = dlq.list_for_collection("orders", None);
    assert_eq!(orders.len(), 2);
    let users = dlq.list_for_collection("users", None);
    assert_eq!(users.len(), 1);
}

#[test]
fn replay_candidates() {
    let dir = tempfile::tempdir().unwrap();
    let mut dlq = CrossShardDlq::open(dir.path()).unwrap();

    dlq.enqueue(make_params("orders", 100)).unwrap();
    dlq.enqueue(make_params("orders", 200)).unwrap();

    // All candidates (since epoch 0).
    let candidates = dlq.replay_candidates("orders", 0);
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
    assert!(dlq.replay_candidates("orders", 0).is_empty());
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
