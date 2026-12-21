use super::*;

fn key(vshard: u32, lsn: u64, sequence: u64, origin: &str) -> CrossShardAppliedKey {
    CrossShardAppliedKey {
        source_vshard: vshard,
        source_lsn: lsn,
        source_sequence: sequence,
        origin: origin.into(),
    }
}

#[test]
fn applied_key_is_a_duplicate() {
    let dir = tempfile::tempdir().unwrap();
    let store = CrossShardDedup::open(dir.path()).unwrap();
    let k = key(3, 100, 1, "trigger/1/audit");

    assert!(!store.is_applied(&k).unwrap());
    store.record_applied(&k).unwrap();
    assert!(store.is_applied(&k).unwrap());
}

#[test]
fn an_older_request_is_not_hidden_by_a_newer_one() {
    let dir = tempfile::tempdir().unwrap();
    let store = CrossShardDedup::open(dir.path()).unwrap();

    store
        .record_applied(&key(3, 200, 1, "trigger/1/a"))
        .unwrap();
    assert!(!store.is_applied(&key(3, 100, 1, "trigger/1/a")).unwrap());
}

#[test]
fn bodies_of_one_source_write_do_not_collide() {
    let dir = tempfile::tempdir().unwrap();
    let store = CrossShardDedup::open(dir.path()).unwrap();

    store
        .record_applied(&key(3, 100, 1, "trigger/1/a"))
        .unwrap();
    assert!(!store.is_applied(&key(3, 100, 1, "trigger/1/b")).unwrap());
    assert!(!store.is_applied(&key(3, 100, 2, "trigger/1/a")).unwrap());
    assert!(!store.is_applied(&key(4, 100, 1, "trigger/1/a")).unwrap());
}

#[test]
fn keys_survive_reopen() {
    let dir = tempfile::tempdir().unwrap();
    let k = key(5, 500, 9, "trigger/1/audit");
    {
        let store = CrossShardDedup::open(dir.path()).unwrap();
        store.record_applied(&k).unwrap();
    }
    let store = CrossShardDedup::open(dir.path()).unwrap();
    assert!(store.is_applied(&k).unwrap());
}

#[test]
fn expired_keys_are_pruned() {
    let dir = tempfile::tempdir().unwrap();
    let store = CrossShardDedup::open(dir.path()).unwrap();
    let old = key(1, 1, 1, "trigger/1/old");
    let fresh = key(1, 2, 1, "trigger/1/fresh");

    store.record_applied_at(&old, 1_000).unwrap();
    store
        .record_applied_at(&fresh, 1_000 + KEY_RETENTION_MS + 1)
        .unwrap();

    assert!(!store.is_applied(&old).unwrap());
    assert!(store.is_applied(&fresh).unwrap());
}

/// A crash after the receiver's commit is durable but before its key
/// reaches this store: the restart restores the key from the WAL, so a
/// retried request is a duplicate and never applies again.
#[test]
fn a_key_committed_in_the_wal_survives_a_crash_before_its_record() {
    use crate::types::{DatabaseId, TenantId, VShardId};
    use crate::wal::RedoSubRecord;

    let dir = tempfile::tempdir().unwrap();
    let wal = WalManager::open_for_testing(&dir.path().join("dedup.wal")).unwrap();
    let committed = key(3, 100, 7, "trigger/1/audit");
    let record = RedoRecord {
        version: 1,
        ops: vec![RedoSubRecord {
            record_type: RecordType::Put as u32,
            payload: vec![1, 2, 3],
        }],
        calvin_stamp: None,
        cross_shard_applied: Some(committed.clone()),
        row_sources: Vec::new(),
        publishes: Vec::new(),
        row_changes: Vec::new(),
        user_roles: Vec::new(),
        sum_targets: Vec::new(),
        pins: Default::default(),
    };
    wal.appender(crate::wal::manager::NO_APPLY_KEY)
        .with_event_source(crate::event::EventSource::Trigger)
        .append_transaction_redo(
            TenantId::new(1),
            VShardId::new(0),
            DatabaseId::DEFAULT,
            &record,
        )
        .unwrap();
    wal.sync().unwrap();

    // The store never saw the key: the crash hit before it was recorded.
    let store = CrossShardDedup::open(dir.path()).unwrap();
    assert!(!store.is_applied(&committed).unwrap());

    assert_eq!(store.restore_from_wal(&wal).unwrap(), 1);
    assert!(store.is_applied(&committed).unwrap());
    assert_eq!(
        store.restore_from_wal(&wal).unwrap(),
        0,
        "restore is idempotent"
    );
}
