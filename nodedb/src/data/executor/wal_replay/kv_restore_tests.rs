use nodedb_wal::record::{RecordType, WalRecordArgs};
use nodedb_wal::{TombstoneSet, WalRecord};

use crate::data::executor::core_loop::tests::make_core_with_dir;
use crate::wal::{KvRestoreLive, KvRestoreRedo, KvRestoreVersion, RedoRecord, RedoSubRecord};

const TID: u64 = 1;

fn restored() -> KvRestoreRedo {
    KvRestoreRedo {
        collection: "cache".into(),
        key: b"k".to_vec(),
        surrogate: 5,
        live: Some(KvRestoreLive {
            value: b"v2".to_vec(),
            expire_at_ms: 0,
            sys_from: 200,
        }),
        history: vec![KvRestoreVersion {
            sys_from: 100,
            sys_to: 150,
            value: b"v1".to_vec(),
            expire_at_ms: 0,
        }],
        reassert_at: None,
        clone_copy: false,
    }
}

fn redo_record(lsn: u64) -> WalRecord {
    redo_record_of(lsn, &restored())
}

fn redo_record_of(lsn: u64, restored: &KvRestoreRedo) -> WalRecord {
    let payload = RedoRecord {
        version: 1,
        ops: vec![RedoSubRecord {
            record_type: RecordType::Put as u32,
            payload: restored.encode().expect("encode"),
        }],
        calvin_stamp: None,
        cross_shard_applied: None,
        row_sources: Vec::new(),
        publishes: Vec::new(),
        row_changes: Vec::new(),
        user_roles: Vec::new(),
        sum_targets: Vec::new(),
        pins: Default::default(),
    }
    .to_bytes()
    .expect("encode redo");
    WalRecord::new(WalRecordArgs {
        record_type: RecordType::TransactionRedo as u32,
        lsn,
        tenant_id: TID,
        vshard_id: 0,
        database_id: 0,
        payload,
        encryption_key: None,
        preamble_bytes: None,
    })
    .expect("wal record")
}

/// Every version installs at its backed-up ordinal, and a second replay
/// of the record installs nothing new.
#[test]
fn a_restored_key_keeps_every_ordinal() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
    let record = redo_record(10);
    for _ in 0..2 {
        core.replay_transaction_redo_wal(std::slice::from_ref(&record), 1, &TombstoneSet::new())
            .expect("replay");
    }
    let table = core
        .kv_engine
        .export_snapshot(0, TID, "cache")
        .expect("a table");
    assert_eq!(table.rows.len(), 1);
    assert_eq!(table.rows[0].value, b"v2");
    assert_eq!(table.rows[0].sys_from, 200);
    let history = core.kv_engine.key_history(0, TID, "cache", b"k");
    assert_eq!(history.len(), 1, "the ended version installs once");
    assert_eq!((history[0].sys_from, history[0].sys_to), (100, 150));
    assert_eq!(history[0].value, b"v1");
}

/// A clone copy of a key the target holds is skipped: the target keeps
/// its newer user version. A copy of a key the target lacks installs at
/// the source ordinal.
#[test]
fn a_clone_copy_installs_only_where_the_key_holds_no_version() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
    let copy = |key: &[u8], surrogate: u32, sys_from: i64| KvRestoreRedo {
        collection: "cache".into(),
        key: key.to_vec(),
        surrogate,
        live: Some(KvRestoreLive {
            value: b"source".to_vec(),
            expire_at_ms: 0,
            sys_from,
        }),
        history: Vec::new(),
        reassert_at: None,
        clone_copy: true,
    };
    // The user's write into the clone: a newer version of `held`.
    let mut user = restored();
    user.key = b"held".to_vec();
    user.history = Vec::new();
    user.live = Some(KvRestoreLive {
        value: b"user".to_vec(),
        expire_at_ms: 0,
        sys_from: 900,
    });
    let records = [
        redo_record_of(10, &user),
        redo_record_of(11, &copy(b"held", 5, 100)),
        redo_record_of(12, &copy(b"fresh", 7, 100)),
    ];
    core.replay_transaction_redo_wal(&records, 1, &TombstoneSet::new())
        .expect("replay");

    let held = core
        .kv_engine
        .stored_image(0, TID, "cache", b"held")
        .expect("the user row");
    assert_eq!((held.value.as_slice(), held.sys_from), (&b"user"[..], 900));
    assert!(
        core.kv_engine
            .key_history(0, TID, "cache", b"held")
            .is_empty(),
        "the skipped copy installs no history either"
    );
    let fresh = core
        .kv_engine
        .stored_image(0, TID, "cache", b"fresh")
        .expect("the copied row");
    assert_eq!(
        (fresh.value.as_slice(), fresh.sys_from),
        (&b"source"[..], 100)
    );
}

#[test]
fn kv_restore_identity_conflict_halts_replay_without_swallowing() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
    core.kv_engine
        .seed_conflicting_identity_for_test(0, TID, "cache", 0, 99, "held");
    let record = redo_record(10);
    core.replay_transaction_redo_wal(std::slice::from_ref(&record), 1, &TombstoneSet::new())
        .expect("replay result");
    assert!(
        core.replay_halted(),
        "identity conflict during KV restore replay must halt instead of swallowing"
    );
}
