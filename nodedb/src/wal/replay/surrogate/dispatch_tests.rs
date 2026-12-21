use super::*;
use crate::control::surrogate::SurrogateRegistry;
use nodedb_wal::record::WalRecordArgs;
use std::sync::{Arc, RwLock};

fn bind_record(lsn: u64, collection: &str, pk: &[u8], surrogate: u32) -> WalRecord {
    batch_record(lsn, collection, &[(surrogate, pk)])
}

fn batch_record(lsn: u64, collection: &str, entries: &[(u32, &[u8])]) -> WalRecord {
    let entries = entries.iter().map(|&(s, pk)| (s, pk.to_vec())).collect();
    let payload = SurrogateBindBatchPayload::new(collection, entries)
        .to_bytes()
        .expect("encode bind payload");
    WalRecord::new(WalRecordArgs {
        record_type: RecordType::SurrogateBindBatch as u32,
        lsn,
        tenant_id: 0,
        vshard_id: 0,
        database_id: 0,
        payload,
        encryption_key: None,
        preamble_bytes: None,
    })
    .expect("wal record")
}

fn open_test() -> (tempfile::TempDir, SystemCatalog, SurrogateRegistryHandle) {
    let dir = tempfile::tempdir().expect("tempdir");
    let cat = SystemCatalog::open(&dir.path().join("system.redb")).expect("open catalog");
    let reg: SurrogateRegistryHandle = Arc::new(RwLock::new(SurrogateRegistry::new()));
    (dir, cat, reg)
}

#[test]
fn untombstoned_bind_is_applied() {
    let (_dir, cat, reg) = open_test();
    let stats = replay_surrogate_records(
        &[bind_record(10, "users", b"alice", 7)],
        &cat,
        &reg,
        &TombstoneSet::new(),
    )
    .expect("replay");
    assert_eq!(stats.binds, 1);
    assert_eq!(stats.binds_skipped, 0);
    assert_eq!(
        cat.get_surrogate_for_pk(
            nodedb_types::CollectionKey::from_bare(DatabaseId::DEFAULT, "users"),
            TenantId::new(0),
            b"alice"
        )
        .unwrap(),
        Some(nodedb_types::Surrogate::new(7))
    );
}

/// A dropped-and-recreated collection must not have its pre-drop
/// `(pk → surrogate)` rows written back: the drop deleted them, and
/// resurrecting them makes a fresh row's PK resolve to a dead surrogate.
#[test]
fn bind_for_a_tombstoned_collection_is_not_resurrected() {
    let (_dir, cat, reg) = open_test();
    let mut tombstones = TombstoneSet::new();
    tombstones.insert(
        nodedb_types::CollectionKey::from_bare(DatabaseId::DEFAULT, "users"),
        0,
        50,
    );

    let stats = replay_surrogate_records(
        &[bind_record(10, "users", b"alice", 7)],
        &cat,
        &reg,
        &tombstones,
    )
    .expect("replay");
    assert_eq!(stats.binds, 0);
    assert_eq!(stats.binds_skipped, 1);
    assert_eq!(
        cat.get_surrogate_for_pk(
            nodedb_types::CollectionKey::from_bare(DatabaseId::DEFAULT, "users"),
            TenantId::new(0),
            b"alice"
        )
        .unwrap(),
        None,
        "a pre-drop binding must stay deleted"
    );
}

/// A bind written AFTER the drop belongs to the recreated collection and
/// must still apply.
#[test]
fn bind_after_the_drop_still_applies() {
    let (_dir, cat, reg) = open_test();
    let mut tombstones = TombstoneSet::new();
    tombstones.insert(
        nodedb_types::CollectionKey::from_bare(DatabaseId::DEFAULT, "users"),
        0,
        50,
    );

    let stats = replay_surrogate_records(
        &[bind_record(60, "users", b"bob", 11)],
        &cat,
        &reg,
        &tombstones,
    )
    .expect("replay");
    assert_eq!(stats.binds, 1);
    assert_eq!(
        cat.get_surrogate_for_pk(
            nodedb_types::CollectionKey::from_bare(DatabaseId::DEFAULT, "users"),
            TenantId::new(0),
            b"bob"
        )
        .unwrap(),
        Some(nodedb_types::Surrogate::new(11))
    );
}

/// Replaying the same tail twice must leave the catalog and the watermark
/// exactly where one pass did.
#[test]
fn replaying_the_same_records_twice_is_a_no_op() {
    let (_dir, cat, reg) = open_test();
    let records = vec![bind_record(10, "users", b"alice", 7)];
    replay_surrogate_records(&records, &cat, &reg, &TombstoneSet::new()).expect("first");
    let hwm_after_first = reg.read().expect("read lock").current_hwm();
    assert_eq!(hwm_after_first, 7);
    replay_surrogate_records(&records, &cat, &reg, &TombstoneSet::new()).expect("second");
    assert_eq!(
        reg.read().expect("read lock").current_hwm(),
        hwm_after_first
    );
    assert_eq!(
        cat.get_surrogate_for_pk(
            nodedb_types::CollectionKey::from_bare(DatabaseId::DEFAULT, "users"),
            TenantId::new(0),
            b"alice"
        )
        .unwrap(),
        Some(nodedb_types::Surrogate::new(7))
    );
}

fn users_surrogate(cat: &SystemCatalog, pk: &[u8]) -> Option<nodedb_types::Surrogate> {
    cat.get_surrogate_for_pk(
        nodedb_types::CollectionKey::from_bare(DatabaseId::DEFAULT, "users"),
        TenantId::new(0),
        pk,
    )
    .unwrap()
}

/// One batch record replays every binding it carries, and the stats
/// count bindings, not records.
#[test]
fn batch_record_applies_every_entry() {
    let (_dir, cat, reg) = open_test();
    let pks: Vec<Vec<u8>> = (0..2_000u32)
        .map(|i| format!("k{i}").into_bytes())
        .collect();
    let entries: Vec<(u32, &[u8])> = pks
        .iter()
        .enumerate()
        .map(|(i, pk)| (i as u32 + 1, pk.as_slice()))
        .collect();
    let stats = replay_surrogate_records(
        &[batch_record(10, "users", &entries)],
        &cat,
        &reg,
        &TombstoneSet::new(),
    )
    .expect("replay");
    assert_eq!(stats.binds, 2_000);
    assert_eq!(stats.binds_skipped, 0);
    for &(surrogate, pk) in &entries {
        assert_eq!(
            users_surrogate(&cat, pk),
            Some(nodedb_types::Surrogate::new(surrogate))
        );
    }
    assert_eq!(reg.read().expect("read lock").current_hwm(), 2_000);
}

#[test]
fn tombstoned_batch_skips_every_entry() {
    let (_dir, cat, reg) = open_test();
    let mut tombstones = TombstoneSet::new();
    tombstones.insert(
        nodedb_types::CollectionKey::from_bare(DatabaseId::DEFAULT, "users"),
        0,
        50,
    );
    let entries: Vec<(u32, &[u8])> = vec![
        (1, b"a".as_slice()),
        (2, b"b".as_slice()),
        (3, b"c".as_slice()),
    ];
    let stats = replay_surrogate_records(
        &[batch_record(10, "users", &entries)],
        &cat,
        &reg,
        &tombstones,
    )
    .expect("replay");
    assert_eq!(stats.binds, 0);
    assert_eq!(stats.binds_skipped, 3);
    assert_eq!(users_surrogate(&cat, b"a"), None);
}

/// Batches replay in WAL order, so a later binding of a key wins.
#[test]
fn later_batch_overwrites_earlier_binding() {
    let (_dir, cat, reg) = open_test();
    let records = vec![
        batch_record(10, "users", &[(4, b"a".as_slice()), (5, b"b".as_slice())]),
        batch_record(11, "users", &[(9, b"a".as_slice())]),
    ];
    let stats =
        replay_surrogate_records(&records, &cat, &reg, &TombstoneSet::new()).expect("replay");
    assert_eq!(stats.binds, 3);
    assert_eq!(
        users_surrogate(&cat, b"a"),
        Some(nodedb_types::Surrogate::new(9))
    );
    assert_eq!(
        users_surrogate(&cat, b"b"),
        Some(nodedb_types::Surrogate::new(5))
    );
}
