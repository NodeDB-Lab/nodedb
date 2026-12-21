use super::*;
use tempfile::TempDir;

use crate::types::{DatabaseId, TenantId, VShardId};
use crate::wal::RedoSubRecord;
use crate::wal::manager::WalManager;

fn open_wal(dir: &TempDir) -> WalManager {
    WalManager::open(dir.path(), false).expect("open wal")
}

/// A redo record with one sub-record and the Calvin stamp `stamp`.
fn redo_record(stamp: Option<CalvinStamp>) -> RedoRecord {
    RedoRecord {
        version: 1,
        ops: vec![RedoSubRecord {
            record_type: nodedb_wal::record::RecordType::Put as u32,
            payload: vec![1, 2, 3],
        }],
        calvin_stamp: stamp,
        cross_shard_applied: None,
        row_sources: Vec::new(),
        publishes: Vec::new(),
        row_changes: Vec::new(),
        user_roles: Vec::new(),
        sum_targets: Vec::new(),
        pins: Default::default(),
    }
}

fn append_redo(wal: &WalManager, vshard: u32, record: &RedoRecord) {
    wal.appender(crate::wal::manager::NO_APPLY_KEY)
        .with_event_source(crate::event::EventSource::User)
        .append_transaction_redo(
            TenantId::new(0),
            VShardId::new(vshard),
            DatabaseId::DEFAULT,
            record,
        )
        .expect("append redo");
}

/// Append the stamped redo record of the Calvin slice at
/// `(epoch, position)` on `vshard`.
fn append_stamped(wal: &WalManager, vshard: u32, epoch: u64, position: u32) {
    let stamp = CalvinStamp {
        epoch,
        position,
        vshard_id: vshard,
        mirror_database: None,
    };
    append_redo(wal, vshard, &redo_record(Some(stamp)));
}

/// A mirrored slice's record and a local slice's record with the same
/// numbers recover into separate ledgers, with the saved state merged
/// into the mirror's, and a snapshot install of the group clears both.
#[test]
fn a_mirrored_marker_recovers_apart_from_a_local_one() {
    let dir = TempDir::new().unwrap();
    let wal = open_wal(&dir);
    append_stamped(&wal, 1, 6, 0);
    let mirrored = CalvinStamp {
        epoch: 6,
        position: 3,
        vshard_id: 1,
        mirror_database: Some(1024),
    };
    append_redo(&wal, 1, &redo_record(Some(mirrored)));
    wal.sync().unwrap();
    let catalog_dir = TempDir::new().unwrap();
    let catalog = empty_catalog(&catalog_dir);
    catalog
        .save_calvin_applied(vec![
            crate::control::security::catalog::calvin_applied::StoredCalvinApplied {
                mirror_database: Some(1024),
                vshard_id: 1,
                fully_applied_epoch: NOT_YET_APPLIED_EPOCH,
                tail: [(4, 1)].into_iter().collect(),
            },
        ])
        .unwrap();

    let recovered = recover_all_applied(&wal, &catalog, &|_| None).unwrap();
    assert_eq!(
        recovered.by_vshard[&1].applied_tail,
        [(6, 0)].into_iter().collect()
    );
    assert_eq!(
        recovered.by_mirror[&(1024, 1)].applied_tail,
        [(4, 1), (6, 3)].into_iter().collect()
    );

    wal.appender(crate::wal::manager::NO_APPLY_KEY)
        .append_snapshot_installed(8)
        .unwrap();
    wal.sync().unwrap();
    let empty_dir = TempDir::new().unwrap();
    let cleared = recover_all_applied(&wal, &empty_catalog(&empty_dir), &|_| Some(8)).unwrap();
    assert!(cleared.by_mirror[&(1024, 1)].applied_tail.is_empty());
    assert!(cleared.by_vshard[&1].applied_tail.is_empty());
}

/// The recovered state of `vshard` alone, from a catalog with nothing
/// saved. `group_id` is the data group of `vshard`, when known. A vShard
/// with no marker recovers as `AppliedRecovery::empty()`.
fn recover_vshard(wal: &WalManager, vshard: u32, group_id: Option<u64>) -> AppliedRecovery {
    let catalog = crate::control::security::catalog::SystemCatalog::open_in_memory().unwrap();
    let group_of = |v: u32| if v == vshard { group_id } else { None };
    recover_all_applied(wal, &catalog, &group_of)
        .unwrap()
        .by_vshard
        .remove(&vshard)
        .unwrap_or_else(AppliedRecovery::empty)
}

#[test]
fn greenfield_returns_sentinel_and_empty_tail() {
    let dir = TempDir::new().unwrap();
    let wal = open_wal(&dir);
    let rec = recover_vshard(&wal, 1, None);
    assert_eq!(rec.fully_applied_epoch, NOT_YET_APPLIED_EPOCH);
    assert_eq!(rec.max_applied_epoch, NOT_YET_APPLIED_EPOCH);
    assert!(rec.applied_tail.is_empty());
}

#[test]
fn tail_records_exact_positions_and_max_epoch() {
    let dir = TempDir::new().unwrap();
    let wal = open_wal(&dir);

    // Epoch 5: position 0 applied, position 1 NOT applied. Epoch 2: pos 0.
    append_stamped(&wal, 1, 2, 0);
    append_stamped(&wal, 1, 5, 0);
    // A different vshard (must be ignored).
    append_stamped(&wal, 2, 99, 0);
    wal.sync().unwrap();

    let rec = recover_vshard(&wal, 1, None);
    // The recovery API reports (5,0) applied and (5,1) NOT applied — the
    // exact per-position distinction the old max-epoch collapse destroyed.
    assert!(rec.applied_tail.contains(&(5, 0)), "(5,0) is applied");
    assert!(!rec.applied_tail.contains(&(5, 1)), "(5,1) is NOT applied");
    assert!(rec.applied_tail.contains(&(2, 0)));
    assert_eq!(rec.max_applied_epoch, 5);
    // The watermark stays below E: nothing is proven fully applied yet, so
    // the exact skip lives entirely in the tail.
    assert_eq!(rec.fully_applied_epoch, NOT_YET_APPLIED_EPOCH);
    assert!(rec.fully_applied_epoch == NOT_YET_APPLIED_EPOCH || rec.fully_applied_epoch < 5);

    let rec2 = recover_vshard(&wal, 2, None);
    assert!(rec2.applied_tail.contains(&(99, 0)));
    assert_eq!(rec2.max_applied_epoch, 99);
}

#[test]
fn multi_position_epoch_is_not_collapsed() {
    let dir = TempDir::new().unwrap();
    let wal = open_wal(&dir);
    let vshard = 3u32;

    // Epoch 7 carries two independent positions on this vShard; only
    // position 0 committed before the crash.
    append_stamped(&wal, vshard, 7, 0);
    wal.sync().unwrap();

    let rec = recover_vshard(&wal, vshard, None);
    assert!(rec.applied_tail.contains(&(7, 0)));
    assert!(
        !rec.applied_tail.contains(&(7, 1)),
        "position 1 of epoch 7 must be reported as NOT applied so it is \
         re-applied on restart rather than lost"
    );
}

#[test]
fn only_stamped_transaction_redo_records_mark_positions_applied() {
    let dir = TempDir::new().unwrap();
    let wal = open_wal(&dir);
    let vshard = 4u32;

    append_stamped(&wal, vshard, 1, 0);
    append_stamped(&wal, vshard, 1, 1);
    // A session commit's record carries no stamp, and Calvin recovery
    // ignores it.
    append_redo(&wal, vshard, &redo_record(None));
    wal.sync().unwrap();

    let rec = recover_vshard(&wal, vshard, None);
    assert_eq!(rec.applied_tail, [(1, 0), (1, 1)].into_iter().collect());
    assert_eq!(rec.max_applied_epoch, 1);
}

#[test]
fn saved_state_restores_what_a_truncated_wal_lost() {
    let dir = TempDir::new().unwrap();
    let wal = open_wal(&dir);
    // The WAL still holds only the record written after the checkpoint.
    append_stamped(&wal, 1, 6, 0);
    wal.sync().unwrap();
    let catalog_dir = TempDir::new().unwrap();
    let catalog = crate::control::security::catalog::SystemCatalog::open(
        &catalog_dir.path().join("system.redb"),
    )
    .unwrap();
    catalog
        .save_calvin_applied(vec![
            crate::control::security::catalog::calvin_applied::StoredCalvinApplied {
                mirror_database: None,
                vshard_id: 1,
                fully_applied_epoch: 2,
                tail: [(4, 1)].into_iter().collect(),
            },
        ])
        .unwrap();

    let recovered = recover_all_applied(&wal, &catalog, &|_| None)
        .unwrap()
        .by_vshard;
    let rec = &recovered[&1];
    assert_eq!(rec.fully_applied_epoch, 2);
    assert!(rec.applied_tail.contains(&(4, 1)));
    assert!(rec.applied_tail.contains(&(6, 0)));
    assert_eq!(rec.max_applied_epoch, 6);

    // A vShard with nothing saved and no marker has no history.
    assert!(!recovered.contains_key(&9));
}

fn empty_catalog(dir: &TempDir) -> crate::control::security::catalog::SystemCatalog {
    crate::control::security::catalog::SystemCatalog::open(&dir.path().join("system.redb")).unwrap()
}

/// The one boot pass yields, for every vShard, what a scan of that vShard
/// alone yields.
#[test]
fn one_pass_recovery_matches_per_vshard_scans() {
    let dir = TempDir::new().unwrap();
    let wal = open_wal(&dir);
    let appender = || wal.appender(crate::wal::manager::NO_APPLY_KEY);
    append_stamped(&wal, 1, 1, 0);
    append_stamped(&wal, 2, 1, 1);
    appender().append_snapshot_installed(10).unwrap();
    append_stamped(&wal, 3, 4, 0);
    append_stamped(&wal, 1, 2, 3);
    appender().append_snapshot_installed(20).unwrap();
    append_stamped(&wal, 2, 6, 0);
    wal.sync().unwrap();
    let group_of = |vshard: u32| match vshard {
        1 => Some(10),
        2 => Some(20),
        _ => None,
    };
    let catalog_dir = TempDir::new().unwrap();
    let catalog = empty_catalog(&catalog_dir);

    let all = recover_all_applied(&wal, &catalog, &group_of)
        .unwrap()
        .by_vshard;

    assert_eq!(all.keys().copied().collect::<Vec<_>>(), vec![1, 2, 3]);
    for (vshard, recovered) in &all {
        let alone = recover_vshard(&wal, *vshard, group_of(*vshard));
        assert_eq!(recovered, &alone, "vShard {vshard}");
    }
    assert_eq!(all[&1].applied_tail, [(2, 3)].into_iter().collect());
    assert_eq!(all[&2].applied_tail, [(6, 0)].into_iter().collect());
    assert_eq!(all[&3].applied_tail, [(4, 0)].into_iter().collect());
}

/// A snapshot install record drops the markers of its own group's
/// vShards only.
#[test]
fn a_snapshot_install_record_clears_only_its_group() {
    let dir = TempDir::new().unwrap();
    let wal = open_wal(&dir);
    append_stamped(&wal, 1, 3, 0);
    append_stamped(&wal, 2, 3, 1);
    wal.appender(crate::wal::manager::NO_APPLY_KEY)
        .append_snapshot_installed(8)
        .unwrap();
    append_stamped(&wal, 1, 5, 2);
    wal.sync().unwrap();
    let group_of = |vshard: u32| if vshard == 1 { Some(8) } else { Some(9) };
    let catalog_dir = TempDir::new().unwrap();
    let catalog = empty_catalog(&catalog_dir);

    let all = recover_all_applied(&wal, &catalog, &group_of)
        .unwrap()
        .by_vshard;

    assert_eq!(all[&1].applied_tail, [(5, 2)].into_iter().collect());
    assert_eq!(all[&1].max_applied_epoch, 5);
    assert_eq!(all[&2].applied_tail, [(3, 1)].into_iter().collect());
}

/// A snapshot install of the vShard's group drops every marker before
/// it: the install replaced the storage those positions wrote.
#[test]
fn a_group_snapshot_install_drops_the_markers_before_it() {
    let dir = TempDir::new().unwrap();
    let wal = open_wal(&dir);
    let appender = || wal.appender(crate::wal::manager::NO_APPLY_KEY);
    append_stamped(&wal, 1, 3, 0);
    appender().append_snapshot_installed(8).unwrap();
    append_stamped(&wal, 1, 5, 2);
    appender().append_snapshot_installed(9).unwrap();
    wal.sync().unwrap();

    let in_group = recover_vshard(&wal, 1, Some(8));
    assert_eq!(in_group.applied_tail, [(5, 2)].into_iter().collect());
    assert_eq!(in_group.max_applied_epoch, 5);

    let other_group = recover_vshard(&wal, 1, Some(4));
    assert_eq!(other_group, recover_vshard(&wal, 1, None));
    assert!(other_group.applied_tail.contains(&(3, 0)));
}
