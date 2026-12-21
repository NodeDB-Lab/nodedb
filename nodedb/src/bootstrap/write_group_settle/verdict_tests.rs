use super::*;
use crate::types::{DatabaseId, TenantId, VShardId};
use crate::wal::manager::{NO_APPLY_KEY, WalManager};
use crate::wal::{WriteGroup, WriteGroupRecord};
use nodedb_physical::physical_plan::{RedoSumTargets, ResolvedSumTarget};

fn scan_with(seen: bool, closed: bool) -> GroupScan {
    let mut scan = GroupScan::default();
    if seen {
        scan.parts = Some(2);
        scan.seen.insert(
            1,
            (
                9,
                super::super::scan::RecordHome {
                    tenant_id: TenantId::new(1),
                    vshard_id: VShardId::new(0),
                    database_id: DatabaseId::DEFAULT,
                    apply_key: NO_APPLY_KEY,
                    event_source: 0,
                    commit_hlc: 0,
                },
            ),
        );
    }
    if closed {
        scan.closed = Some((1, false));
    }
    scan
}

#[test]
fn a_stored_write_set_or_a_part_makes_the_install_complete() {
    assert_eq!(redo_verdict(true, None), RedoVerdict::Complete);
    assert_eq!(
        redo_verdict(true, Some(&scan_with(false, false))),
        RedoVerdict::Complete
    );
    assert_eq!(
        redo_verdict(false, Some(&scan_with(true, false))),
        RedoVerdict::Complete
    );
    assert_eq!(
        redo_verdict(false, Some(&scan_with(false, true))),
        RedoVerdict::Complete
    );
}

#[test]
fn no_write_set_and_no_part_is_never_durable() {
    assert_eq!(redo_verdict(false, None), RedoVerdict::NeverDurable);
    assert_eq!(
        redo_verdict(false, Some(&scan_with(false, false))),
        RedoVerdict::NeverDurable
    );
}

/// A Calvin slice's record: it carries no boundary, and boot replays it
/// with no validate.
fn redo(targets: Vec<RedoSumTargets>) -> RedoRecord {
    RedoRecord {
        version: 1,
        ops: Vec::new(),
        calvin_stamp: Some(crate::wal::CalvinStamp {
            epoch: 1,
            position: 0,
            vshard_id: 0,
            mirror_database: None,
        }),
        cross_shard_applied: None,
        row_sources: Vec::new(),
        publishes: Vec::new(),
        row_changes: Vec::new(),
        user_roles: Vec::new(),
        sum_targets: targets,
        pins: Default::default(),
    }
}

fn targets() -> Vec<RedoSumTargets> {
    vec![RedoSumTargets {
        collection: "charges".into(),
        resolved: vec![ResolvedSumTarget::new(
            "balances",
            "a1",
            nodedb_types::Surrogate::new(5),
        )],
    }]
}

/// Only a record that folds sums and whose group holds no part gets the
/// never-durable verdict. A record with no targets, a record with a
/// part and a record with a stored write set do not.
#[test]
fn only_a_folding_record_with_nothing_stored_is_never_durable() {
    let dir = tempfile::tempdir().expect("tempdir");
    let wal = WalManager::open_for_testing(&dir.path().join("w.wal")).expect("wal");
    let appender = wal
        .appender(NO_APPLY_KEY)
        .with_event_source(crate::event::EventSource::User);
    let (t, v, d) = (TenantId::new(1), VShardId::new(0), DatabaseId::DEFAULT);
    let group = |group: WriteGroup| WriteGroupRecord {
        schemas: Vec::new(),
        group,
        ops: Vec::new(),
        redo: None,
    };
    let origin = |record: &RedoRecord| {
        let lsn = appender
            .append_transaction_redo(t, v, d, record)
            .expect("redo");
        appender
            .append_write_group(t, v, d, &group(WriteGroup::announcing(lsn.as_u64())))
            .expect("announce");
        lsn.as_u64()
    };
    let cut = origin(&redo(targets()));
    let plain = origin(&redo(Vec::new()));
    let parted = origin(&redo(targets()));
    let captured = origin(&redo(targets()));
    appender
        .append_write_group(t, v, d, &group(WriteGroup::part_of(parted, 1, 1)))
        .expect("part");
    wal.sync().expect("sync");

    let records = wal.replay().expect("replay");
    let scanned = WalGroups::scan(&records).expect("scan");
    let verdicts =
        never_durable_redos(&records, &scanned, &HashSet::from([captured])).expect("verdicts");
    assert_eq!(verdicts.iter().collect::<Vec<_>>(), vec![cut]);
    assert!(!verdicts.contains(plain));
}

/// A record with no outcome that is no Calvin slice and has no
/// boundary fails the boot: the WAL lost records below it.
#[test]
fn a_record_with_no_outcome_and_no_boundary_fails_the_boot() {
    let dir = tempfile::tempdir().expect("tempdir");
    let wal = WalManager::open_for_testing(&dir.path().join("w.wal")).expect("wal");
    let appender = wal
        .appender(NO_APPLY_KEY)
        .with_event_source(crate::event::EventSource::User);
    let mut record = redo(Vec::new());
    record.calvin_stamp = None;
    let lsn = appender
        .append_transaction_redo(
            TenantId::new(1),
            VShardId::new(0),
            DatabaseId::DEFAULT,
            &record,
        )
        .expect("redo");
    wal.sync().expect("sync");
    let records = wal.replay().expect("replay");
    let scanned = WalGroups::scan(&records).expect("scan");
    let error = never_durable_redos(&records, &scanned, &HashSet::new()).expect_err("no boundary");
    assert!(error.to_string().contains(&format!("lsn {}", lsn.as_u64())));
}
