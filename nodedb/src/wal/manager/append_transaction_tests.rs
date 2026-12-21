use nodedb_physical::physical_plan::RedoOrigin;
use nodedb_wal::WalRecord;
use nodedb_wal::record::RecordType;

use crate::types::{DatabaseId, Lsn, TenantId, VShardId};
use crate::wal::manager::{NO_APPLY_KEY, WalManager};
use crate::wal::{CommitBoundary, RedoBoundaryPiece, RedoRecord, boundaries_in, boundary_of};

const KEY: u64 = 0xB0D;

fn record(calvin: bool) -> RedoRecord {
    RedoRecord {
        version: 1,
        ops: Vec::new(),
        calvin_stamp: calvin.then_some(crate::wal::CalvinStamp {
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
        sum_targets: Vec::new(),
        pins: Default::default(),
    }
}

fn boundary() -> CommitBoundary {
    CommitBoundary {
        origin: RedoOrigin::Commit,
        snapshot_ordinal: Some(3),
        reads: Vec::new(),
        judged_at_ms: 1,
    }
}

fn home() -> (TenantId, VShardId, DatabaseId) {
    (TenantId::new(1), VShardId::new(0), DatabaseId::DEFAULT)
}

/// A piece of a run that failed before its record landed: it names
/// `redo_lsn` and sits at the place a boundary of `count` pieces holds
/// piece `index`.
fn leftover(wal: &WalManager, redo_lsn: u64, index: u32, count: u32) {
    let (t, v, d) = home();
    let piece = RedoBoundaryPiece {
        redo_lsn,
        index,
        count,
        // A whole boundary whose CRC names no payload here.
        bytes: boundary().with_crc(0).to_bytes().expect("encode boundary"),
    };
    wal.appender(NO_APPLY_KEY)
        .append_record(
            RecordType::RedoBoundary,
            t,
            v,
            d,
            &piece.to_bytes().expect("encode piece"),
        )
        .expect("append piece");
}

fn at(records: &[WalRecord], lsn: u64) -> &WalRecord {
    records
        .iter()
        .find(|record| record.header.lsn == lsn)
        .expect("record")
}

/// Only the record of a bounded append carries the apply key. With the
/// record gone, its pieces mark no proposal applied.
#[test]
fn pieces_with_no_record_leave_the_proposal_unapplied() {
    let dir = tempfile::tempdir().expect("tempdir");
    let wal = WalManager::open_for_testing(&dir.path().join("w.wal")).expect("wal");
    let (t, v, d) = home();
    let lsn = wal
        .appender(KEY)
        .with_event_source(crate::event::EventSource::User)
        .append_bounded_transaction_redo_bytes(
            t,
            v,
            d,
            &record(false).to_bytes().expect("encode"),
            boundary(),
        )
        .expect("append");
    wal.appender(NO_APPLY_KEY)
        .append_write_aborted(t, v, d, Lsn::new(lsn.as_u64()))
        .expect("cancel the record");
    wal.sync().expect("sync");
    let records = wal.replay().expect("replay");
    assert!(
        records
            .iter()
            .any(|record| RecordType::from_raw(record.logical_record_type())
                == Some(RecordType::RedoBoundary)),
        "the pieces stay"
    );
    let ledger = crate::control::distributed_applier::ProposalLedger::from_records(&records, 8);
    assert!(ledger.prior(KEY).is_none());
}

/// A complete leftover boundary below a Calvin slice belongs to no
/// record: its CRC names another payload, and a Calvin slice takes no
/// boundary.
#[test]
fn a_leftover_boundary_below_a_calvin_slice_is_ignored() {
    let dir = tempfile::tempdir().expect("tempdir");
    let wal = WalManager::open_for_testing(&dir.path().join("w.wal")).expect("wal");
    let (t, v, d) = home();
    let first = wal.next_lsn().as_u64();
    leftover(&wal, first + 1, 0, 1);
    let lsn = wal
        .appender(KEY)
        .with_event_source(crate::event::EventSource::User)
        .append_transaction_redo(t, v, d, &record(true))
        .expect("calvin record")
        .as_u64();
    assert_eq!(lsn, first + 1, "the slice takes the LSN the piece names");
    wal.sync().expect("sync");
    let records = wal.replay().expect("replay");
    let found = boundaries_in(&records).expect("boundaries");
    assert!(boundary_of(&found, at(&records, lsn)).is_none());
    let scanned = crate::bootstrap::write_group_settle::WalGroups::scan(&records).expect("scan");
    let never_durable = crate::bootstrap::write_group_settle::never_durable_redos(
        &records,
        &scanned,
        &std::collections::HashSet::new(),
    )
    .expect("a Calvin slice needs no boundary");
    assert!(never_durable.judged(lsn).is_none());
}

/// A partial leftover of three pieces and a real boundary of one name
/// the same record. They never merge: the record gets its own.
#[test]
fn a_partial_leftover_does_not_merge_with_a_real_boundary() {
    let dir = tempfile::tempdir().expect("tempdir");
    let wal = WalManager::open_for_testing(&dir.path().join("w.wal")).expect("wal");
    let (t, v, d) = home();
    let first = wal.next_lsn().as_u64();
    let named = first + 3;
    leftover(&wal, named, 0, 3);
    leftover(&wal, named, 1, 3);
    let lsn = wal
        .appender(KEY)
        .with_event_source(crate::event::EventSource::User)
        .append_bounded_transaction_redo_bytes(
            t,
            v,
            d,
            &record(false).to_bytes().expect("encode"),
            boundary(),
        )
        .expect("append")
        .as_u64();
    assert_eq!(lsn, named, "one piece, then the record");
    wal.sync().expect("sync");
    let records = wal.replay().expect("replay");
    let found = boundaries_in(&records).expect("boundaries");
    let stored = boundary_of(&found, at(&records, lsn)).expect("its own boundary");
    assert_eq!(stored.lsns, vec![lsn - 1]);
    assert_eq!(stored.boundary.snapshot_ordinal, Some(3));
}
