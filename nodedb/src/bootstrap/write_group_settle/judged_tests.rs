use super::*;
use crate::event::EventSource;
use crate::wal::{CommitBoundary, JudgedRedo, RedoRecord};
use nodedb_physical::physical_plan::RedoOrigin;

fn record() -> RedoRecord {
    RedoRecord {
        version: 1,
        ops: Vec::new(),
        calvin_stamp: None,
        cross_shard_applied: None,
        row_sources: Vec::new(),
        publishes: Vec::new(),
        row_changes: Vec::new(),
        user_roles: Vec::new(),
        sum_targets: Vec::new(),
        pins: Default::default(),
    }
}

/// A committed record, its boundary and its announcement, as the funnel
/// appends them, judged.
fn appended(wal: &WalManager, apply_key: u64) -> JudgedRedo {
    let appender = wal.appender(apply_key).with_event_source(EventSource::User);
    let (t, v, d) = (TenantId::new(1), VShardId::new(0), DatabaseId::DEFAULT);
    let boundary = CommitBoundary {
        origin: RedoOrigin::Commit,
        snapshot_ordinal: None,
        reads: Vec::new(),
        judged_at_ms: 1,
    };
    let payload = record().to_bytes().expect("encode");
    let lsn = appender
        .append_bounded_transaction_redo_bytes(t, v, d, &payload, boundary.clone())
        .expect("redo")
        .as_u64();
    // A boundary this small takes one piece, right below its record.
    let boundary_lsn = lsn - 1;
    let announce = appender
        .append_write_group(
            t,
            v,
            d,
            &WriteGroupRecord {
                schemas: Vec::new(),
                group: WriteGroup::announcing(lsn),
                ops: Vec::new(),
                redo: None,
            },
        )
        .expect("announce")
        .as_u64();
    JudgedRedo {
        lsn,
        tenant_id: 1,
        vshard_id: 0,
        database_id: DatabaseId::DEFAULT.as_u64(),
        apply_key,
        event_source: EventSource::User,
        commit_hlc: 0,
        boundary: boundary.with_crc(crc32c::crc32c(&payload)),
        members: vec![announce, boundary_lsn],
        stored: None,
    }
}

/// A refused record and every record of its start leave the replayed
/// stream. A final refusal's markers carry the apply key, which the
/// proposal ledger counts as the entry's outcome.
#[test]
fn a_refused_record_is_cancelled_with_its_start() {
    const KEY: u64 = 0x5EED;
    let dir = tempfile::tempdir().expect("tempdir");
    let wal = WalManager::open_for_testing(&dir.path().join("w.wal")).expect("wal");
    let judged = appended(&wal, KEY);
    let cancelled: Vec<u64> = std::iter::once(judged.lsn)
        .chain(judged.members.iter().copied())
        .collect();
    let verdict = BootVerdict {
        judged,
        outcome: BootVerdictOutcome::Refused {
            final_refusal: true,
        },
    };
    assert!(close_judged_redos(&wal, &[verdict], &[]).expect("close"));
    let records = wal.replay().expect("replay");
    assert!(
        !records
            .iter()
            .any(|record| cancelled.contains(&record.header.lsn)),
        "no record of the refused write replays"
    );
    let ledger = crate::control::distributed_applier::ProposalLedger::from_records(&records, 8);
    assert!(
        ledger.prior(KEY).is_some(),
        "the refusal is the entry's outcome"
    );
}

/// A passed record's group closes with one part, so the next boot finds
/// it whole and judges it no more.
#[test]
fn a_passed_record_closes_its_group() {
    let dir = tempfile::tempdir().expect("tempdir");
    let wal = WalManager::open_for_testing(&dir.path().join("w.wal")).expect("wal");
    let judged = appended(&wal, NO_APPLY_KEY);
    let lsn = judged.lsn;
    let verdict = BootVerdict {
        judged,
        outcome: BootVerdictOutcome::Passed,
    };
    assert!(close_judged_redos(&wal, &[verdict], &[]).expect("close"));
    let records = wal.replay().expect("replay");
    let scanned = super::super::WalGroups::scan(&records).expect("scan");
    assert!(scanned.groups[&lsn].is_whole());
    let never_durable =
        super::super::never_durable_redos(&records, &scanned, &HashSet::new()).expect("verdicts");
    assert!(never_durable.judged(lsn).is_none());
}
