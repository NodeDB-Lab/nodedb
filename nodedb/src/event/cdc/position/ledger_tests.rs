use super::*;

fn position(log_index: u64) -> ReplicatedPosition {
    ReplicatedPosition {
        epoch: 0,
        group_id: 3,
        log_index,
    }
}

fn raft(log_index: u64) -> Option<ReplicatedPosition> {
    Some(position(log_index))
}

#[test]
fn records_and_reads_back_a_position() {
    let ledger = ChangePositionLedger::new(8);
    assert!(!ledger.is_replicated());
    ledger.record(100, position(7));
    assert!(ledger.is_replicated());
    assert_eq!(ledger.get(100), raft(7));
    assert_eq!(ledger.get(101), None);
}

fn record(record_type: RecordType, lsn: u64, apply_key: u64, payload: Vec<u8>) -> WalRecord {
    WalRecord::new_stamped(
        nodedb_wal::record::WalRecordArgs {
            record_type: record_type as u32,
            lsn,
            tenant_id: 1,
            vshard_id: 0,
            database_id: 0,
            payload,
            encryption_key: None,
            preamble_bytes: None,
        },
        nodedb_wal::record::RecordStamp {
            apply_key,
            event_source: nodedb_wal::NO_EVENT_SOURCE,
            commit_hlc: 0,
            system_ordinal: nodedb_wal::NO_SYSTEM_ORDINAL,
        },
    )
    .expect("build WAL record")
}

#[test]
fn recovery_links_each_keyed_record_to_its_marker() {
    let marker = |apply_key, log_index| {
        ChangePositionMarker {
            apply_key,
            position: position(log_index),
        }
        .to_bytes()
        .to_vec()
    };
    let records = vec![
        record(RecordType::ChangePosition, 1, 0, marker(0xA, 40)),
        record(RecordType::Put, 2, 0xA, b"row".to_vec()),
        record(RecordType::Put, 3, 0, b"local".to_vec()),
        record(RecordType::ChangePosition, 4, 0, marker(0xB, 41)),
        record(RecordType::Put, 5, 0xB, b"row".to_vec()),
        record(RecordType::Put, 6, 0xB, b"row".to_vec()),
    ];
    let ledger = ChangePositionLedger::new(16);
    assert_eq!(ledger.recover(&records), 3);
    assert!(ledger.is_replicated());
    assert_eq!(ledger.get(2), raft(40));
    assert_eq!(ledger.get(3), None);
    assert_eq!(ledger.get(5), raft(41));
    assert_eq!(ledger.get(6), raft(41));
    // The markers themselves name no event.
    assert_eq!(ledger.get(1), None);
}

#[test]
fn a_record_dates_by_its_commit_hlc() {
    let ledger = ChangePositionLedger::new(2);
    ledger.record_commit_hlc(10, 7_000_000);
    assert_eq!(ledger.commit_hlc(10), Some(7_000_000));
    assert_eq!(ledger.commit_hlc(11), None);
    let stamped = WalRecord::new_stamped(
        nodedb_wal::record::WalRecordArgs {
            record_type: RecordType::Put as u32,
            lsn: 12,
            tenant_id: 1,
            vshard_id: 0,
            database_id: 0,
            payload: b"row".to_vec(),
            encryption_key: None,
            preamble_bytes: None,
        },
        nodedb_wal::record::RecordStamp {
            apply_key: 0,
            event_source: nodedb_wal::NO_EVENT_SOURCE,
            commit_hlc: 9_000_000,
            system_ordinal: nodedb_wal::NO_SYSTEM_ORDINAL,
        },
    )
    .expect("build WAL record");
    ledger.recover(&[stamped]);
    assert_eq!(ledger.commit_hlc(12), Some(9_000_000));
}

#[test]
fn capacity_evicts_the_lowest_lsn() {
    let ledger = ChangePositionLedger::new(2);
    ledger.record(30, position(3));
    ledger.record(10, position(1));
    ledger.record(20, position(2));
    assert_eq!(ledger.len(), 2);
    assert_eq!(ledger.get(10), None);
    assert_eq!(ledger.get(20), raft(2));
    assert_eq!(ledger.get(30), raft(3));
}
