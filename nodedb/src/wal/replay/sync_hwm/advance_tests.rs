use nodedb_wal::WalRecord;
use nodedb_wal::record::{RecordType, SyncSeqAdvancePayload};

use super::*;

fn make_record(producer_id: u64, epoch: u64, stream_id: u64, seq: u64) -> WalRecord {
    let payload_bytes = SyncSeqAdvancePayload::new(producer_id, epoch, stream_id, seq)
        .to_bytes()
        .to_vec();
    WalRecord::new(nodedb_wal::WalRecordArgs {
        record_type: RecordType::SyncSeqAdvance as u32,
        lsn: 0,
        tenant_id: 0,
        vshard_id: 0,
        database_id: 0,
        payload: payload_bytes,
        encryption_key: None,
        preamble_bytes: None,
    })
    .expect("WalRecord::new")
}

#[test]
fn empty_records_produces_empty_maps() {
    let (maps, stats) = replay_sync_hwm_records(&[]).unwrap();
    assert!(maps.sync_hwm.is_empty());
    assert!(maps.producer_epoch_floor.is_empty());
    assert_eq!(stats.records, 0);
}

#[test]
fn single_record_populates_maps() {
    let records = [make_record(1, 3, 7, 42)];
    let (maps, stats) = replay_sync_hwm_records(&records).unwrap();
    assert_eq!(maps.sync_hwm.get(&(1, 7)).copied().unwrap_or(0), 42);
    assert_eq!(maps.producer_epoch_floor.get(&1).copied().unwrap_or(0), 3);
    assert_eq!(stats.records, 1);
}

#[test]
fn max_wins_semantics_for_seq() {
    // Two records for the same (producer, stream): higher seq wins.
    let records = [make_record(1, 1, 1, 5), make_record(1, 1, 1, 10)];
    let (maps, _) = replay_sync_hwm_records(&records).unwrap();
    assert_eq!(maps.sync_hwm.get(&(1, 1)).copied().unwrap_or(0), 10);
}

#[test]
fn max_wins_semantics_for_seq_reverse_order() {
    // Higher seq appears first — result must still be max.
    let records = [make_record(1, 1, 1, 10), make_record(1, 1, 1, 3)];
    let (maps, _) = replay_sync_hwm_records(&records).unwrap();
    assert_eq!(maps.sync_hwm.get(&(1, 1)).copied().unwrap_or(0), 10);
}

#[test]
fn max_wins_semantics_for_epoch() {
    // Two producers; epoch should be max per producer.
    let records = [
        make_record(10, 2, 1, 1),
        make_record(10, 7, 1, 2),
        make_record(20, 5, 1, 1),
    ];
    let (maps, stats) = replay_sync_hwm_records(&records).unwrap();
    assert_eq!(maps.producer_epoch_floor.get(&10).copied().unwrap_or(0), 7);
    assert_eq!(maps.producer_epoch_floor.get(&20).copied().unwrap_or(0), 5);
    assert_eq!(stats.records, 3);
}

#[test]
fn multiple_streams_same_producer() {
    let records = [
        make_record(1, 1, 10, 100),
        make_record(1, 1, 20, 200),
        make_record(1, 1, 10, 150),
    ];
    let (maps, _) = replay_sync_hwm_records(&records).unwrap();
    assert_eq!(maps.sync_hwm.get(&(1, 10)).copied().unwrap_or(0), 150);
    assert_eq!(maps.sync_hwm.get(&(1, 20)).copied().unwrap_or(0), 200);
}

#[test]
fn apply_sync_seq_advance_is_max_wins() {
    let mut maps = SyncHwmReplayMaps::default();
    let payload = SyncSeqAdvancePayload::new(5, 3, 9, 50);
    apply_sync_seq_advance(&payload, &mut maps);
    assert_eq!(maps.sync_hwm.get(&(5, 9)).copied().unwrap_or(0), 50);
    // Applying a lower seq should not regress.
    let payload_lower = SyncSeqAdvancePayload::new(5, 3, 9, 20);
    apply_sync_seq_advance(&payload_lower, &mut maps);
    assert_eq!(maps.sync_hwm.get(&(5, 9)).copied().unwrap_or(0), 50);
    // Applying a higher seq should advance.
    let payload_higher = SyncSeqAdvancePayload::new(5, 4, 9, 99);
    apply_sync_seq_advance(&payload_higher, &mut maps);
    assert_eq!(maps.sync_hwm.get(&(5, 9)).copied().unwrap_or(0), 99);
    assert_eq!(maps.producer_epoch_floor.get(&5).copied().unwrap_or(0), 4);
}
