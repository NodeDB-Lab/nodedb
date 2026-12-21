use nodedb_wal::record::WalRecordArgs;

use super::*;
use crate::event::cdc::position::{ChangePositionMarker, ReplicatedPosition};

fn record(record_type: RecordType, lsn: u64, vshard: u32) -> WalRecord {
    let payload = match record_type {
        RecordType::ChangePosition => ChangePositionMarker {
            apply_key: 0xAB,
            position: ReplicatedPosition {
                epoch: 3,
                group_id: 7,
                log_index: 100 + lsn,
            },
        }
        .to_bytes()
        .to_vec(),
        _ => vec![1],
    };
    WalRecord::new(WalRecordArgs {
        record_type: record_type as u32,
        lsn,
        tenant_id: 1,
        vshard_id: vshard,
        database_id: 0,
        payload,
        encryption_key: None,
        preamble_bytes: None,
    })
    .expect("build record")
}

#[test]
fn a_record_takes_its_header_vshard_and_a_marker_takes_none() {
    let records = vec![
        record(RecordType::ChangePosition, 10, 4),
        record(RecordType::Put, 11, 4),
    ];
    let stamps = RecordStamps::from_wal(&records);
    assert_eq!(
        stamps.get(11),
        Some(WriteStamp {
            vshard: VShardId::new(4),
            lsn: Lsn::new(11),
        })
    );
    assert_eq!(stamps.get(10), None, "a marker writes no row");
}

#[test]
fn resolve_keeps_an_unregistered_stamp() {
    let stamps = RecordStamps::default();
    let stamp = WriteStamp {
        vshard: VShardId::new(2),
        lsn: Lsn::new(5),
    };
    assert_eq!(stamps.resolve(stamp), stamp);
}
