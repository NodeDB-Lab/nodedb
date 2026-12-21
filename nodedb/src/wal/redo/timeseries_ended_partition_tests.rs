use super::*;
use nodedb_types::timeseries::PartitionState;

fn meta() -> PartitionMeta {
    PartitionMeta {
        min_ts: 10,
        max_ts: 20,
        row_count: 2,
        size_bytes: 3,
        schema_version: 1,
        state: PartitionState::Sealed,
        interval_ms: 0,
        last_flushed_wal_lsn: 0,
        column_stats: std::collections::HashMap::new(),
        max_system_ts: 7,
        ended_at: Some(9),
    }
}

#[test]
fn an_ended_partition_round_trips() {
    let redo = TimeseriesEndedPartitionRedo {
        collection: "cpu".into(),
        meta: meta(),
        files: vec![("value.col".into(), vec![1, 2, 3])],
    };
    let bytes = redo.encode().expect("encode");
    let back = TimeseriesEndedPartitionRedo::decode(&bytes).expect("decode");
    assert_eq!(back.collection, "cpu");
    assert_eq!(back.meta.ended_at, Some(9));
    assert_eq!(back.files, redo.files);
    assert!(crate::wal::TimeseriesRestoreRedo::decode(&bytes).is_none());
}
