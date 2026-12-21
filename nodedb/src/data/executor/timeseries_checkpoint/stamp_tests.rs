use super::*;

fn named(prefix: u64, lsns: &[u64]) -> ReplayStamp {
    let mut stamp = ReplayStamp::through(prefix);
    for &lsn in lsns {
        stamp = stamp.union(&ReplayStamp::naming(lsn));
    }
    stamp
}

#[test]
fn a_stamp_file_round_trips() {
    let dir = tempfile::tempdir().expect("tempdir");
    let stamp = TsReplayStamp {
        rows: named(5, &[9, 12]),
        truncates: named(0, &[7]),
        partial: PartialRecords::naming(PartialRecord {
            lsn: 20,
            ops_through: 4,
        }),
    };
    write_ts_stamp(dir.path(), &stamp).expect("write");
    assert_eq!(read_ts_stamp(dir.path()).expect("read"), Some(stamp));
    let empty = tempfile::tempdir().expect("tempdir");
    assert_eq!(read_ts_stamp(empty.path()).expect("read"), None);
}

#[test]
fn a_corrupt_stamp_file_is_an_error() {
    let dir = tempfile::tempdir().expect("tempdir");
    std::fs::write(dir.path().join(TS_STAMP_FILE), [9u8, 1, 2]).expect("write");
    assert!(read_ts_stamp(dir.path()).is_err());
    std::fs::write(dir.path().join(TS_STAMP_FILE), []).expect("write");
    assert!(read_ts_stamp(dir.path()).is_err());
}

#[test]
fn the_collection_stamp_is_the_union_of_every_copy() {
    use crate::engine::timeseries::partition_registry::PartitionEntry;

    let dir = tempfile::tempdir().expect("tempdir");
    write_ts_stamp(
        dir.path(),
        &TsReplayStamp {
            rows: named(3, &[]),
            truncates: named(0, &[2]),
            partial: PartialRecords::default(),
        },
    )
    .expect("collection stamp");
    let mut registry =
        PartitionRegistry::new(nodedb_types::timeseries::TieredPartitionConfig::origin_defaults());
    for (name, stamp) in [("ts-a", named(3, &[8])), ("ts-b", named(3, &[6]))] {
        let partition = dir.path().join(name);
        std::fs::create_dir_all(&partition).expect("partition dir");
        write_ts_stamp(
            &partition,
            &TsReplayStamp {
                rows: stamp,
                ..TsReplayStamp::default()
            },
        )
        .expect("partition stamp");
        registry.insert_partition(PartitionEntry {
            meta: nodedb_types::timeseries::PartitionMeta {
                min_ts: 0,
                max_ts: 0,
                row_count: 1,
                size_bytes: 0,
                schema_version: 1,
                state: nodedb_types::timeseries::PartitionState::Sealed,
                interval_ms: 0,
                last_flushed_wal_lsn: 0,
                column_stats: std::collections::HashMap::new(),
                max_system_ts: 0,
                ended_at: None,
            },
            dir_name: name.to_string(),
        });
    }
    let stamp = read_collection_ts_stamp(dir.path(), &registry).expect("union");
    assert_eq!(stamp.rows, named(3, &[6, 8]));
    assert_eq!(stamp.truncates, named(0, &[2]));
}
