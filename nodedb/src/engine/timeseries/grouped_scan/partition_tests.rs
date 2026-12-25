use super::*;

fn aggregate(dir: &Path) -> crate::Result<Option<GroupedAggResult>> {
    aggregate_by(dir, &[])
}

fn aggregate_by(dir: &Path, group_by: &[String]) -> crate::Result<Option<GroupedAggResult>> {
    aggregate_partition(PartitionAggParams {
        partition_dir: dir,
        group_by,
        aggregates: &[("count".to_string(), "*".to_string())],
        rls_filters: &[],
        filters: &[],
        time_range: (0, i64::MAX),
        needed_columns: &[],
        bucket_interval_ms: 0,
        uring_reader: None,
        io_priority: None,
        io_metrics: None,
        kek: None,
        added: &[],
    })
}

#[test]
fn a_listed_partition_without_a_directory_refuses_the_aggregate() {
    let dir = tempfile::tempdir().expect("tempdir");
    let result = aggregate(&dir.path().join("ts-0001"));
    assert!(matches!(
        result,
        Err(crate::Error::SegmentCorrupted { ref detail }) if detail.contains("directory is missing")
    ));
}

#[test]
fn a_partition_whose_schema_does_not_read_refuses_the_aggregate() {
    let dir = tempfile::tempdir().expect("tempdir");
    assert!(matches!(
        aggregate(dir.path()),
        Err(crate::Error::SegmentCorrupted { .. })
    ));
}

/// A column shorter than the partition's row count refuses the aggregate.
/// The strategies index it by row, so reading it panics the core.
#[test]
fn a_short_column_refuses_the_aggregate() {
    use crate::engine::timeseries::columnar_segment::test_partition::write_ramp_partition;

    let dir = tempfile::tempdir().expect("tempdir");
    write_ramp_partition(dir.path(), "ts-full", 10);
    write_ramp_partition(dir.path(), "ts-short", 3);
    std::fs::copy(
        dir.path().join("ts-short").join(column_file_name("value")),
        dir.path().join("ts-full").join(column_file_name("value")),
    )
    .expect("swap the column");

    let result = aggregate(&dir.path().join("ts-full"));

    assert!(
        matches!(result, Err(crate::Error::SegmentCorrupted { .. })),
        "{:?}",
        result.map(|_| "aggregated")
    );
}

/// A partition of two rows with the tag `host`, and its directory.
fn write_tagged_partition(base: &Path, host: Option<&str>) -> std::path::PathBuf {
    use crate::engine::timeseries::columnar_memtable::{
        ColumnType, ColumnValue, ColumnarMemtableConfig, ColumnarSchema, TimeKind,
    };
    use crate::engine::timeseries::columnar_segment::ColumnarSegmentWriter;

    let schema = ColumnarSchema {
        columns: vec![
            ("timestamp".into(), ColumnType::Timestamp(TimeKind::Millis)),
            ("host".into(), ColumnType::Symbol),
        ],
        timestamp_idx: 0,
        codecs: vec![nodedb_codec::ColumnCodec::Auto; 2],
    };
    let mut memtable = ColumnarMemtable::new(schema, ColumnarMemtableConfig::default());
    for ts in [1_000, 1_001] {
        let tag = host.map_or(ColumnValue::Null, |host| {
            ColumnValue::Symbol(host.to_string())
        });
        memtable
            .ingest_row(1, &[ColumnValue::Timestamp(ts), tag])
            .expect("row");
    }
    ColumnarSegmentWriter::new(base)
        .write_partition("ts-tagged", &memtable.drain().view(), 0, 1, None)
        .expect("write");
    base.join("ts-tagged")
}

/// Grouping by a tag whose dictionary file is lost is an error. Rejects one
/// NULL group that holds every row.
#[test]
fn a_lost_dictionary_refuses_the_group_by() {
    let group_by = ["host".to_string()];
    let dir = tempfile::tempdir().expect("tempdir");
    let partition = write_tagged_partition(dir.path(), Some("a"));
    assert!(aggregate_by(&partition, &group_by).is_ok());
    std::fs::remove_file(partition.join(symbol_file_name("host"))).expect("lose the file");
    assert!(matches!(
        aggregate_by(&partition, &group_by),
        Err(crate::Error::SegmentCorrupted { ref detail }) if detail.contains("host")
    ));

    // A tag that is NULL in every row needs no dictionary.
    let dir = tempfile::tempdir().expect("tempdir");
    let partition = write_tagged_partition(dir.path(), None);
    let _ = std::fs::remove_file(partition.join(symbol_file_name("host")));
    assert!(aggregate_by(&partition, &group_by).is_ok());
}
