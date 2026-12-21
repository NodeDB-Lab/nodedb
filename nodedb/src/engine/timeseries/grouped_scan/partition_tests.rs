use super::*;

fn aggregate(dir: &Path) -> crate::Result<Option<GroupedAggResult>> {
    aggregate_partition(PartitionAggParams {
        partition_dir: dir,
        group_by: &[],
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
