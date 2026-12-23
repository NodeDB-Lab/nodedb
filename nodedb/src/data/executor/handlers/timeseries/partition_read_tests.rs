use super::*;
use crate::engine::timeseries::columnar_memtable::{
    ColumnType, ColumnValue, ColumnarMemtable, ColumnarMemtableConfig, TimeKind,
};
use crate::engine::timeseries::columnar_segment::ColumnarSegmentWriter;
use crate::engine::timeseries::columnar_segment::test_partition::write_ramp_partition as write_metric_partition;

/// The column files batch through the core's reader. A batched read gives
/// the plain read's columns, on an encrypted partition too. A kernel with
/// no io_uring exercises the fallback instead.
#[test]
fn a_batched_read_matches_a_plain_read() {
    let kek = WalEncryptionKey::from_bytes(&[0x42u8; 32]).expect("key");
    let dir = tempfile::tempdir().expect("tempdir");
    let mut memtable = ColumnarMemtable::new_metric(ColumnarMemtableConfig::default());
    for i in 0..10 {
        memtable
            .ingest_row(
                1,
                &[
                    ColumnValue::Timestamp(1_000 + i),
                    ColumnValue::Float64(i as f64),
                ],
            )
            .expect("row");
    }
    ColumnarSegmentWriter::new(dir.path())
        .write_partition("ts-enc", &memtable.drain().view(), 0, 1, Some(&kek))
        .expect("write");
    let part = dir.path().join("ts-enc");
    let reader = RefCell::new(UringReader::new());
    let metrics = IoMetrics::default();
    let io = PartitionIo {
        reader: &reader,
        priority: Priority::Normal,
        metrics: &metrics,
    };

    let batched = read_ts_partition_on_core(&part, "test", Some(&kek), Some(io)).expect("batch");
    let plain = read_ts_partition(&part, "test", Some(&kek)).expect("plain");

    for (batched, plain) in batched.columns.iter().zip(&plain.columns) {
        match (batched, plain) {
            (Some(ColumnData::Timestamp(a)), Some(ColumnData::Timestamp(b))) => {
                assert_eq!(a, b);
            }
            (Some(ColumnData::Float64(a)), Some(ColumnData::Float64(b))) => {
                assert_eq!(a, b);
            }
            other => panic!("columns differ in shape: {other:?}"),
        }
    }
}

/// A schema that names no time column refuses the read. Every scan calls
/// `as_timestamps` on the column it names, which panics a core.
#[test]
fn a_schema_without_a_time_column_is_refused_as_corruption() {
    let dir = tempfile::tempdir().expect("tempdir");
    let part = write_metric_partition(dir.path(), "ts-0001", 5);
    let schema_path = part.join("schema.json");
    let schema = std::fs::read_to_string(&schema_path).expect("read schema");
    assert!(schema.contains("\"type\":\"timestamp\""), "{schema}");
    std::fs::write(
        &schema_path,
        schema.replace("\"type\":\"timestamp\"", "\"type\":\"int64\""),
    )
    .expect("write schema");

    let result = read_ts_partition(&part, "test", None);

    assert!(matches!(
        result,
        Err(crate::Error::SegmentCorrupted { ref detail }) if detail.contains("not a time column")
    ));
}

/// A column shorter than the time column refuses the read. Every row
/// emitter indexes it by a row of the time column.
#[test]
fn a_short_column_is_refused_as_corruption() {
    let dir = tempfile::tempdir().expect("tempdir");
    let full = write_metric_partition(dir.path(), "ts-full", 10);
    let short = write_metric_partition(dir.path(), "ts-short", 3);
    std::fs::copy(
        short.join(column_file_name("value")),
        full.join(column_file_name("value")),
    )
    .expect("swap column");

    assert!(matches!(
        read_ts_partition(&full, "test", None),
        Err(crate::Error::SegmentCorrupted { .. })
    ));
}

#[test]
fn unequal_columns_name_the_short_column() {
    let schema = ColumnarSchema {
        columns: vec![
            ("ts".into(), ColumnType::Timestamp(TimeKind::Millis)),
            ("v".into(), ColumnType::Float64),
        ],
        timestamp_idx: 0,
        codecs: Vec::new(),
    };
    let columns = vec![
        Some(ColumnData::Timestamp(vec![1, 2].into())),
        Some(ColumnData::Float64(vec![1.0].into())),
    ];
    let detail = partition_shape_error(&schema, &columns).expect("unequal");
    assert!(detail.contains("'v'"), "{detail}");
}

/// Two consecutive corrupt reads quarantine the partition under its
/// collection. A success between them clears the strike.
#[test]
fn corrupt_reads_charge_the_quarantine_registry() {
    let quarantine = PartitionQuarantine {
        registry: Arc::new(QuarantineRegistry::new()),
        scope: CollectionScope::new(1, 2, "metrics"),
    };
    let part = Path::new("/data/ts/ts-0001");
    let corrupt = || -> crate::Result<()> {
        Err(crate::Error::SegmentCorrupted {
            detail: "bad column".into(),
        })
    };
    let key = quarantine.key_of(part);

    assert!(account_partition_read(Some(&quarantine), part, corrupt()).is_err());
    account_partition_read(Some(&quarantine), part, Ok(())).expect("clean read");
    assert!(account_partition_read(Some(&quarantine), part, corrupt()).is_err());
    assert!(!quarantine.registry.is_quarantined(&key));

    let second = account_partition_read(Some(&quarantine), part, corrupt());
    assert!(quarantine.registry.is_quarantined(&key));
    assert!(matches!(
        second,
        Err(crate::Error::SegmentCorrupted { ref detail })
            if detail.contains("quarantined") && detail.contains("bad column")
    ));
}

#[test]
fn other_errors_charge_no_strike() {
    let quarantine = PartitionQuarantine {
        registry: Arc::new(QuarantineRegistry::new()),
        scope: CollectionScope::new(1, 2, "metrics"),
    };
    let part = Path::new("/data/ts/ts-0001");
    for _ in 0..2 {
        let other = account_partition_read::<()>(
            Some(&quarantine),
            part,
            Err(crate::Error::Internal {
                detail: "divide by zero".into(),
            }),
        );
        assert!(matches!(other, Err(crate::Error::Internal { .. })));
    }
    assert!(!quarantine.registry.is_quarantined(&quarantine.key_of(part)));
}

#[test]
fn a_partition_without_a_schema_is_refused_as_corruption() {
    let dir = tempfile::tempdir().expect("tempdir");
    let result = read_ts_partition(dir.path(), "test", None);
    assert!(matches!(result, Err(crate::Error::SegmentCorrupted { .. })));
}

/// A partition written with the segment key reads back with the same key,
/// and does not read without it.
#[test]
fn an_encrypted_partition_reads_with_the_segment_key() {
    use crate::engine::timeseries::columnar_memtable::{ColumnarMemtable, ColumnarMemtableConfig};
    use crate::engine::timeseries::columnar_segment::ColumnarSegmentWriter;

    let kek = WalEncryptionKey::from_bytes(&[0x42u8; 32]).expect("key");
    let dir = tempfile::tempdir().expect("tempdir");
    let mut memtable = ColumnarMemtable::new_metric(ColumnarMemtableConfig {
        max_memory_bytes: 10 * 1024 * 1024,
        hard_memory_limit: 20 * 1024 * 1024,
        max_tag_cardinality: 1000,
    });
    for i in 0..10 {
        memtable
            .ingest_row(
                1,
                &[
                    crate::engine::timeseries::columnar_memtable::ColumnValue::Timestamp(1_000 + i),
                    crate::engine::timeseries::columnar_memtable::ColumnValue::Float64(i as f64),
                ],
            )
            .expect("metric row");
    }
    let drain = memtable.drain();
    ColumnarSegmentWriter::new(dir.path())
        .write_partition("ts-enc", &drain.view(), 0, 1, Some(&kek))
        .expect("write");
    let part_dir = dir.path().join("ts-enc");

    let read = read_ts_partition(&part_dir, "test", Some(&kek)).expect("reads with the key");
    assert_eq!(read.columns.len(), read.schema.columns.len());
    let timestamps = read.columns[read.schema.timestamp_idx]
        .as_ref()
        .expect("timestamp column");
    assert_eq!(timestamps.len(), 10);

    assert!(
        read_ts_partition(&part_dir, "test", None).is_err(),
        "an encrypted partition does not read without the key"
    );
}

#[test]
fn a_listed_partition_without_a_directory_is_refused_as_corruption() {
    let dir = tempfile::tempdir().expect("tempdir");
    let result = read_ts_partition(&dir.path().join("ts-0001"), "test", None);
    assert!(matches!(
        result,
        Err(crate::Error::SegmentCorrupted { ref detail }) if detail.contains("directory is missing")
    ));
}
