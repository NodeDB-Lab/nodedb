use crate::engine::timeseries::columnar_memtable::{ColumnType, TimeKind};

use super::*;

fn partition() -> TsPartitionColumns {
    TsPartitionColumns {
        schema: ColumnarSchema {
            columns: vec![
                ("ts".into(), ColumnType::Timestamp(TimeKind::Millis)),
                ("dropped".into(), ColumnType::Float64),
                ("value".into(), ColumnType::Float64),
            ],
            timestamp_idx: 0,
            codecs: Vec::new(),
        },
        columns: vec![
            Some(ColumnData::Timestamp(vec![1, 2].into())),
            Some(ColumnData::Float64(vec![9.0, 9.0].into())),
            Some(ColumnData::Float64(vec![1.0, 2.0].into())),
        ],
        sym_dicts: HashMap::new(),
    }
}

#[test]
fn a_column_the_current_schema_lacks_is_dropped() {
    let current = ColumnarSchema {
        columns: vec![
            ("ts".into(), ColumnType::Timestamp(TimeKind::Millis)),
            ("value".into(), ColumnType::Float64),
        ],
        timestamp_idx: 0,
        codecs: Vec::new(),
    };
    let (schema, data, _) =
        project(partition(), Some(&current), Path::new("ts-x")).expect("projects");
    let names: Vec<&str> = schema.columns.iter().map(|(n, _)| n.as_str()).collect();
    assert_eq!(names, vec!["ts", "value"]);
    assert_eq!(schema.timestamp_idx, 0);
    assert_eq!(data.len(), 2);
}

#[test]
fn without_a_current_schema_every_column_is_kept() {
    let (schema, data, _) = project(partition(), None, Path::new("ts-x")).expect("projects");
    assert_eq!(schema.columns.len(), 3);
    assert_eq!(data.len(), 3);
}

/// A partition written with the segment key is rewritten with it, and the
/// rewritten copy reads back with it.
#[test]
fn an_encrypted_partition_rewrites_with_the_segment_key() {
    use crate::engine::timeseries::columnar_memtable::{ColumnarMemtable, ColumnarMemtableConfig};

    let kek = nodedb_wal::crypto::WalEncryptionKey::from_bytes(&[0x42u8; 32]).expect("key");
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
    let mut meta = ColumnarSegmentWriter::new(dir.path())
        .write_partition("ts-enc", &drain.view(), 0, 1, Some(&kek))
        .expect("write");
    meta.state = PartitionState::Sealed;
    let entry = PartitionEntry {
        meta,
        dir_name: "ts-enc".to_string(),
    };

    let rewritten = rewrite_partition(dir.path(), &entry, None, Some(&kek), &[]).expect("rewrites");
    assert_eq!(rewritten.row_count, 10);
    assert_eq!(rewritten.state, PartitionState::Sealed);
    let read = read_ts_partition(&dir.path().join("ts-enc"), "test", Some(&kek))
        .expect("the rewritten copy reads with the key");
    assert_eq!(read.schema.columns.len(), 2);
    assert!(!dir.path().join("old-ts-enc").exists());
    assert!(!dir.path().join("rewrite-ts-enc").exists());
}

#[test]
fn the_timestamp_column_is_always_kept() {
    let current = ColumnarSchema {
        columns: vec![("value".into(), ColumnType::Float64)],
        timestamp_idx: 0,
        codecs: Vec::new(),
    };
    let (schema, _, _) = project(partition(), Some(&current), Path::new("ts-x")).expect("projects");
    let names: Vec<&str> = schema.columns.iter().map(|(n, _)| n.as_str()).collect();
    assert_eq!(names, vec!["ts", "value"]);
    assert_eq!(schema.timestamp_idx, 0);
}
