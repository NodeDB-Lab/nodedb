use super::*;
use crate::engine::timeseries::columnar_memtable::{
    ColumnType, ColumnValue, ColumnarMemtable, ColumnarMemtableConfig, ColumnarSchema, TimeKind,
};
use crate::engine::timeseries::columnar_segment::ColumnarSegmentWriter;
use tempfile::TempDir;

fn test_config() -> ColumnarMemtableConfig {
    ColumnarMemtableConfig {
        max_memory_bytes: 10 * 1024 * 1024,
        hard_memory_limit: 20 * 1024 * 1024,
        max_tag_cardinality: 1000,
    }
}

fn make_tagged_memtable() -> ColumnarMemtable {
    let schema = ColumnarSchema {
        columns: vec![
            ("timestamp".into(), ColumnType::Timestamp(TimeKind::Millis)),
            ("value".into(), ColumnType::Float64),
            ("host".into(), ColumnType::Symbol),
            ("region".into(), ColumnType::Symbol),
        ],
        timestamp_idx: 0,
        codecs: vec![nodedb_codec::ColumnCodec::Auto; 4],
    };
    let mut mt = ColumnarMemtable::new(schema, test_config());
    let hosts = ["prod-web-01", "prod-web-02", "prod-api-01", "staging-01"];
    let regions = ["us-east-1", "us-west-2", "eu-west-1"];
    for i in 0..20 {
        mt.ingest_row(
            i as u64,
            &[
                ColumnValue::Timestamp(1000 + i as i64),
                ColumnValue::Float64(i as f64),
                ColumnValue::Symbol(hosts[i % hosts.len()].to_string()),
                ColumnValue::Symbol(regions[i % regions.len()].to_string()),
            ],
        )
        .unwrap();
    }
    mt
}

#[test]
fn tag_values_from_memtable_basic() {
    let mt = make_tagged_memtable();
    let hosts = tag_values_from_memtable(&mt, "host");
    assert_eq!(hosts.len(), 4);
    assert_eq!(hosts[0], "prod-api-01"); // Sorted.
    assert_eq!(hosts[3], "staging-01");
}

#[test]
fn tag_column_names_lists_symbols() {
    let mt = make_tagged_memtable();
    let names = tag_column_names(&mt);
    assert_eq!(names, vec!["host", "region"]);
}

#[test]
fn tag_values_from_partition_roundtrip() {
    let tmp = TempDir::new().unwrap();
    let mt = make_tagged_memtable();
    let drain = {
        let mut mt = mt;
        mt.drain()
    };

    let writer = ColumnarSegmentWriter::new(tmp.path());
    writer
        .write_partition("ts-tags", &drain.view(), 86_400_000, 0, None)
        .unwrap();

    let part_dir = tmp.path().join("ts-tags");
    let hosts = tag_values_from_partition(&part_dir, "host", None).unwrap();
    assert_eq!(hosts.len(), 4);

    let regions = tag_values_from_partition(&part_dir, "region", None).unwrap();
    assert_eq!(regions.len(), 3);
}

#[test]
fn tag_values_from_an_encrypted_partition() {
    let kek = nodedb_wal::crypto::WalEncryptionKey::from_bytes(&[0x42u8; 32]).unwrap();
    let tmp = TempDir::new().unwrap();
    let mut mt = make_tagged_memtable();
    let drain = mt.drain();
    ColumnarSegmentWriter::new(tmp.path())
        .write_partition("ts-tags", &drain.view(), 86_400_000, 0, Some(&kek))
        .unwrap();

    let part_dir = tmp.path().join("ts-tags");
    let hosts = tag_values_from_partition(&part_dir, "host", Some(&kek)).unwrap();
    assert_eq!(hosts.len(), 4);
    assert!(tag_values_from_partition(&part_dir, "host", None).is_err());
}

#[test]
fn merge_values() {
    let a = vec!["us-east-1".into(), "us-west-2".into()];
    let b = vec!["eu-west-1".into(), "us-east-1".into()]; // overlap
    let merged = merge_tag_values(&[a, b]);
    assert_eq!(merged, vec!["eu-west-1", "us-east-1", "us-west-2"]);
}

#[test]
fn prefix_filter() {
    let values: Vec<String> = vec![
        "prod-web-01".into(),
        "prod-web-02".into(),
        "prod-api-01".into(),
        "staging-01".into(),
    ];
    let filtered = tag_values_with_prefix(&values, "prod-web");
    assert_eq!(filtered, vec!["prod-web-01", "prod-web-02"]);
}

#[test]
fn nonexistent_column() {
    let mt = make_tagged_memtable();
    let values = tag_values_from_memtable(&mt, "nonexistent");
    assert!(values.is_empty());
}
