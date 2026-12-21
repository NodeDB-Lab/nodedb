use super::*;
use crate::engine::timeseries::columnar_memtable::{
    ColumnType, ColumnValue, ColumnarMemtable, ColumnarMemtableConfig, TimeKind,
};

const MILLIS: ColumnType = ColumnType::Timestamp(TimeKind::Millis);

fn test_config() -> ColumnarMemtableConfig {
    ColumnarMemtableConfig {
        max_memory_bytes: 10 * 1024 * 1024,
        hard_memory_limit: 20 * 1024 * 1024,
        max_tag_cardinality: 1000,
    }
}

#[test]
fn sort_by_tag_then_timestamp() {
    let schema = ColumnarSchema {
        columns: vec![
            ("timestamp".into(), MILLIS),
            ("value".into(), ColumnType::Float64),
            ("host".into(), ColumnType::Symbol),
        ],
        timestamp_idx: 0,
        codecs: vec![nodedb_codec::ColumnCodec::Auto; 3],
    };
    let mut mt = ColumnarMemtable::new(schema, test_config());

    // Insert rows: host alternates between 0 and 1, timestamps ascending.
    for i in 0..10 {
        let host = if i % 2 == 0 { "prod-1" } else { "prod-2" };
        mt.ingest_row(
            (i % 2) as u64,
            &[
                ColumnValue::Timestamp(1000 + i as i64),
                ColumnValue::Float64(i as f64),
                ColumnValue::Symbol(host.to_string()),
            ],
        )
        .unwrap();
    }
    let drain = mt.drain();

    // Sort by (host, timestamp) — tag-first projection.
    let perm = compute_sort_order(&drain, &[2, 0], &[true, true]);

    // Verify: first 5 rows should all be host=0 (prod-1), next 5 host=1 (prod-2).
    let reordered_hosts = apply_permutation(&drain.columns[2], &perm);
    let hosts = reordered_hosts.as_symbols();
    assert!(hosts[..5].iter().all(|&h| h == hosts[0]));
    assert!(hosts[5..].iter().all(|&h| h == hosts[5]));
    assert_ne!(hosts[0], hosts[5]);
}

#[test]
fn identity_permutation_for_sorted_data() {
    let schema = ColumnarSchema {
        columns: vec![
            ("timestamp".into(), MILLIS),
            ("value".into(), ColumnType::Float64),
        ],
        timestamp_idx: 0,
        codecs: vec![nodedb_codec::ColumnCodec::Auto; 2],
    };
    let mut mt = ColumnarMemtable::new(schema, test_config());
    for i in 0..10 {
        mt.ingest_row(
            1,
            &[ColumnValue::Timestamp(i), ColumnValue::Float64(i as f64)],
        )
        .unwrap();
    }
    let drain = mt.drain();

    let perm = compute_sort_order(&drain, &[0], &[true]);
    assert_eq!(perm, (0..10).collect::<Vec<_>>());
}

#[test]
fn tag_projection_heuristic() {
    let schema = ColumnarSchema {
        columns: vec![
            ("timestamp".into(), MILLIS),
            ("host".into(), ColumnType::Symbol),
        ],
        timestamp_idx: 0,
        codecs: vec![nodedb_codec::ColumnCodec::Auto; 2],
    };

    // Wide time range + tag filter → use tag-first.
    assert!(should_use_tag_projection(&schema, &[(1, 0)], 0.8));
    // Narrow time range → use time-first.
    assert!(!should_use_tag_projection(&schema, &[(1, 0)], 0.1));
    // No tag filter → always time-first.
    assert!(!should_use_tag_projection(&schema, &[], 0.9));
}
