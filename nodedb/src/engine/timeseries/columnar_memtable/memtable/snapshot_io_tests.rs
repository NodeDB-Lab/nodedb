use super::super::super::snapshot::ColumnSnapshot;
use super::super::super::types::{ColumnData, ColumnType, ColumnValue, TimeKind};
use super::*;

fn default_config() -> ColumnarMemtableConfig {
    ColumnarMemtableConfig {
        max_memory_bytes: 1024 * 1024,
        hard_memory_limit: 2 * 1024 * 1024,
        max_tag_cardinality: 1000,
    }
}

#[test]
fn snapshot_roundtrip_empty_memtable() {
    let mt = ColumnarMemtable::new_metric(default_config());
    let snap = mt.export_snapshot();
    let bytes = zerompk::to_msgpack_vec(&snap).expect("serialize");
    let snap2: MemtableSnapshot = zerompk::from_msgpack(&bytes).expect("deserialize");
    let mt2 = ColumnarMemtable::from_snapshot(snap2, default_config()).expect("from_snapshot");
    assert_eq!(mt2.row_count(), 0);
    assert!(mt2.is_empty());
    assert_eq!(mt2.schema().columns.len(), 2);
    assert_eq!(mt2.schema().timestamp_idx, 0);
}

#[test]
fn snapshot_roundtrip_multi_column_with_symbol_tags() {
    let schema = ColumnarSchema {
        columns: vec![
            ("timestamp".into(), ColumnType::Timestamp(TimeKind::Millis)),
            ("value".into(), ColumnType::Float64),
            ("host".into(), ColumnType::Symbol),
        ],
        timestamp_idx: 0,
        codecs: vec![nodedb_codec::ColumnCodec::Auto; 3],
    };
    let mut mt = ColumnarMemtable::new(schema, default_config());

    for i in 0..5u64 {
        mt.ingest_row(
            i,
            &[
                ColumnValue::Timestamp(1000 + i as i64),
                ColumnValue::Float64(i as f64 * 1.5),
                ColumnValue::Symbol(format!("host-{i}")),
            ],
        )
        .expect("ingest");
    }
    // Also re-use an existing host to verify symbol dict cardinality.
    mt.ingest_row(
        99,
        &[
            ColumnValue::Timestamp(2000),
            ColumnValue::Float64(99.0),
            ColumnValue::Symbol("host-0".to_string()),
        ],
    )
    .expect("ingest existing host");

    let expected_row_count = mt.row_count();
    let expected_min_ts = mt.min_ts();
    let expected_max_ts = mt.max_ts();
    let expected_schema_cols: Vec<(String, ColumnType)> = mt.schema().columns.clone();
    let expected_ts_idx = mt.schema().timestamp_idx;
    let expected_dict_len = mt.symbol_dict(2).map(|d| d.len()).unwrap_or(0);

    let snap = mt.export_snapshot();
    let bytes = zerompk::to_msgpack_vec(&snap).expect("serialize");
    let snap2: MemtableSnapshot = zerompk::from_msgpack(&bytes).expect("deserialize");
    let mt2 = ColumnarMemtable::from_snapshot(snap2, default_config()).expect("from_snapshot");

    assert_eq!(mt2.row_count(), expected_row_count);
    assert_eq!(mt2.min_ts(), expected_min_ts);
    assert_eq!(mt2.max_ts(), expected_max_ts);
    assert_eq!(mt2.schema().columns, expected_schema_cols);
    assert_eq!(mt2.schema().timestamp_idx, expected_ts_idx);

    // Verify symbol dict was faithfully restored.
    let dict2 = mt2.symbol_dict(2).expect("host dict present");
    assert_eq!(dict2.len(), expected_dict_len);
    assert_eq!(dict2.get(0), Some("host-0"));

    // Verify column data lengths match.
    for i in 0..3 {
        assert_eq!(mt2.column(i).len(), expected_row_count as usize);
    }
}

/// The time kind survives the snapshot round trip for every kind.
#[test]
fn snapshot_roundtrip_keeps_time_kind() {
    for kind in [
        TimeKind::Millis,
        TimeKind::Instant(nodedb_types::InstantKind::Naive),
        TimeKind::Instant(nodedb_types::InstantKind::Utc),
    ] {
        let schema = ColumnarSchema {
            columns: vec![
                ("ts".into(), ColumnType::Timestamp(kind)),
                ("value".into(), ColumnType::Float64),
            ],
            timestamp_idx: 0,
            codecs: vec![nodedb_codec::ColumnCodec::Auto; 2],
        };
        let mt = ColumnarMemtable::new(schema, default_config());
        let snap = mt.export_snapshot();
        let bytes = zerompk::to_msgpack_vec(&snap).expect("serialize");
        let snap2: MemtableSnapshot = zerompk::from_msgpack(&bytes).expect("deserialize");
        let mt2 = ColumnarMemtable::from_snapshot(snap2, default_config()).expect("from_snapshot");
        assert_eq!(mt2.schema().columns[0].1, ColumnType::Timestamp(kind));
    }
}

#[test]
fn a_dictionary_encoded_column_for_a_symbol_schema_type_is_refused() {
    // The schema type `Symbol` builds a `Symbol` column. A dictionary-encoded
    // column would stop the partition writer and the grouped filter.
    let snap = MemtableSnapshot {
        schema_columns: vec![
            ("timestamp".into(), ColumnType::Timestamp(TimeKind::Millis)),
            ("tag".into(), ColumnType::Symbol),
        ],
        timestamp_idx: 0,
        columns: vec![
            ColumnSnapshot::Timestamp {
                values: vec![1000, 2000, 3000],
                valid: None,
            },
            ColumnSnapshot::DictEncoded {
                ids: vec![0, 1, 0],
                dictionary: vec!["alpha".to_string(), "beta".to_string()],
                valid: vec![true, true, true],
            },
        ],
        symbol_dicts: vec![],
        series_row_counts: vec![],
        row_count: 3,
        min_ts: 1000,
        max_ts: 3000,
    };

    let result = ColumnarMemtable::from_snapshot(snap, default_config());
    assert!(
        matches!(result, Err(crate::Error::BadRequest { .. })),
        "expected BadRequest for a column with the wrong encoding"
    );
}

#[test]
fn a_column_whose_encoding_matches_its_schema_type_is_accepted() {
    let snap = MemtableSnapshot {
        schema_columns: vec![
            ("timestamp".into(), ColumnType::Timestamp(TimeKind::Millis)),
            ("tag".into(), ColumnType::Symbol),
            ("value".into(), ColumnType::Float64),
        ],
        timestamp_idx: 0,
        columns: vec![
            ColumnSnapshot::Timestamp {
                values: vec![1000, 2000],
                valid: None,
            },
            ColumnSnapshot::Symbol(vec![0, 1]),
            ColumnSnapshot::Float64 {
                values: vec![1.0, 2.0],
                valid: None,
            },
        ],
        symbol_dicts: vec![],
        series_row_counts: vec![],
        row_count: 2,
        min_ts: 1000,
        max_ts: 2000,
    };

    let mt = ColumnarMemtable::from_snapshot(snap, default_config()).expect("from_snapshot");
    assert_eq!(mt.row_count(), 2);
    assert!(matches!(mt.column(1), ColumnData::Symbol(_)));
}

#[test]
fn snapshot_from_invalid_column_lengths_returns_error() {
    // row_count says 3 but timestamp column has only 2 rows → mismatch.
    let snap = MemtableSnapshot {
        schema_columns: vec![
            ("timestamp".into(), ColumnType::Timestamp(TimeKind::Millis)),
            ("value".into(), ColumnType::Float64),
        ],
        timestamp_idx: 0,
        columns: vec![
            ColumnSnapshot::Timestamp {
                values: vec![1000, 2000],
                valid: None,
            }, // 2 rows
            ColumnSnapshot::Float64 {
                values: vec![1.0, 2.0, 3.0],
                valid: None,
            }, // 3 rows — mismatch
        ],
        symbol_dicts: vec![],
        series_row_counts: vec![],
        row_count: 3,
        min_ts: 1000,
        max_ts: 2000,
    };
    let result = ColumnarMemtable::from_snapshot(snap, default_config());
    assert!(
        matches!(result, Err(crate::Error::BadRequest { .. })),
        "expected BadRequest error on length mismatch"
    );
}

/// A NULL number and a NULL time cell stay NULL through a snapshot, and a
/// stored `0` stays a value. Rejects `Some(0)` for the NULL cells.
///
/// Mutation: export `valid: None` from `ColumnData::Int64`.
#[test]
fn null_number_cells_survive_a_snapshot() {
    let kind = TimeKind::Millis;
    let schema = ColumnarSchema {
        columns: vec![
            ("ts".into(), ColumnType::Timestamp(kind)),
            ("n".into(), ColumnType::Int64),
            ("at".into(), ColumnType::Timestamp(kind)),
            ("f".into(), ColumnType::Float64),
        ],
        timestamp_idx: 0,
        codecs: vec![nodedb_codec::ColumnCodec::Auto; 4],
    };
    let mut mt = ColumnarMemtable::new(schema, default_config());
    let null = ColumnValue::Null;
    mt.ingest_row(
        1,
        &[ColumnValue::Timestamp(1), null.clone(), null.clone(), null],
    )
    .expect("a row of NULL cells");
    mt.ingest_row(
        1,
        &[
            ColumnValue::Timestamp(2),
            ColumnValue::Int64(0),
            ColumnValue::Timestamp(0),
            ColumnValue::Float64(0.0),
        ],
    )
    .expect("a row of zeros");
    let bytes = zerompk::to_msgpack_vec(&mt.export_snapshot()).expect("serialize");
    let snap: MemtableSnapshot = zerompk::from_msgpack(&bytes).expect("deserialize");
    let back = ColumnarMemtable::from_snapshot(snap, default_config()).expect("from_snapshot");
    for column in 1..4 {
        assert!(back.column(column).is_null(0), "column {column} row 0");
        assert!(!back.column(column).is_null(1), "column {column} row 1");
    }
}
