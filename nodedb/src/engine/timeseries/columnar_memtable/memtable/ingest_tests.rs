use super::super::super::types::{ColumnarMemtableConfig, ColumnarSchema, TimeKind};
use super::*;

fn default_config() -> ColumnarMemtableConfig {
    ColumnarMemtableConfig {
        max_memory_bytes: 1024 * 1024,
        hard_memory_limit: 2 * 1024 * 1024,
        max_tag_cardinality: 1000,
    }
}

/// Ingest one `(timestamp, value)` row into a metric-layout memtable.
fn ingest_sample(
    mt: &mut ColumnarMemtable,
    series_id: SeriesId,
    ts: i64,
    value: f64,
) -> IngestResult {
    mt.ingest_row(
        series_id,
        &[ColumnValue::Timestamp(ts), ColumnValue::Float64(value)],
    )
    .expect("a metric row fits the metric layout")
}

#[test]
fn ingest_simple_metric() {
    let mut mt = ColumnarMemtable::new_metric(default_config());
    let result = ingest_sample(&mut mt, 1, 1000, 42.5);
    assert_eq!(result, IngestResult::Ok);
    assert_eq!(mt.row_count(), 1);
    assert_eq!(mt.min_ts(), 1000);
    assert_eq!(mt.max_ts(), 1000);

    let ts_col = mt.column(0).as_timestamps().values();
    assert_eq!(ts_col, &[1000]);
    let val_col = mt.column(1).as_f64().values();
    assert!((val_col[0] - 42.5).abs() < f64::EPSILON);
}

#[test]
fn ingest_multiple_metrics() {
    let mut mt = ColumnarMemtable::new_metric(default_config());
    for i in 0..100 {
        ingest_sample(&mut mt, i % 10, 1000 + i as i64, i as f64);
    }
    assert_eq!(mt.row_count(), 100);
    assert_eq!(mt.series_count(), 10);
    assert_eq!(mt.min_ts(), 1000);
    assert_eq!(mt.max_ts(), 1099);
}

#[test]
fn ingest_row_with_tags() {
    let schema = ColumnarSchema {
        columns: vec![
            ("timestamp".into(), ColumnType::Timestamp(TimeKind::Millis)),
            ("value".into(), ColumnType::Float64),
            ("host".into(), ColumnType::Symbol),
            ("dc".into(), ColumnType::Symbol),
        ],
        timestamp_idx: 0,
        codecs: vec![nodedb_codec::ColumnCodec::Auto; 4],
    };
    let mut mt = ColumnarMemtable::new(schema, default_config());

    let result = mt.ingest_row(
        1,
        &[
            ColumnValue::Timestamp(5000),
            ColumnValue::Float64(99.9),
            ColumnValue::Symbol("prod-1".to_string()),
            ColumnValue::Symbol("us-east".to_string()),
        ],
    );
    assert!(result.is_ok());
    assert_eq!(mt.row_count(), 1);

    // Verify symbol dictionaries were populated.
    let host_dict = mt.symbol_dict(2).unwrap();
    assert_eq!(host_dict.len(), 1);
    assert_eq!(host_dict.get(0), Some("prod-1"));

    let dc_dict = mt.symbol_dict(3).unwrap();
    assert_eq!(dc_dict.get(0), Some("us-east"));
}

#[test]
fn tag_cardinality_breaker() {
    let schema = ColumnarSchema {
        columns: vec![
            ("timestamp".into(), ColumnType::Timestamp(TimeKind::Millis)),
            ("value".into(), ColumnType::Float64),
            ("tag".into(), ColumnType::Symbol),
        ],
        timestamp_idx: 0,
        codecs: vec![nodedb_codec::ColumnCodec::Auto; 3],
    };
    let config = ColumnarMemtableConfig {
        max_tag_cardinality: 5,
        ..default_config()
    };
    let mut mt = ColumnarMemtable::new(schema, config);

    // First 5 unique tags work.
    for i in 0..5 {
        let tag = format!("val-{i}");
        let r = mt.ingest_row(
            i as u64,
            &[
                ColumnValue::Timestamp(1000 + i as i64),
                ColumnValue::Float64(1.0),
                ColumnValue::Symbol(tag.clone()),
            ],
        );
        assert!(r.is_ok());
    }
    assert_eq!(mt.row_count(), 5);

    // 6th unique tag is rejected.
    let r = mt.ingest_row(
        99,
        &[
            ColumnValue::Timestamp(2000),
            ColumnValue::Float64(1.0),
            ColumnValue::Symbol("one-too-many".to_string()),
        ],
    );
    assert!(r.is_err());
    // Row count didn't increase (rolled back).
    assert_eq!(mt.row_count(), 5);
}

#[test]
fn ingest_row_accepts_past_hard_limit() {
    // A row reaching the memtable belongs to an already-committed WAL
    // record. Refusing it would drop a durable write on replay. So
    // `ingest_row` accepts every row regardless of the ceiling. It never
    // returns `Rejected`, and the resident footprint overshoots the hard
    // limit.
    let config = ColumnarMemtableConfig {
        max_memory_bytes: 100,
        hard_memory_limit: 200,
        max_tag_cardinality: 1000,
    };
    let mut mt = ColumnarMemtable::new_metric(config);

    for i in 0..1000 {
        let r = ingest_sample(&mut mt, 1, i, 1.0);
        assert_ne!(
            r,
            IngestResult::Rejected,
            "row {i} must not be rejected — that would drop a durable record on replay"
        );
    }
    assert_eq!(mt.row_count(), 1000, "every row past the limit is retained");
    assert!(
        mt.memory_bytes() >= 200,
        "the footprint is allowed to overshoot the hard limit"
    );
}

#[test]
fn flush_needed_signal() {
    let config = ColumnarMemtableConfig {
        max_memory_bytes: 100,
        hard_memory_limit: 200,
        max_tag_cardinality: 1000,
    };
    let mut mt = ColumnarMemtable::new_metric(config);

    let mut flush_signaled = false;
    for i in 0..100 {
        let r = ingest_sample(&mut mt, 1, i, 1.0);
        if r == IngestResult::FlushNeeded {
            flush_signaled = true;
            break;
        }
    }
    assert!(flush_signaled);
}

#[test]
fn type_mismatch_rejected() {
    let schema = ColumnarSchema {
        columns: vec![
            ("timestamp".into(), ColumnType::Timestamp(TimeKind::Millis)),
            ("value".into(), ColumnType::Float64),
        ],
        timestamp_idx: 0,
        codecs: vec![nodedb_codec::ColumnCodec::Auto; 2],
    };
    let mut mt = ColumnarMemtable::new(schema, default_config());

    let r = mt.ingest_row(
        1,
        &[
            ColumnValue::Timestamp(1000),
            ColumnValue::Int64(42), // Wrong: schema says Float64
        ],
    );
    assert!(r.is_err());
    assert_eq!(mt.row_count(), 0); // Rolled back.
}

/// Partition bounds follow the time column, not a later timestamp column.
#[test]
fn bounds_follow_the_designated_time_column() {
    let mut schema = ColumnarSchema::metric_default();
    schema
        .columns
        .push(("seen_at".into(), ColumnType::Timestamp(TimeKind::Millis)));
    schema.codecs.push(nodedb_codec::ColumnCodec::Auto);
    let mut mt = ColumnarMemtable::new(schema, default_config());
    mt.ingest_row(
        1,
        &[
            ColumnValue::Timestamp(1000),
            ColumnValue::Float64(1.0),
            ColumnValue::Timestamp(9000),
        ],
    )
    .expect("a row fits its schema");
    assert_eq!((mt.min_ts(), mt.max_ts()), (1000, 1000));
}

#[test]
fn missing_symbol_dict_rolls_back_partial_row() {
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
    mt.symbol_dicts.remove(&2);
    let res = mt.ingest_row(
        1,
        &[
            ColumnValue::Timestamp(1000),
            ColumnValue::Float64(42.0),
            ColumnValue::Symbol("prod-1".into()),
        ],
    );
    assert!(res.is_err());
    assert_eq!(mt.row_count(), 0);
    assert!(mt.column(0).as_timestamps().is_empty());
    assert!(mt.column(1).as_f64().is_empty());
}
