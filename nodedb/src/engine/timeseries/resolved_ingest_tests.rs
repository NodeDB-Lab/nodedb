use super::*;
use crate::engine::timeseries::columnar_memtable::TimeKind;

#[test]
fn a_batch_round_trips_its_rows_and_schema() {
    let batch = ResolvedTsBatch {
        measurement: "cpu".into(),
        columns: vec![
            ("timestamp".into(), ColumnType::Timestamp(TimeKind::Millis)),
            ("host".into(), ColumnType::Symbol),
            ("value".into(), ColumnType::Float64),
        ],
        timestamp_idx: 0,
        drift: TsDriftPolicy::Refuse,
        now_ms: 1_000,
        resolved_bytes: 64,
        emits_events: true,
        rows: vec![ResolvedTsRow {
            line: 0,
            timestamp_ms: 1_000,
            values: vec![
                ColumnValue::Timestamp(1_000),
                ColumnValue::Symbol("a".into()),
                ColumnValue::Float64(1.5),
            ],
            absent: vec![2],
            image: vec![0x80],
        }],
        rejected: 1,
        first_rejection: Some("type conflict on 'value'".into()),
        carried_system: false,
    };
    let bytes = batch.to_bytes().expect("encode batch");
    assert_eq!(
        ResolvedTsBatch::from_bytes(&bytes).expect("decode batch"),
        batch
    );
}

#[test]
fn a_value_fits_only_its_own_column_type() {
    assert!(value_fits(&ColumnValue::Float64(1.0), ColumnType::Float64));
    assert!(!value_fits(&ColumnValue::Float64(1.0), ColumnType::Symbol));
    assert!(!value_fits(
        &ColumnValue::Symbol("x".into()),
        ColumnType::Int64
    ));
    assert!(value_fits(&ColumnValue::Null, ColumnType::Symbol));
    assert!(value_fits(&ColumnValue::Null, ColumnType::Float64));
    assert!(value_fits(&ColumnValue::Null, ColumnType::Int64));
    assert!(value_fits(
        &ColumnValue::Null,
        ColumnType::Timestamp(TimeKind::Millis)
    ));
}

/// A column a row does not name is NULL, never `''`, `0` or 1970-01-01. An
/// engine column holds `0`: the system-time cut reads it.
///
/// Mutation: drop the `is_engine_column` test in `absent_value`.
#[test]
fn an_unnamed_column_is_null_and_an_engine_column_is_zero() {
    for ty in [
        ColumnType::Symbol,
        ColumnType::Float64,
        ColumnType::Int64,
        ColumnType::Timestamp(TimeKind::Millis),
    ] {
        assert_eq!(absent_value("v", ty), ColumnValue::Null);
    }
    assert_eq!(
        absent_value("_ts_system", ColumnType::Int64),
        ColumnValue::Int64(0)
    );
}

/// A NULL cell survives the batch encoding the WAL carries.
#[test]
fn a_null_cell_round_trips() {
    let row = ResolvedTsRow {
        line: 0,
        timestamp_ms: 1_000,
        values: vec![ColumnValue::Timestamp(1_000), ColumnValue::Null],
        absent: vec![1],
        image: Vec::new(),
    };
    let bytes = zerompk::to_msgpack_vec(&row).expect("encode row");
    let back: ResolvedTsRow = zerompk::from_msgpack(&bytes).expect("decode row");
    assert_eq!(back, row);
}
