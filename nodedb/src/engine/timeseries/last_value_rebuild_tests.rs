use super::*;
use crate::engine::timeseries::columnar_memtable::TimeKind;
use nodedb_types::columnar::schema::{TS_SERIES, TS_SYSTEM};

fn schema() -> ColumnarSchema {
    ColumnarSchema {
        columns: vec![
            ("ts".into(), ColumnType::Timestamp(TimeKind::Millis)),
            ("a".into(), ColumnType::Float64),
            ("b".into(), ColumnType::Float64),
            (TS_SYSTEM.into(), ColumnType::Int64),
            (TS_SERIES.into(), ColumnType::Int64),
        ],
        timestamp_idx: 0,
        codecs: vec![nodedb_codec::ColumnCodec::Auto; 5],
    }
}

fn batch(rows: &[(i64, f64, f64, i64, i64)]) -> Vec<ColumnData> {
    vec![
        ColumnData::Timestamp(rows.iter().map(|r| r.0).collect()),
        ColumnData::Float64(rows.iter().map(|r| r.1).collect()),
        ColumnData::Float64(rows.iter().map(|r| r.2).collect()),
        ColumnData::Int64(rows.iter().map(|r| r.3).collect()),
        ColumnData::Int64(rows.iter().map(|r| r.4).collect()),
    ]
}

/// The newest timestamp wins, a later write wins a tie, and the value
/// is the first float cell that is not NaN.
#[test]
fn the_rebuild_keeps_the_row_a_live_update_keeps() {
    let mut scan = LastValueScan::new();
    let first = batch(&[
        (200, 1.0, 9.0, 5, 1),
        (100, 2.0, 9.0, 6, 1),
        (50, 3.0, 9.0, 7, 2),
    ]);
    scan.fold("p1", &schema(), &first, 3).expect("fold");
    let second = batch(&[(200, f64::NAN, 4.0, 8, 1)]);
    scan.fold("memtable", &schema(), &second, 1).expect("fold");
    let cache = scan.into_cache(10);

    let one = cache.get(1).expect("series 1");
    assert_eq!((one.ts, one.value, one.ordinal), (200, 4.0, 8));
    let two = cache.get(2).expect("series 2");
    assert_eq!((two.ts, two.value, two.ordinal), (50, 3.0, 7));
    assert!(cache.all_at(9).is_err(), "no version older than the build");
    assert_eq!(cache.all_at(10).expect("reachable").len(), 2);
}

#[test]
fn rows_without_a_series_column_are_refused() {
    let mut columns = batch(&[(1, 1.0, 1.0, 1, 1)]);
    columns.pop();
    let mut short = schema();
    short.columns.pop();
    short.codecs.pop();
    assert!(LastValueScan::new().fold("p", &short, &columns, 1).is_err());
}

/// Ordinal `0` would lose a tie to an older write, so a missing or short
/// `_ts_system` column is an error and never a default.
#[test]
fn rows_without_their_ordinal_are_refused() {
    let mut no_ordinal_schema = schema();
    no_ordinal_schema.columns.remove(3);
    no_ordinal_schema.codecs.remove(3);
    let mut no_ordinal = batch(&[(1, 1.0, 1.0, 1, 1)]);
    no_ordinal.remove(3);
    let refused = LastValueScan::new().fold("p", &no_ordinal_schema, &no_ordinal, 1);
    assert!(matches!(
        refused,
        Err(crate::Error::SegmentCorrupted { .. })
    ));

    let rows = batch(&[(1, 1.0, 1.0, 1, 1)]);
    let refused = LastValueScan::new().fold("p", &schema(), &rows, 2);
    assert!(matches!(
        refused,
        Err(crate::Error::SegmentCorrupted { .. })
    ));
}

#[test]
fn a_short_float_column_is_refused() {
    let mut rows = batch(&[(1, 1.0, 1.0, 1, 1), (2, 2.0, 2.0, 2, 1)]);
    rows[2] = ColumnData::Float64(vec![1.0]);
    let refused = LastValueScan::new().fold("p", &schema(), &rows, 2);
    assert!(matches!(
        refused,
        Err(crate::Error::SegmentCorrupted { .. })
    ));
}
