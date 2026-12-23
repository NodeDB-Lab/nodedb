use super::*;
use crate::engine::timeseries::columnar_memtable::{
    ColumnData, ColumnValue, ColumnarSchema, TimeKind,
};
use nodedb_types::InstantKind;
use nodedb_types::datetime::NdbDateTime;
use nodedb_types::timeseries::SeriesId;

/// `2020-03-05T10:00:00Z` in epoch milliseconds.
const EARLY_MS: i64 = 1_583_402_400_000;

const NAIVE: ColumnType = ColumnType::Timestamp(TimeKind::Instant(InstantKind::Naive));
const UTC: ColumnType = ColumnType::Timestamp(TimeKind::Instant(InstantKind::Utc));
const MILLIS: ColumnType = ColumnType::Timestamp(TimeKind::Millis);

fn early() -> NdbDateTime {
    NdbDateTime::from_micros(EARLY_MS * 1_000)
}

/// A one-row memtable whose time column has the given type.
fn memtable_with_time_column(ty: ColumnType) -> ColumnarMemtable {
    let schema = ColumnarSchema {
        columns: vec![
            ("captured_at".into(), ty),
            ("v".into(), ColumnType::Float64),
        ],
        timestamp_idx: 0,
        codecs: vec![],
    };
    let mut mt = ColumnarMemtable::new(schema, ColumnarMemtableConfig::default());
    let series: SeriesId = 1;
    mt.ingest_row(
        series,
        &[ColumnValue::Timestamp(EARLY_MS), ColumnValue::Float64(1.5)],
    )
    .expect("ingest one row");
    mt
}

/// A memtable time cell is reissued as the value its kind denotes.
#[test]
fn a_memtable_time_cell_is_typed_by_its_kind() {
    let mt = memtable_with_time_column(NAIVE);
    assert_eq!(
        memtable_cell(&mt, 0, NAIVE, 0).expect("in range"),
        Value::NaiveDateTime(early())
    );
    let mt = memtable_with_time_column(UTC);
    assert_eq!(
        memtable_cell(&mt, 0, UTC, 0).expect("in range"),
        Value::DateTime(early())
    );
    let mt = memtable_with_time_column(MILLIS);
    assert_eq!(
        memtable_cell(&mt, 0, MILLIS, 0).expect("an integer"),
        Value::Integer(EARLY_MS)
    );
}

/// A partition time cell is reissued as the value its kind denotes.
#[test]
fn a_partition_time_cell_is_typed_by_its_kind() {
    let data = ColumnData::Timestamp(vec![EARLY_MS].into());
    let dicts = HashMap::new();
    assert_eq!(
        read_partition_cell(&data, NAIVE, 0, &dicts, 0).expect("in range"),
        Value::NaiveDateTime(early())
    );
    assert_eq!(
        read_partition_cell(&data, UTC, 0, &dicts, 0).expect("in range"),
        Value::DateTime(early())
    );
    assert_eq!(
        read_partition_cell(&data, MILLIS, 0, &dicts, 0).expect("an integer"),
        Value::Integer(EARLY_MS)
    );
}

/// A millisecond count outside the instant range is an error, never a
/// silently wrong cell.
#[test]
fn an_out_of_range_instant_cell_is_an_error() {
    let data = ColumnData::Timestamp(vec![i64::MAX].into());
    assert!(read_partition_cell(&data, NAIVE, 0, &HashMap::new(), 0).is_err());
}
