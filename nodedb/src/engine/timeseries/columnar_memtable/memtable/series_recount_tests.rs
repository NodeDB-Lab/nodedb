use super::super::super::types::{ColumnValue, ColumnarMemtableConfig, ColumnarSchema, TimeKind};
use super::*;

fn schema() -> ColumnarSchema {
    ColumnarSchema {
        columns: vec![
            ("ts".into(), ColumnType::Timestamp(TimeKind::Millis)),
            ("host".into(), ColumnType::Symbol),
            ("note".into(), ColumnType::Text),
            ("value".into(), ColumnType::Float64),
            (
                nodedb_types::columnar::schema::TS_SERIES.into(),
                ColumnType::Int64,
            ),
        ],
        timestamp_idx: 0,
        codecs: Vec::new(),
    }
}

fn key(host: &str) -> SeriesKey {
    SeriesKey::new("cpu", vec![("host".into(), host.into())])
}

#[test]
fn a_recount_counts_the_series_of_the_rows_held() {
    let mut mt = ColumnarMemtable::new(schema(), ColumnarMemtableConfig::default());
    let known = vec![(11, key("a")), (22, key("b"))];
    for (series, host, note) in [(11, "a", "x"), (22, "b", "y"), (11, "a", "z")] {
        mt.ingest_row(
            series,
            &[
                ColumnValue::Timestamp(1_000),
                ColumnValue::Symbol(host.into()),
                ColumnValue::Symbol(note.into()),
                ColumnValue::Float64(1.0),
                ColumnValue::Int64(0),
            ],
        )
        .expect("ingest");
    }
    assert_eq!(mt.series_count(), 2);
    mt.recount_series(&known);
    assert_eq!(mt.series_count(), 2, "the stored series ids are counted");
    let mut ids = mt.series_ids();
    ids.sort_unstable();
    assert_eq!(ids, vec![11, 22]);
}

/// Without `_ts_series`, the key is the measurement and the `Symbol`
/// cells. A `Text` field with a distinct value per row adds no series.
#[test]
fn a_recount_without_series_ids_keys_on_symbol_cells_only() {
    let mut no_ids = schema();
    no_ids
        .columns
        .retain(|(name, _)| name != nodedb_types::columnar::schema::TS_SERIES);
    let mut mt = ColumnarMemtable::new(no_ids, ColumnarMemtableConfig::default());
    let known = vec![(11, key("a")), (22, key("b"))];
    for (series, host, note) in [(11, "a", "x"), (22, "b", "y"), (11, "a", "z")] {
        mt.ingest_row(
            series,
            &[
                ColumnValue::Timestamp(1_000),
                ColumnValue::Symbol(host.into()),
                ColumnValue::Symbol(note.into()),
                ColumnValue::Float64(1.0),
            ],
        )
        .expect("ingest");
    }
    mt.recount_series(&known);
    let mut ids = mt.series_ids();
    ids.sort_unstable();
    assert_eq!(ids, vec![11, 22], "the note field adds no series");
}
