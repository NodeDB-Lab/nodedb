use super::*;
use crate::engine::timeseries::columnar_memtable::TimeKind;

fn schema() -> ColumnarSchema {
    ColumnarSchema {
        columns: vec![
            ("ts".into(), ColumnType::Timestamp(TimeKind::Millis)),
            ("host".into(), ColumnType::Symbol),
            ("v".into(), ColumnType::Float64),
        ],
        timestamp_idx: 0,
        codecs: Vec::new(),
    }
}

fn values() -> [ColumnValue; 3] {
    [
        ColumnValue::Timestamp(1_000),
        ColumnValue::Symbol("a".into()),
        ColumnValue::Float64(1.0),
    ]
}

/// One row keys one series in every database: a series catalog belongs
/// to its collection, so a moved or restored row keeps its series.
#[test]
fn a_row_keys_the_same_series_in_every_database() {
    let (schema, values) = (schema(), values());
    let key = |db: u64, measurement: &str| {
        row_series_key(DatabaseId::new(db), measurement, &schema, &values)
            .expect("measurement of this database")
    };
    let in_default = key(0, "cpu");
    assert_eq!(in_default, key(1024, "1024/cpu"));
    assert_eq!(in_default, key(1025, "1025/cpu"));
    assert_eq!(in_default, key(1025, "cpu"));
    assert_eq!(
        in_default,
        SeriesKey::new("cpu", vec![("host".into(), "a".into())])
    );
}

#[test]
fn a_measurement_of_another_database_is_refused() {
    let (schema, values) = (schema(), values());
    for (db, measurement) in [(1024, "1025/cpu"), (0, "1024/cpu"), (1024, "1024/a/b")] {
        assert!(
            row_series_key(DatabaseId::new(db), measurement, &schema, &values).is_err(),
            "{db} {measurement}"
        );
    }
}
