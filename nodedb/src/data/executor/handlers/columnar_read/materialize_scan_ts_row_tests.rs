use super::*;
use nodedb_types::columnar::schema::{TS_SYSTEM, TS_VALID_UNTIL};

fn columns(names: &[&str]) -> Vec<(String, ColumnType)> {
    names
        .iter()
        .map(|n| ((*n).to_string(), ColumnType::Int64))
        .collect()
}

fn emit(shape: RowShape, col_idx: usize, ordinal: i64) -> Option<Value> {
    shape
        .emitted_value(col_idx, "c", || Ok(TsCell::Int(ordinal)), || Ok(ordinal))
        .expect("emitted value")
}

#[test]
fn plain_rows_drop_the_system_stamp() {
    let cols = columns(&["ts", "v", TS_SYSTEM]);
    let shape = RowShape::of(&cols, Some(2));
    assert!(!shape.bitemporal);
    let ordinal = nodedb_types::ms_to_ordinal_upper(1_000) - 7;
    assert_eq!(emit(shape, 2, ordinal), None);
    assert_eq!(emit(shape, 1, 42), Some(Value::Integer(42)));
}

#[test]
fn bitemporal_rows_show_the_stamp_as_milliseconds() {
    let cols = columns(&["ts", TS_SYSTEM, TS_VALID_FROM, TS_VALID_UNTIL]);
    let shape = RowShape::of(&cols, Some(1));
    assert!(shape.bitemporal);
    let ordinal = nodedb_types::ms_to_ordinal_upper(1_000) - 7;
    assert_eq!(emit(shape, 1, ordinal), Some(Value::Integer(1_000)));
}
