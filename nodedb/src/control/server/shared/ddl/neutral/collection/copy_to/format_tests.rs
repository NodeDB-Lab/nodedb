use nodedb_types::Value;

use super::*;
use crate::control::server::response_shape::types::DdlColType;

/// Columns `b, a` with `a` missing in the second row.
fn shaped() -> ShapedRows {
    let mut first = ShapedRow::new();
    first.insert("b".to_string(), Value::Integer(1));
    first.insert("a".to_string(), Value::String("x".to_string()));
    let mut second = ShapedRow::new();
    second.insert("b".to_string(), Value::Integer(2));
    ShapedRows::from_rows(
        vec!["b".to_string(), "a".to_string()],
        vec![DdlColType::Int8, DdlColType::Text],
        vec![first, second],
    )
}

#[test]
fn ndjson_keeps_column_order_and_writes_missing_cells_as_null() {
    let bytes = serialize_rows(&shaped(), &CopyFormat::Ndjson, ',', false).expect("ndjson");
    assert_eq!(
        String::from_utf8(bytes).expect("utf8"),
        "{\"b\":1,\"a\":\"x\"}\n{\"b\":2,\"a\":null}\n"
    );
}

#[test]
fn json_array_keeps_column_order() {
    let bytes = serialize_rows(&shaped(), &CopyFormat::JsonArray, ',', false).expect("json");
    assert_eq!(
        String::from_utf8(bytes).expect("utf8"),
        "[{\"b\":1,\"a\":\"x\"},{\"b\":2,\"a\":null}]"
    );
}

#[test]
fn csv_header_and_fields_follow_column_order() {
    let bytes = serialize_rows(&shaped(), &CopyFormat::Csv, ',', true).expect("csv");
    assert_eq!(String::from_utf8(bytes).expect("utf8"), "b,a\n1,x\n2,\n");
}

#[test]
fn csv_header_names_the_columns_of_an_empty_result() {
    let empty = ShapedRows::from_rows(
        vec!["b".to_string(), "a".to_string()],
        vec![DdlColType::Int8, DdlColType::Text],
        Vec::new(),
    );
    let bytes = serialize_rows(&empty, &CopyFormat::Csv, ',', true).expect("csv");
    assert_eq!(String::from_utf8(bytes).expect("utf8"), "b,a\n");
}
