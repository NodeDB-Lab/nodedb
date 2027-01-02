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

#[test]
fn csv_quotes_empty_string_whitespace_and_newlines_while_null_stays_empty() {
    let make_row = |id: i64, body: Value| {
        let mut r = ShapedRow::new();
        r.insert("id".to_string(), Value::Integer(id));
        r.insert("body".to_string(), body);
        r
    };
    let rows = ShapedRows::from_rows(
        vec!["id".to_string(), "body".to_string()],
        vec![DdlColType::Int8, DdlColType::Text],
        vec![
            make_row(1, Value::String("a\nb".to_string())),
            make_row(2, Value::String(String::new())),
            make_row(3, Value::Null),
            make_row(4, Value::String(" ".to_string())),
            make_row(5, Value::String("NULL".to_string())),
        ],
    );
    let bytes = serialize_rows(&rows, &CopyFormat::Csv, ',', true).expect("csv");
    assert_eq!(
        String::from_utf8(bytes).expect("utf8"),
        "id,body\n1,\"a\nb\"\n2,\"\"\n3,\n4,\" \"\n5,NULL\n"
    );
}
