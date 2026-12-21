use nodedb_types::columnar::{ColumnDef, ColumnType};
use nodedb_types::{NdbDateTime, NdbDuration};

use super::*;

fn growing_values() -> Vec<Value> {
    vec![
        Value::Null,
        Value::Bool(true),
        Value::Integer(i64::MIN),
        Value::Float(f64::MIN_POSITIVE),
        Value::DateTime(NdbDateTime::from_micros(i64::MAX)),
        Value::NaiveDateTime(NdbDateTime::from_micros(i64::MIN)),
        Value::Duration(NdbDuration::from_micros(i64::MIN + 1)),
        Value::Decimal(rust_decimal::Decimal::MAX),
        Value::String("s".repeat(300)),
        Value::Uuid("01234567-89ab-cdef-0123-456789abcdef".into()),
        Value::Bytes(vec![1; 70_000]),
        Value::Vector(vec![1.5f32; 9].into()),
        Value::Set(vec![Value::Integer(1); 20]),
        Value::Range {
            start: Some(Box::new(Value::Integer(1))),
            end: None,
            inclusive: true,
        },
        Value::Record {
            table: "t".into(),
            id: "i".into(),
        },
    ]
}

/// Every value encodes within its bound, alone and nested.
#[test]
fn every_value_encodes_within_its_bound() {
    let mut values = growing_values();
    values.push(Value::Array(growing_values()));
    values.push(Value::Object(
        growing_values()
            .into_iter()
            .enumerate()
            .map(|(index, value)| (format!("f{index}"), value))
            .collect(),
    ));
    for value in &values {
        let image = zerompk::to_msgpack_vec(value).expect("encode");
        assert!(
            image.len() <= value_bound(value),
            "{value:?}: {} bytes over a bound of {}",
            image.len(),
            value_bound(value)
        );
    }
}

fn schema() -> ColumnarSchema {
    ColumnarSchema::new(vec![
        ColumnDef::required("id", ColumnType::Int64).with_primary_key(),
        ColumnDef::nullable("s", ColumnType::String),
    ])
    .expect("schema")
}

#[test]
fn a_columnar_row_over_the_limit_refuses_and_names_its_key() {
    let schema = schema();
    let within = [Value::Integer(7), Value::String("s".repeat(1024))];
    check_columnar_row("events", &schema, &within).expect("a small row");
    let over = [
        Value::Integer(7),
        Value::String("s".repeat(MAX_ROW_IMAGE_BYTES)),
    ];
    let error = check_columnar_row("events", &schema, &over).expect_err("refused");
    let detail = error.to_string();
    assert!(detail.contains("id=7"), "{detail}");
}

/// A row whose bound is over the limit but whose image is not stores.
#[test]
fn a_row_measures_exactly_past_its_bound() {
    let schema = schema();
    let fill = MAX_ROW_IMAGE_BYTES - 64;
    let row = [Value::Integer(7), Value::String("s".repeat(fill))];
    let names = schema.columns.iter().map(|column| column.name.as_str());
    let bound = names
        .zip(row.iter())
        .map(|(name, value)| field_bound(name, value))
        .fold(VALUE_HEADERS, usize::saturating_add);
    assert!(bound > MAX_ROW_IMAGE_BYTES, "{bound}");
    check_columnar_row("events", &schema, &row).expect("the image is within the limit");
}

#[test]
fn a_vector_row_over_the_limit_refuses() {
    let fields = HashMap::from([("note".to_string(), Value::String("n".into()))]);
    check_vector_row("docs", || "1".into(), "embedding", 16, &fields, 16).expect("a small row");
    check_vector_row(
        "docs",
        || "1".into(),
        "embedding",
        MAX_ROW_IMAGE_BYTES / 4,
        &fields,
        16,
    )
    .expect_err("refused");
}
