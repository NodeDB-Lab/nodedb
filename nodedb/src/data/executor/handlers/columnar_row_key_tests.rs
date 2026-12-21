use nodedb_columnar::MutationEngine;
use nodedb_columnar::pk_index::encode_pk;
use nodedb_types::columnar::{ColumnDef, ColumnType};

use super::*;

fn composite_schema() -> ColumnarSchema {
    ColumnarSchema::new(vec![
        ColumnDef::required("region", ColumnType::String).with_primary_key(),
        ColumnDef::nullable("v", ColumnType::Int64),
        ColumnDef::required("id", ColumnType::Int64).with_primary_key(),
    ])
    .expect("schema")
}

#[test]
fn single_key_is_the_column_value() {
    let schema = ColumnarSchema::new(vec![
        ColumnDef::nullable("v", ColumnType::Int64),
        ColumnDef::required("id", ColumnType::Int64).with_primary_key(),
    ])
    .expect("schema");
    let cols = ColumnarKeyColumns::require(&schema, "DELETE").expect("key");
    let row = vec![Value::Integer(9), Value::Integer(3)];
    assert_eq!(cols.key_of(&row, "c").expect("key"), Value::Integer(3));
}

#[test]
fn composite_key_lists_every_key_column_in_schema_order() {
    let schema = composite_schema();
    let cols = ColumnarKeyColumns::require(&schema, "DELETE").expect("key");
    let row = vec![
        Value::String("eu".into()),
        Value::Integer(10),
        Value::Integer(1),
    ];
    let key = cols.key_of(&row, "c").expect("key");
    assert_eq!(
        key,
        Value::Array(vec![Value::String("eu".into()), Value::Integer(1)])
    );
    let engine = MutationEngine::new("c".into(), schema);
    assert_eq!(
        encode_pk(&key),
        engine.encode_pk_from_row(&row).expect("row key")
    );
}

#[test]
fn keyless_schema_is_refused() {
    let schema =
        ColumnarSchema::new(vec![ColumnDef::nullable("v", ColumnType::Int64)]).expect("schema");
    assert!(ColumnarKeyColumns::require(&schema, "DELETE").is_err());
}

#[test]
fn composite_key_filter_pins_every_key_column() {
    let schema = composite_schema();
    let cols = ColumnarKeyColumns::require(&schema, "DELETE").expect("key");
    let keys = vec![Value::Array(vec![
        Value::String("eu".into()),
        Value::Integer(1),
    ])];
    let filter = cols.key_filter(&schema, &keys, "c").expect("filter");
    assert_eq!(filter.op, FilterOp::Or);
    assert_eq!(filter.clauses.len(), 1);
    let fields: Vec<&str> = filter.clauses[0].iter().map(|f| f.field.as_str()).collect();
    assert_eq!(fields, vec!["region", "id"]);
    assert!(cols.key_filter(&schema, &[Value::Integer(1)], "c").is_err());
}
