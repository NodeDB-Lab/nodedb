use super::*;
use crate::data::executor::handlers::columnar_row_key::columnar_spatial_doc_id;
use nodedb_types::columnar::ColumnDef;

fn schema() -> ColumnarSchema {
    ColumnarSchema::new(vec![
        ColumnDef::required("id", ColumnType::String).with_primary_key(),
        ColumnDef::nullable("loc", ColumnType::Geometry),
    ])
    .expect("valid")
}

#[test]
fn entry_id_matches_the_insert_side_derivation() {
    let row = vec![Value::String("a".into()), Value::Null];
    assert_eq!(
        columnar_row_spatial_entry_id(&schema(), &row),
        SpatialEntryId::from_user_id(&columnar_spatial_doc_id(b"a"))
    );
}

#[test]
fn an_integer_key_names_one_entry_per_value() {
    let schema = ColumnarSchema::new(vec![
        ColumnDef::required("pk", ColumnType::Int64).with_primary_key(),
        ColumnDef::nullable("id", ColumnType::String),
        ColumnDef::nullable("loc", ColumnType::Geometry),
    ])
    .expect("valid");
    let id = |pk: i64| {
        columnar_row_spatial_entry_id(&schema, &[Value::Integer(pk), Value::Null, Value::Null])
    };
    assert_ne!(id(7), id(8));
}

#[test]
fn geometry_detection_reads_the_schema() {
    assert!(schema_has_geometry(&schema()));
    let plain = ColumnarSchema::new(vec![
        ColumnDef::required("id", ColumnType::String).with_primary_key(),
    ])
    .expect("valid");
    assert!(!schema_has_geometry(&plain));
}
