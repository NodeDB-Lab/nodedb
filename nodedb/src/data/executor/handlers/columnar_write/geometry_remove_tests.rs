use super::*;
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
        Some(SpatialEntryId::from_user_id("a"))
    );
}

#[test]
fn a_row_without_a_string_id_has_no_entry() {
    let row = vec![Value::Integer(7), Value::Null];
    assert_eq!(columnar_row_spatial_entry_id(&schema(), &row), None);
    let row = vec![Value::String(String::new()), Value::Null];
    assert_eq!(columnar_row_spatial_entry_id(&schema(), &row), None);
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
