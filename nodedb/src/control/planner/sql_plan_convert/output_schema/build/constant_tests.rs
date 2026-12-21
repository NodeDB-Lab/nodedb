use super::super::fixtures::NoCatalog;
use super::super::schema::build_output_schema;
use crate::control::server::response_shape::types::DdlColType;
use nodedb_sql::types::SqlPlan;
#[test]
fn constant_result_columns_are_typed_from_their_values() {
    use nodedb_sql::types_expr::SqlValue;
    let plans = vec![SqlPlan::ConstantResult {
        columns: vec!["a".to_string(), "b".to_string(), "c".to_string()],
        values: vec![SqlValue::Int(1), SqlValue::String("x".into())],
        cast_types: vec![None, None],
        volatile: false,
    }];
    let schema = build_output_schema(&plans, &NoCatalog, nodedb_types::DatabaseId::DEFAULT, None)
        .expect("schema derives");
    assert_eq!(schema.columns.len(), 3);
    assert_eq!(schema.columns[0].display_name, "a");
    assert_eq!(schema.columns[0].lookup_key, "a");
    assert_eq!(schema.columns[0].ty, DdlColType::Int8);
    assert_eq!(schema.columns[1].display_name, "b");
    assert_eq!(schema.columns[1].ty, DdlColType::Text);
    // A column without a value keeps its slot and types as text.
    assert_eq!(schema.columns[2].display_name, "c");
    assert_eq!(schema.columns[2].ty, DdlColType::Text);
    assert!(!schema.is_star);
}

/// A folded `CAST` keeps its target type: `CAST(5 AS SMALLINT)` is a
/// `smallint` column, and `CAST(NULL AS INTEGER)` an `integer` one.
#[test]
fn a_folded_cast_keeps_its_target_type() {
    use nodedb_sql::types_expr::SqlValue;
    let plans = vec![SqlPlan::ConstantResult {
        columns: ["a", "b", "c", "d", "e"].map(String::from).to_vec(),
        values: vec![
            SqlValue::Int(5),
            SqlValue::Null,
            SqlValue::Int(7),
            SqlValue::Decimal(rust_decimal::Decimal::new(15, 1)),
            SqlValue::String("x".into()),
        ],
        cast_types: vec![
            Some("SMALLINT".into()),
            Some("INTEGER".into()),
            None,
            None,
            Some("BIGINT".into()),
        ],
        volatile: false,
    }];
    let schema = build_output_schema(&plans, &NoCatalog, nodedb_types::DatabaseId::DEFAULT, None)
        .expect("schema derives");
    let types: Vec<DdlColType> = schema.columns.iter().map(|c| c.ty).collect();
    assert_eq!(
        types,
        vec![
            DdlColType::Int2,
            DdlColType::Int4,
            DdlColType::Int8,
            DdlColType::Numeric,
            // A cell that is not of the cast's kind keeps its own type.
            DdlColType::Text,
        ]
    );
}
