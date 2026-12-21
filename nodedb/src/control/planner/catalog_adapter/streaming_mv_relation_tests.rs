use super::*;

#[test]
fn relation_columns_include_group_by_aggs_and_finalized() {
    let def = StreamingMvDef {
        database_id: DatabaseId::new(1),
        tenant_id: 0,
        name: "mv_orders".to_string(),
        source_stream: "orders_stream".to_string(),
        group_by_columns: vec!["region".to_string()],
        aggregates: vec![
            AggDef {
                output_name: "cnt".to_string(),
                function: AggFunction::Count,
                input_expr: String::new(),
            },
            AggDef {
                output_name: "total_amount".to_string(),
                function: AggFunction::Sum,
                input_expr: "amount".to_string(),
            },
            AggDef {
                output_name: "avg_amount".to_string(),
                function: AggFunction::Avg,
                input_expr: "amount".to_string(),
            },
            AggDef {
                output_name: "min_amount".to_string(),
                function: AggFunction::Min,
                input_expr: "amount".to_string(),
            },
        ],
        filter_expr: None,
        owner: "admin".to_string(),
        created_at: 0,
    };
    let source = vec![derived_col("amount", SqlDataType::Int64, false)];
    let cols = relation_columns(&def, &source);
    assert_eq!(cols.len(), 6);
    assert_eq!(cols[0].name, "region");
    assert_eq!(cols[0].data_type, SqlDataType::String);
    assert!(cols[0].nullable);

    assert_eq!(cols[1].name, "cnt");
    assert_eq!(cols[1].data_type, SqlDataType::Int64);

    assert_eq!(cols[2].name, "total_amount");
    assert_eq!(cols[2].data_type, SqlDataType::Int64);

    assert_eq!(cols[3].name, "avg_amount");
    assert_eq!(cols[3].data_type, SqlDataType::Float64);

    assert_eq!(cols[4].name, "min_amount");
    assert_eq!(cols[4].data_type, SqlDataType::Int64);

    assert_eq!(cols[5].name, "finalized");
    assert_eq!(cols[5].data_type, SqlDataType::Bool);
    assert!(!cols[5].nullable);
}
