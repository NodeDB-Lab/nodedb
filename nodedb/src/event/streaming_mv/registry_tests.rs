use super::*;

fn definition(database_id: DatabaseId) -> StreamingMvDef {
    StreamingMvDef {
        database_id,
        tenant_id: 7,
        name: "orders_mv".to_string(),
        source_stream: "orders".to_string(),
        group_by_columns: Vec::new(),
        aggregates: Vec::new(),
        filter_expr: None,
        owner: "admin".to_string(),
        created_at: 0,
    }
}

#[test]
fn source_matching_is_database_scoped() {
    let registry = MvRegistry::new();
    let first = DatabaseId::new(1);
    let second = DatabaseId::new(2);
    registry.register(definition(first));
    registry.register(definition(second));

    assert_eq!(registry.find_by_source(first, 7, "orders").len(), 1);
    assert_eq!(registry.find_by_source(second, 7, "orders").len(), 1);
    assert!(registry.get_def(first, 7, "orders_mv").is_some());
    assert!(registry.get_def(second, 7, "orders_mv").is_some());
}
