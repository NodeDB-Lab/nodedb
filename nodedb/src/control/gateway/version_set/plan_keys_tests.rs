use super::*;

#[test]
fn kv_transfer_item_extracts_both_collections() {
    let plan = PhysicalPlan::Kv(nodedb_physical::physical_plan::KvOp::TransferItem {
        declared_columns: nodedb_physical::physical_plan::KvDeclaredColumns::none(),
        source_collection: nodedb_types::QualifiedCollection::new(
            nodedb_types::DatabaseId::DEFAULT,
            "from_col",
        ),
        dest_collection: nodedb_types::QualifiedCollection::new(
            nodedb_types::DatabaseId::DEFAULT,
            "to_col",
        ),
        item_key: vec![],
        dest_key: vec![],
        surrogate: nodedb_types::Surrogate::new(1),
        source_rls_write_check: nodedb_types::RlsWriteCheck::pending_injection(),
        dest_rls_write_check: nodedb_types::RlsWriteCheck::pending_injection(),
    });
    let names = touched_collections(&plan);
    assert!(names.contains(&"from_col".to_string()));
    assert!(names.contains(&"to_col".to_string()));
}
