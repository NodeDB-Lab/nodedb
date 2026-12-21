use nodedb_physical::physical_task::PostSetOp;
use nodedb_types::columnar::{ColumnDef, ColumnType, StrictSchema};
use nodedb_types::{DatabaseId, RlsWriteCheck, Surrogate};

use super::*;
use crate::types::VShardId;

fn column(name: &str) -> ReturningItem {
    ReturningItem::Column {
        name: name.into(),
        alias: None,
    }
}

#[test]
fn a_star_is_found_alone_or_among_items() {
    assert!(lists_a_star(&ReturningColumns::Star));
    assert!(lists_a_star(&ReturningColumns::Named(vec![
        column("id"),
        ReturningItem::Star,
    ])));
    assert!(!lists_a_star(&ReturningColumns::Named(vec![column("id")])));
}

#[test]
fn a_strict_collection_declares_its_fields() {
    let schema = StrictSchema::new(vec![
        ColumnDef::required("id", ColumnType::String).with_primary_key(),
        ColumnDef::nullable("n", ColumnType::Int64),
    ])
    .expect("a valid schema");
    assert_eq!(
        row_fields_of(&CollectionType::Document(DocumentMode::Strict(
            schema.clone()
        ))),
        RowFields::declared(["id", "n"])
    );
    assert_eq!(
        row_fields_of(&CollectionType::Document(DocumentMode::Schemaless)),
        RowFields::Unbounded
    );
    assert_eq!(
        row_fields_of(&CollectionType::kv(schema)),
        RowFields::Unbounded
    );
}

fn task(plan: PhysicalPlan) -> PhysicalTask {
    PhysicalTask {
        tenant_id: TenantId::new(1),
        vshard_id: VShardId::new(0),
        database_id: DatabaseId::DEFAULT,
        plan,
        post_set_op: PostSetOp::None,
        txn_id: None,
    }
}

#[test]
fn a_point_insert_is_sequenced() {
    let insert = PhysicalPlan::Document(DocumentOp::PointInsert {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "items"),
        document_id: "a".into(),
        value: Vec::new(),
        if_absent: false,
        surrogate: Surrogate::new(1),
        returning: None,
        rls_filters: Vec::new(),
        resolved_sum_targets: Vec::new(),
        deferred_sum_targets: Vec::new(),
        rls_write_check: RlsWriteCheck::NoPolicyApplies,
        valid_time: Default::default(),
    });
    assert!(calvin_sequences(&[task(insert.clone())]));
    let PhysicalPlan::Document(op) = insert else {
        panic!("a document insert");
    };
    let resolving = PhysicalPlan::Document(DocumentOp::ResolveWrite(Box::new(op)));
    assert!(
        !calvin_sequences(&[task(resolving)]),
        "a write the direct path resolves stays there"
    );
}

#[test]
fn only_an_unexpanded_orchestrated_write_expands_in_a_transaction() {
    let copy = PhysicalPlan::Document(DocumentOp::InsertSelect {
        target_collection: QualifiedCollection::new(DatabaseId::DEFAULT, "dst"),
        source: nodedb_physical::physical_plan::RowSource::whole_collection(
            QualifiedCollection::new(DatabaseId::DEFAULT, "src"),
        ),
        returning: None,
        rls_filters: Vec::new(),
    });
    assert!(expands_in_a_transaction(&copy));
    let insert = PhysicalPlan::Document(DocumentOp::PointInsert {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "items"),
        document_id: "a".into(),
        value: Vec::new(),
        if_absent: false,
        surrogate: Surrogate::new(1),
        returning: None,
        rls_filters: Vec::new(),
        resolved_sum_targets: Vec::new(),
        deferred_sum_targets: Vec::new(),
        rls_write_check: RlsWriteCheck::NoPolicyApplies,
        valid_time: Default::default(),
    });
    assert!(!expands_in_a_transaction(&insert));
}
