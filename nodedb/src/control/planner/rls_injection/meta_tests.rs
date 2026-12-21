use nodedb_physical::physical_plan::{DocumentOp, MetaOp};

use super::super::plan::test_support::{assert_refused, inject, store_with_read_policy};
use crate::bridge::envelope::PhysicalPlan;

/// A plan nested in a transaction batch is still walked.
#[test]
fn transaction_batch_children_are_walked() {
    let store = store_with_read_policy("users");
    let mut plan = PhysicalPlan::Meta(MetaOp::TransactionBatch {
        plans: vec![PhysicalPlan::Document(DocumentOp::IndexLookup {
            collection: nodedb_types::QualifiedCollection::new(
                nodedb_types::DatabaseId::DEFAULT,
                "users",
            ),
            path: "$.email".into(),
            value: "a@b.c".into(),
            system_time: nodedb_types::SystemTimeScope::Current,
        })],
        txn_id: None,
    });
    assert_refused(inject(&mut plan, &store), "users");
}

/// A tenant snapshot exports every row, so any read policy refuses it.
#[test]
fn tenant_snapshot_is_refused_while_any_policy_applies() {
    let store = store_with_read_policy("users");
    let mut plan = PhysicalPlan::Meta(MetaOp::CreateTenantSnapshot {
        tenant_id: 1,
        cut_watermark: None,
        cut_capture: None,
        arrays: false,
    });
    assert!(matches!(
        inject(&mut plan, &store),
        Err(crate::Error::PlanError { .. })
    ));
}
