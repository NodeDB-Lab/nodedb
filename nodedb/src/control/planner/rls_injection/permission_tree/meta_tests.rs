use nodedb_physical::physical_plan::{DocumentOp, MetaOp};

use super::super::plan::test_support::{apply, assert_refused, cache_with_tree};
use crate::bridge::envelope::PhysicalPlan;

/// A plan nested in a transaction batch is still walked.
#[test]
fn transaction_batch_children_are_walked() {
    let cache = cache_with_tree("docs");
    let mut plan = PhysicalPlan::Meta(MetaOp::TransactionBatch {
        plans: vec![PhysicalPlan::Document(DocumentOp::IndexLookup {
            collection: nodedb_types::QualifiedCollection::new(
                nodedb_types::DatabaseId::DEFAULT,
                "docs",
            ),
            path: "$.email".into(),
            value: "a@b.c".into(),
            system_time: nodedb_types::SystemTimeScope::Current,
        })],
        txn_id: None,
    });
    assert_refused(apply(&mut plan, &cache), "docs");
}

/// A tenant snapshot exports every row, so any tree refuses it.
#[test]
fn tenant_snapshot_is_refused_while_any_tree_applies() {
    let cache = cache_with_tree("docs");
    let mut plan = PhysicalPlan::Meta(MetaOp::CreateTenantSnapshot {
        tenant_id: 1,
        cut_watermark: None,
        cut_capture: None,
        arrays: false,
    });
    assert!(matches!(
        apply(&mut plan, &cache),
        Err(crate::Error::PolicyUnenforceable { .. })
    ));
}
