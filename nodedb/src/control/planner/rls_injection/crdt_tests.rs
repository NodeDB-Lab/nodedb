use nodedb_physical::physical_plan::CrdtOp;

use super::super::plan::test_support::{
    assert_refused, inject, inject_without_policy, store_with_read_policy,
};
use crate::bridge::envelope::PhysicalPlan;

fn crdt_read(collection: &str) -> PhysicalPlan {
    PhysicalPlan::Crdt(CrdtOp::Read {
        collection: nodedb_types::QualifiedCollection::new(
            nodedb_types::DatabaseId::DEFAULT,
            collection,
        ),
        document_id: "d1".into(),
    })
}

/// A CRDT document read returns merged state with no filter slot.
#[test]
fn crdt_read_is_refused_under_a_read_policy() {
    let store = store_with_read_policy("notes");
    let mut plan = crdt_read("notes");
    assert_refused(inject(&mut plan, &store), "notes");
}

/// …and is untouched when no policy applies.
#[test]
fn crdt_read_without_a_policy_is_untouched() {
    let mut plan = crdt_read("notes");
    let before = plan.clone();
    assert!(inject_without_policy(&mut plan).is_ok());
    assert_eq!(plan, before);
}

/// A CRDT `RETURNING` write ships row bodies back, so the policy lands in
/// its post-filter slot rather than refusing the statement.
#[test]
fn doc_delete_receives_the_policy_filter() {
    let store = store_with_read_policy("notes");
    let mut plan = PhysicalPlan::Crdt(CrdtOp::DocDelete {
        collection: nodedb_types::QualifiedCollection::new(
            nodedb_types::DatabaseId::DEFAULT,
            "notes",
        ),
        document_id: "d1".into(),
        surrogate: Some(nodedb_types::Surrogate::new(1)),
        returning: None,
        rls_filters: Vec::new(),
    });
    assert!(inject(&mut plan, &store).is_ok());
    match &plan {
        PhysicalPlan::Crdt(CrdtOp::DocDelete { rls_filters, .. }) => {
            assert!(!rls_filters.is_empty(), "policy filter must be injected")
        }
        other => panic!("plan shape changed: {other:?}"),
    }
}

#[test]
fn doc_delete_many_receives_the_policy_filter() {
    let store = store_with_read_policy("notes");
    let mut plan = PhysicalPlan::Crdt(CrdtOp::DocDeleteMany {
        collection: nodedb_types::QualifiedCollection::new(
            nodedb_types::DatabaseId::DEFAULT,
            "notes",
        ),
        targets: vec![nodedb_physical::physical_plan::CrdtDeleteTarget {
            document_id: "d1".into(),
            surrogate: Some(nodedb_types::Surrogate::new(1)),
        }],
        returning: None,
        rls_filters: Vec::new(),
    });
    assert!(inject(&mut plan, &store).is_ok());
    match &plan {
        PhysicalPlan::Crdt(CrdtOp::DocDeleteMany { rls_filters, .. }) => {
            assert!(!rls_filters.is_empty(), "policy filter must be injected")
        }
        other => panic!("plan shape changed: {other:?}"),
    }
}

/// What a CRDT write persists is the merge of the submitted change with
/// the document's existing state, so a write policy refuses the statement
/// rather than admitting an image the planner never saw.
#[test]
fn doc_upsert_is_refused_under_a_write_policy() {
    use super::super::plan::test_support::{assert_write_refused, store_with_write_policy};

    let store = store_with_write_policy("notes");
    let mut plan = PhysicalPlan::Crdt(CrdtOp::DocUpsert {
        collection: nodedb_types::QualifiedCollection::new(
            nodedb_types::DatabaseId::DEFAULT,
            "notes",
        ),
        document_id: "d1".into(),
        fields: Vec::new(),
        surrogate: nodedb_types::Surrogate::new(1),
        partial: false,
        verb: nodedb_physical::physical_plan::CrdtWriteVerb::Insert,
        valid_time: Default::default(),
        returning: None,
        rls_filters: Vec::new(),
    });
    assert_write_refused(inject(&mut plan, &store), "notes");
}

/// Reading the conflict policy discloses configuration, not rows.
#[test]
fn get_policy_is_allowed_under_a_read_policy() {
    let store = store_with_read_policy("notes");
    let mut plan = PhysicalPlan::Crdt(CrdtOp::GetPolicy {
        collection: nodedb_types::QualifiedCollection::new(
            nodedb_types::DatabaseId::DEFAULT,
            "notes",
        ),
    });
    assert!(inject(&mut plan, &store).is_ok());
}
