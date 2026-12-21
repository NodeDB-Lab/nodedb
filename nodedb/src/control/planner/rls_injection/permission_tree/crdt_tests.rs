use nodedb_physical::physical_plan::CrdtOp;

use super::super::plan::test_support::{
    apply, apply_without_tree, assert_refused, cache_with_tree,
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
fn crdt_read_is_refused_under_a_tree() {
    let cache = cache_with_tree("notes");
    let mut plan = crdt_read("notes");
    assert_refused(apply(&mut plan, &cache), "notes");
}

/// …and is untouched when no tree governs the collection.
#[test]
fn crdt_read_without_a_tree_is_untouched() {
    let mut plan = crdt_read("notes");
    let before = plan.clone();
    assert!(apply_without_tree(&mut plan).is_ok());
    assert_eq!(plan, before);
}

/// Reading the conflict policy discloses configuration, not rows.
#[test]
fn get_policy_is_allowed_under_a_tree() {
    let cache = cache_with_tree("notes");
    let mut plan = PhysicalPlan::Crdt(CrdtOp::GetPolicy {
        collection: nodedb_types::QualifiedCollection::new(
            nodedb_types::DatabaseId::DEFAULT,
            "notes",
        ),
    });
    assert!(apply(&mut plan, &cache).is_ok());
}

#[test]
fn crdt_truncate_and_writes_refuse_under_tree_and_bypass_for_superuser() {
    use nodedb_physical::physical_plan::CrdtWriteVerb;

    use super::super::plan::test_support::{apply_as, superuser_auth};

    let cache = cache_with_tree("notes");
    let coll = nodedb_types::QualifiedCollection::new(nodedb_types::DatabaseId::DEFAULT, "notes");

    for mut plan in [
        PhysicalPlan::Crdt(CrdtOp::DocTruncate {
            collection: coll.clone(),
            restart_identity: false,
            declared_primary_key: None,
        }),
        PhysicalPlan::Crdt(CrdtOp::DocUpsert {
            collection: coll.clone(),
            document_id: "d1".into(),
            fields: Vec::new(),
            surrogate: nodedb_types::Surrogate::new(1),
            partial: false,
            verb: CrdtWriteVerb::Insert,
            valid_time: Default::default(),
            returning: None,
            rls_filters: Vec::new(),
        }),
        PhysicalPlan::Crdt(CrdtOp::DocDelete {
            collection: coll,
            document_id: "d1".into(),
            surrogate: Some(nodedb_types::Surrogate::new(1)),
            returning: None,
            rls_filters: Vec::new(),
        }),
    ] {
        assert_refused(apply(&mut plan, &cache), "notes");
        assert!(apply_as(&mut plan, &cache, &superuser_auth()).is_ok());
    }
}
