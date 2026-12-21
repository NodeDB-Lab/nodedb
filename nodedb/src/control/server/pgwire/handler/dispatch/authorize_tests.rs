use nodedb_types::Surrogate;

use super::*;

#[test]
fn generic_pgwire_dispatch_rejects_unadmitted_apply() {
    let plan = PhysicalPlan::Crdt(CrdtOp::Apply {
        collection: nodedb_types::QualifiedCollection::new(
            nodedb_types::DatabaseId::DEFAULT,
            "docs",
        ),
        document_id: "doc-1".into(),
        delta: Vec::new(),
        peer_id: 1,
        mutation_id: 1,
        surrogate: Surrogate::new(1),
        provenance: None,
        constraint_version_required: 0,
        expected_frontier_digest: None,
        valid_time: Default::default(),
    });
    assert!(matches!(
        reject_unadmitted_crdt_apply(&plan),
        Err(crate::Error::CrdtApplyRequiresAdmission)
    ));
}

#[test]
fn dispatch_task_compile_check() {
    // Confirms the dispatch module compiles.
    let _: () = ();
}
