use super::*;

#[test]
fn gateway_rejects_unadmitted_crdt_apply_before_route_selection() {
    let plan = PhysicalPlan::Crdt(nodedb_physical::physical_plan::CrdtOp::Apply {
        collection: nodedb_types::QualifiedCollection::new(DatabaseId::DEFAULT, "docs"),
        document_id: "doc".into(),
        delta: vec![1],
        peer_id: 1,
        mutation_id: 1,
        surrogate: nodedb_types::Surrogate::new(1),
        provenance: None,
        constraint_version_required: 0,
        expected_frontier_digest: None,
        valid_time: Default::default(),
    });
    assert!(matches!(
        reject_unadmitted_crdt_apply(&plan),
        Err(Error::CrdtApplyRequiresAdmission)
    ));
}
