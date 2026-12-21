use nodedb_physical::physical_plan::{
    CrdtOp, DocumentOp, KvOp, RefreshCut, TimeseriesOp, VectorOp,
};
use nodedb_types::{DatabaseId, QualifiedCollection, Surrogate};

use super::*;

fn qualified(name: &str) -> QualifiedCollection {
    QualifiedCollection::new(DatabaseId::DEFAULT, name)
}

/// Every op the resolve refuses from its plan alone is refused by the
/// stage check with the same error kind.
#[test]
fn the_check_refuses_what_resolve_refuses() {
    let refused = [
        PhysicalPlan::Crdt(CrdtOp::Apply {
            collection: qualified("notes"),
            document_id: "n1".into(),
            delta: vec![1],
            peer_id: 1,
            mutation_id: 1,
            surrogate: Surrogate::new(5),
            provenance: None,
            constraint_version_required: 0,
            expected_frontier_digest: None,
            valid_time: Default::default(),
        }),
        PhysicalPlan::Timeseries(TimeseriesOp::RefreshAggregate {
            collection: qualified("metrics"),
            cut: RefreshCut {
                aggregate: "metrics_1m".to_owned(),
                incarnation: nodedb_types::Hlc::new(7, 1),
                refresh_id: 1,
                periodic: false,
            },
        }),
        PhysicalPlan::Kv(KvOp::DropIndex {
            collection: qualified("kv"),
            field: "f".into(),
        }),
        PhysicalPlan::Vector(VectorOp::DropIndex {
            collection: qualified("vec"),
            field_name: "emb".into(),
        }),
    ];
    for plan in &refused {
        assert!(
            check_calvin_resolvable(plan).is_err(),
            "the stage check passes {plan:?}"
        );
    }
}

/// A plan the resolve serializes passes the check.
#[test]
fn the_check_passes_what_resolve_serializes() {
    let passed = [
        PhysicalPlan::Crdt(CrdtOp::DocDelete {
            collection: qualified("notes"),
            document_id: "n1".into(),
            surrogate: Some(Surrogate::new(5)),
            returning: None,
            rls_filters: Vec::new(),
        }),
        PhysicalPlan::Document(DocumentOp::Truncate {
            collection: qualified("docs"),
            restart_identity: false,
            resolved_sum_targets: Vec::new(),
            declared_primary_key: None,
        }),
        PhysicalPlan::Timeseries(TimeseriesOp::Truncate {
            collection: qualified("metrics"),
            restart_identity: false,
        }),
    ];
    for plan in &passed {
        check_calvin_resolvable(plan).expect("resolve serializes the plan");
    }
}
