use nodedb_types::{QualifiedCollection, Surrogate};

use super::*;

fn governed_delete() -> GraphOp {
    GraphOp::EdgeDelete {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "social"),
        src_id: "a".into(),
        label: "KNOWS".into(),
        dst_id: "b".into(),
        edge_id: String::new(),
        src_surrogate: Surrogate::new(1),
        dst_surrogate: Surrogate::new(2),
        rls_write_check: RlsWriteCheck::Predicate(vec![1]),
        precondition: EdgePrecondition::Unconditional,
    }
}

/// The decided delete is pinned to the pre-image the decision read.
#[test]
fn the_decided_delete_carries_the_pre_image_it_was_decided_against() {
    let resolver = resolver_for_graph_op(&governed_delete()).expect("a governed delete resolves");
    let pinned = EdgePrecondition::Holds(vec![0x80]);
    let plan = resolver
        .apply(ResolvedRows::GraphEdgeDeleteAdmitted {
            precondition: pinned.clone(),
        })
        .expect("apply the decision");
    let PhysicalPlan::Graph(GraphOp::EdgeDelete {
        rls_write_check,
        precondition,
        ..
    }) = plan
    else {
        panic!("an edge delete stays an edge delete");
    };
    assert_eq!(rls_write_check, RlsWriteCheck::decided_earlier_in_request());
    assert_eq!(precondition, pinned);
}
