use nodedb_types::{DatabaseId, QualifiedCollection, RlsWriteCheck, Surrogate};

use super::*;

fn delete(check: RlsWriteCheck) -> GraphOp {
    GraphOp::EdgeDelete {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "g"),
        src_id: "a".into(),
        label: "l".into(),
        dst_id: "b".into(),
        edge_id: String::new(),
        src_surrogate: Surrogate::new(1),
        dst_surrogate: Surrogate::new(2),
        rls_write_check: check,
    }
}

/// A batch delete has no check slot, so only an edge whose policy is
/// already decided may join one.
#[test]
fn an_undecided_delete_never_joins_a_batch() {
    for check in [
        RlsWriteCheck::Predicate(vec![1, 2, 3]),
        RlsWriteCheck::pending_injection(),
    ] {
        assert!(batch_edge(delete(check)).is_err());
    }
    for check in [
        RlsWriteCheck::NoPolicyApplies,
        RlsWriteCheck::decided_earlier_in_request(),
    ] {
        let edge = batch_edge(delete(check)).expect("a decided delete batches");
        assert_eq!((edge.src_id.as_str(), edge.dst_id.as_str()), ("a", "b"));
        assert!(edge.properties.is_empty());
    }
}

#[test]
fn a_non_edge_plan_never_joins_a_batch() {
    let op = GraphOp::SetNodeLabels {
        node_id: "a".into(),
        labels: vec!["P".into()],
    };
    assert!(batch_edge(op).is_err());
}
