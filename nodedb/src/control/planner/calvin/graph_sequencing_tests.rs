use super::*;
use nodedb_physical::physical_plan::BatchEdge;
use nodedb_types::{QualifiedCollection, Surrogate};

fn batch_edge() -> BatchEdge {
    BatchEdge {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "g"),
        src_id: "a".into(),
        label: "L".into(),
        dst_id: "b".into(),
        edge_id: String::new(),
        src_surrogate: Surrogate::new(1),
        dst_surrogate: Surrogate::new(2),
        valid_from_ms: None,
        valid_until_ms: None,
        properties: Vec::new(),
        precondition: nodedb_physical::physical_plan::EdgePrecondition::Unconditional,
    }
}

/// Single and batched edge writes and label writes take the Calvin
/// route. A guard and a TRUNCATE share do not: they run only inside a
/// Calvin transaction already.
#[test]
fn every_edge_and_label_write_is_sequenced() {
    let put = PhysicalPlan::Graph(GraphOp::EdgePutBatch {
        edges: vec![batch_edge()],
    });
    let delete = PhysicalPlan::Graph(GraphOp::EdgeDeleteBatch {
        edges: vec![batch_edge()],
    });
    assert!(is_edge_write(&put));
    assert!(is_edge_write(&delete));
    let share = PhysicalPlan::Graph(GraphOp::TruncateEdges {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "g"),
        vshard: 0,
    });
    let labels = PhysicalPlan::Graph(GraphOp::SetNodeLabels {
        node_id: "a".into(),
        labels: vec!["L".into()],
    });
    assert!(!is_edge_write(&share));
    assert!(!is_edge_write(&labels));
    assert!(is_sequenced_graph_write(&put));
    assert!(is_sequenced_graph_write(&labels));
    let unlabel = PhysicalPlan::Graph(GraphOp::RemoveNodeLabels {
        node_id: "a".into(),
        labels: vec!["L".into()],
    });
    assert!(is_sequenced_graph_write(&unlabel));
    assert!(!is_sequenced_graph_write(&share));
}
