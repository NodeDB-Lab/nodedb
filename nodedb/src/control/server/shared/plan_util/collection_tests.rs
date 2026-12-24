use nodedb_physical::physical_plan::BatchEdge;
use nodedb_types::{DatabaseId, QualifiedCollection, Surrogate};

use super::*;

fn edge(collection: &str) -> BatchEdge {
    BatchEdge {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, collection),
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

/// An edge batch can span collections, so it names none on its own and
/// meters each collection its edges write.
#[test]
fn an_edge_batch_meters_every_collection_it_writes() {
    let qualified = |c: &str| {
        QualifiedCollection::new(DatabaseId::DEFAULT, c)
            .as_str()
            .to_string()
    };
    for plan in [
        PhysicalPlan::Graph(GraphOp::EdgePutBatch {
            edges: vec![edge("a"), edge("b"), edge("a")],
        }),
        PhysicalPlan::Graph(GraphOp::EdgeDeleteBatch {
            edges: vec![edge("a"), edge("b")],
        }),
    ] {
        assert_eq!(extract_collection(&plan), None, "{plan:?}");
        assert_eq!(
            metered_collections(&plan),
            vec![qualified("a"), qualified("b")],
            "{plan:?}"
        );
    }
}
