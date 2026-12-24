use std::collections::BTreeSet;

use nodedb_types::{DatabaseId, QualifiedCollection, Surrogate};

use super::*;
use crate::control::cluster::calvin::scheduler::driver::core::routing::{
    PlanRouting, plan_vshard_in_database,
};

fn edge(src: String, dst: String) -> BatchEdge {
    BatchEdge {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "g"),
        src_id: src,
        label: "L".into(),
        dst_id: dst,
        edge_id: String::new(),
        src_surrogate: Surrogate::new(1),
        dst_surrogate: Surrogate::new(2),
        valid_from_ms: None,
        valid_until_ms: None,
        properties: Vec::new(),
        precondition: nodedb_physical::physical_plan::EdgePrecondition::Unconditional,
    }
}

/// A batch over 400 home pairs splits into one slice per pair. Each
/// slice routes to at most two vShards, every edge lands in exactly one
/// slice, and every edge of a slice has the same owner.
#[test]
fn a_wide_batch_splits_into_slices_of_one_home_pair() {
    let edges: Vec<BatchEdge> = (0..400)
        .map(|i| edge(format!("src{i}"), format!("dst{i}")))
        .collect();
    let pairs: BTreeSet<(u32, u32)> = edges.iter().map(home_pair).collect();
    let plan = PhysicalPlan::Graph(GraphOp::EdgePutBatch {
        edges: edges.clone(),
    });
    let slices = batch_slices(plan);
    assert_eq!(slices.len(), pairs.len(), "a wide batch splits");
    let mut seen = 0;
    for slice in &slices {
        let PhysicalPlan::Graph(GraphOp::EdgePutBatch { edges }) = slice else {
            panic!("a slice stays a put batch");
        };
        seen += edges.len();
        let owners: BTreeSet<u32> = edges
            .iter()
            .map(|e| RecordHomes::edge_owner(&e.src_id).as_u32())
            .collect();
        assert_eq!(owners.len(), 1, "one owner per slice");
        match plan_vshard_in_database(slice, DatabaseId::DEFAULT) {
            PlanRouting::Vshards(homes) => assert!(homes.len() <= 2),
            _ => panic!("a slice routes to its homes"),
        }
    }
    assert_eq!(seen, edges.len(), "every edge lands in one slice");

    let one_pair = PhysicalPlan::Graph(GraphOp::EdgePutBatch {
        edges: vec![edge("a".into(), "b".into())],
    });
    assert_eq!(
        batch_slices(one_pair.clone()),
        vec![one_pair],
        "one home pair stays whole"
    );
}
