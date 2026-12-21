use super::*;
use crate::control::server::response_shape::compose::{ShapeOutcome, shape_payload_no_plan};
use crate::control::server::response_shape::types::PlanKind;
use nodedb_graph::{Direction, GraphTraversalOptions};

fn hop() -> PhysicalPlan {
    PhysicalPlan::Graph(GraphOp::Hop {
        collection: None,
        start_nodes: vec!["a".into()],
        depth: 2,
        edge_labels: Vec::new(),
        direction: Direction::Out,
        options: GraphTraversalOptions::default(),
        rls_filters: Vec::new(),
        frontier_bitmap: None,
        scope: nodedb_physical::physical_plan::GraphReadScope::default(),
    })
}

/// Every reached name becomes one row, in walk order, and the shaped
/// rows keep all of them.
#[test]
fn every_reached_name_is_a_row() {
    let names = vec!["a".to_string(), "c".to_string(), "b".to_string()];
    let payload = zerompk::to_msgpack_vec(&names).expect("names encode");
    let wrapped = apply_walk_wrap(&hop(), &payload).expect("walk wraps");
    let Ok(ShapeOutcome::Rows(shaped)) = shape_payload_no_plan(
        &wrapped,
        PlanKind::MultiRow,
        crate::data::executor::response_codec::RowContext::Flat,
        None,
        None,
        None,
        nodedb_crs::CustomCrsSet::empty(),
    ) else {
        panic!("a walk shapes into rows");
    };
    let got: Vec<Value> = shaped
        .rows
        .iter()
        .filter_map(|row| row.get(WALK_NODE_COLUMN).cloned())
        .collect();
    assert_eq!(
        got,
        names.into_iter().map(Value::String).collect::<Vec<_>>()
    );
}

/// A walk payload that is not a name array is refused, never dropped.
#[test]
fn a_non_name_entry_is_refused() {
    let payload = zerompk::to_msgpack_vec(&vec![1u32]).expect("encode");
    assert!(apply_walk_wrap(&hop(), &payload).is_err());
}
