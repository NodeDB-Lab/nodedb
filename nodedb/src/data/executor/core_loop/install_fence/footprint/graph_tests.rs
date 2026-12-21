use nodedb_physical::physical_plan::PhysicalPlan;
use nodedb_types::Surrogate;

use super::super::keys::tests::{coll, graph, key, scope, whole, write};
use super::super::plan::plan_footprint;
use super::*;

fn class(op: GraphOp) -> Footprint {
    plan_footprint(&PhysicalPlan::Graph(op), &scope())
}

#[test]
fn an_edge_put_keys_its_collection_and_the_graph() {
    let put = GraphOp::EdgePut {
        collection: coll("social"),
        src_id: "a".into(),
        label: "follows".into(),
        dst_id: "b".into(),
        edge_id: String::new(),
        properties: Vec::new(),
        src_surrogate: Surrogate::new(1),
        dst_surrogate: Surrogate::new(2),
        valid_from_ms: None,
        valid_until_ms: None,
    };
    assert_eq!(class(put), write(vec![key("social"), graph()]));
}

#[test]
fn a_label_op_keys_the_graph_alone() {
    let labels = GraphOp::SetNodeLabels {
        node_id: "a".into(),
        labels: vec!["Person".into()],
    };
    assert_eq!(class(labels), write(vec![graph()]));
}

#[test]
fn a_graph_read_keys_the_graph_and_its_collection() {
    let stats = GraphOp::Stats {
        collection: None,
        as_of: None,
    };
    assert_eq!(class(stats), Footprint::Keys(vec![graph()]));
    let stats = GraphOp::Stats {
        collection: Some(coll("social")),
        as_of: None,
    };
    assert_eq!(class(stats), Footprint::Keys(vec![key("social"), graph()]));
}

/// The bytes of a MATCH query over the collection `collection` names.
fn match_query(collection: Option<&str>) -> Vec<u8> {
    zerompk::to_msgpack_vec(&MatchQuery {
        clauses: Vec::new(),
        where_predicates: Vec::new(),
        return_columns: Vec::new(),
        distinct: false,
        limit: None,
        offset: None,
        order_by: Vec::new(),
        collection: collection.map(str::to_owned),
    })
    .expect("encode match query")
}

fn match_op(query: Vec<u8>) -> GraphOp {
    GraphOp::Match {
        query,
        frontier_bitmap: None,
        cluster_mode: false,
        scope: nodedb_physical::physical_plan::GraphReadScope::default(),
    }
}

#[test]
fn a_match_keys_the_graph_and_its_in_collection() {
    assert_eq!(
        class(match_op(match_query(Some("people")))),
        Footprint::Keys(vec![key("people"), graph()])
    );
    assert_eq!(
        class(match_op(match_query(None))),
        Footprint::Keys(vec![graph()])
    );
}

#[test]
fn a_match_whose_query_does_not_decode_is_its_whole_database() {
    assert_eq!(class(match_op(vec![0xc1])), whole());
}

#[test]
fn an_algorithm_keys_the_graph_and_its_edge_collection() {
    let algo = GraphOp::Algo {
        algorithm: crate::engine::graph::algo::params::GraphAlgorithm::PageRank,
        params: AlgoParams {
            collection: "social".into(),
            ..AlgoParams::default()
        },
        stage: nodedb_physical::physical_plan::AlgoStage::Local,
        scope: nodedb_physical::physical_plan::GraphReadScope::default(),
    };
    assert_eq!(class(algo), Footprint::Keys(vec![key("social"), graph()]));
}

#[test]
fn an_edge_truncate_keys_its_collection_and_the_graph() {
    let truncate = GraphOp::TruncateEdges {
        collection: coll("social"),
        vshard: 0,
    };
    assert_eq!(class(truncate), write(vec![key("social"), graph()]));
}
