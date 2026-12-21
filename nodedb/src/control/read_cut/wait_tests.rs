use super::*;
use nodedb_physical::physical_plan::GraphOp;

fn scope(system: GraphSystemCut, cut_marker: u64) -> GraphReadScope {
    GraphReadScope {
        system,
        valid_at_ms: None,
        cut_marker,
    }
}

#[test]
fn only_a_marked_historical_cut_waits() {
    assert_eq!(
        marked_cut(&scope(GraphSystemCut::AtOrdinal(9), 4)),
        Some((9, 4))
    );
    assert_eq!(marked_cut(&scope(GraphSystemCut::AtOrdinal(9), 0)), None);
    assert_eq!(marked_cut(&scope(GraphSystemCut::Live, 4)), None);
    assert_eq!(marked_cut(&scope(GraphSystemCut::AllVersions, 4)), None);
}

#[test]
fn a_marked_neighbors_read_names_its_cut() {
    let plan = PhysicalPlan::Graph(GraphOp::Neighbors {
        collection: None,
        node_id: "a".into(),
        edge_labels: Vec::new(),
        direction: crate::engine::graph::edge_store::Direction::Out,
        rls_filters: Vec::new(),
        scope: scope(GraphSystemCut::AtOrdinal(11), 3),
    });
    assert_eq!(plan_marked_cuts(&plan), vec![(11, 3)]);
}

#[test]
fn a_pinned_document_read_names_its_cut() {
    let plan = PhysicalPlan::Document(nodedb_physical::physical_plan::DocumentOp::PointGet {
        collection: nodedb_types::QualifiedCollection::new(
            nodedb_types::DatabaseId::DEFAULT,
            "docs",
        ),
        document_id: "a".into(),
        surrogate: None,
        pk_bytes: Vec::new(),
        rls_filters: Vec::new(),
        system_time: nodedb_types::SystemTimeScope::Pinned {
            ordinal: 21,
            cut_marker: 5,
        },
        valid_at_ms: None,
        include_version: false,
    });
    assert_eq!(plan_marked_cuts(&plan), vec![(21, 5)]);
    let unmarked = PhysicalPlan::Document(nodedb_physical::physical_plan::DocumentOp::PointGet {
        collection: nodedb_types::QualifiedCollection::new(
            nodedb_types::DatabaseId::DEFAULT,
            "docs",
        ),
        document_id: "a".into(),
        surrogate: None,
        pk_bytes: Vec::new(),
        rls_filters: Vec::new(),
        system_time: nodedb_types::SystemTimeScope::AsOf(21),
        valid_at_ms: None,
        include_version: false,
    });

    assert!(plan_marked_cuts(&unmarked).is_empty());
}

/// A pinned array aggregate or elementwise fan-out names its cut, so the
/// coordinator and every shard wait for the marker before they read.
#[test]
fn a_pinned_array_fan_out_names_its_cut() {
    use nodedb_physical::physical_plan::{ArrayBinaryOp, ClusterArrayOp};
    let pinned = nodedb_types::SystemTimeScope::Pinned {
        ordinal: 33,
        cut_marker: 6,
    };
    let array =
        |name: &str| nodedb_array::types::ArrayId::new(nodedb_types::TenantId::new(1), name);
    let agg = PhysicalPlan::ClusterArray(ClusterArrayOp::Agg {
        array_id: array("a"),
        attr_idx: 0,
        reducer_msgpack: Vec::new(),
        group_by_dim: -1,
        slice_tile_keys: Vec::new(),
        prefix_bits: 0,
        system_time: pinned,
        valid_at_ms: None,
        region_msgpack: Vec::new(),
        physical: false,
    });
    assert_eq!(plan_marked_cuts(&agg), vec![(33, 6)]);
    let elementwise = PhysicalPlan::ClusterArray(ClusterArrayOp::Elementwise {
        left: array("l"),
        right: array("r"),
        op: ArrayBinaryOp::Add,
        attr_idx: 0,
        prefix_bits: 0,
        system_time: pinned,
        valid_at_ms: None,
    });
    assert_eq!(plan_marked_cuts(&elementwise), vec![(33, 6)]);
}
