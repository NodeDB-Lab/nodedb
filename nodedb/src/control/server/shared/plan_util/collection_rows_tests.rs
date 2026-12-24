use nodedb_graph::{Direction, GraphTraversalOptions};
use nodedb_physical::physical_plan::BatchEdge;
use nodedb_types::geometry::{Geometry, SridGeometry};
use nodedb_types::{DatabaseId, QualifiedCollection, RlsWriteCheck, Surrogate};

use super::super::collection::extract_collection;
use crate::bridge::envelope::PhysicalPlan;

use super::*;

fn docs() -> QualifiedCollection {
    QualifiedCollection::new(DatabaseId::DEFAULT, "docs")
}

/// Assert every plan reports `docs`.
fn assert_names_docs(plans: Vec<PhysicalPlan>) {
    for plan in plans {
        assert_eq!(extract_collection(&plan), Some(docs().as_str()), "{plan:?}");
    }
}

fn backfill() -> DocumentOp {
    DocumentOp::BackfillIndex {
        collection: docs(),
        path: "$.f".into(),
        is_array: false,
        unique: false,
        case_insensitive: false,
        predicate: None,
        owner: nodedb_physical::physical_plan::DocIndexOwner::Declared,
        fence: nodedb_physical::physical_plan::DocIndexFence::default(),
    }
}

#[test]
fn document_row_ops_name_their_collection() {
    assert_names_docs(vec![
        PhysicalPlan::Document(backfill()),
        PhysicalPlan::Document(DocumentOp::MaterializeScan {
            collection: docs(),
            cursor: Vec::new(),
            count: 0,
            system_time: nodedb_types::SystemTimeScope::Current,
            raw_bodies: false,
            only_row: None,
        }),
        PhysicalPlan::Document(DocumentOp::ApplyBalanceDelta {
            collection: docs(),
            document_id: "d".into(),
            surrogate: Surrogate::new(1),
            column: "balance".into(),
            delta: "1".into(),
            join_column: "id".into(),
            join_value: "d".into(),
            declared_primary_key: None,
        }),
        PhysicalPlan::Document(DocumentOp::ResolveWrite(Box::new(backfill()))),
    ]);
}

#[test]
fn vector_row_ops_name_their_collection() {
    assert_names_docs(vec![
        PhysicalPlan::Vector(VectorOp::DeleteBySurrogate {
            collection: docs(),
            surrogate: None,
            field_name: String::new(),
            provenance: None,
        }),
        PhysicalPlan::Vector(VectorOp::QueryStats {
            collection: docs(),
            field_name: String::new(),
        }),
        PhysicalPlan::Vector(VectorOp::SparseInsert {
            collection: docs(),
            field_name: "terms".into(),
            doc_id: "d".into(),
            entries: vec![(1, 1.0)],
        }),
        PhysicalPlan::Vector(VectorOp::SparseSearch {
            collection: docs(),
            field_name: "terms".into(),
            query_entries: vec![(1, 1.0)],
            top_k: Some(1),
            filters: Vec::new(),
            rls_filters: Vec::new(),
            system_time: nodedb_types::SystemTimeScope::Current,
        }),
        PhysicalPlan::Vector(VectorOp::SparseDelete {
            collection: docs(),
            field_name: "terms".into(),
            doc_id: "d".into(),
        }),
        PhysicalPlan::Vector(VectorOp::MultiVectorInsert {
            collection: docs(),
            field_name: "tokens".into(),
            document_surrogate: Surrogate::new(1),
            pk_bytes: None,
            vectors: Vec::new(),
            count: 0,
            dim: 0,
        }),
        PhysicalPlan::Vector(VectorOp::MultiVectorDelete {
            collection: docs(),
            field_name: "tokens".into(),
            document_surrogate: Surrogate::new(1),
        }),
        PhysicalPlan::Vector(VectorOp::MultiVectorScoreSearch {
            collection: docs(),
            field_name: "tokens".into(),
            query_vector: vec![0.0],
            top_k: 1,
            ef_search: 0,
            mode: "max_sim".into(),
            system_time: nodedb_types::SystemTimeScope::Current,
        }),
    ]);
}

fn edge_delete() -> GraphOp {
    GraphOp::EdgeDelete {
        collection: docs(),
        src_id: "a".into(),
        label: "L".into(),
        dst_id: "b".into(),
        edge_id: String::new(),
        src_surrogate: Surrogate::new(1),
        dst_surrogate: Surrogate::new(2),
        rls_write_check: RlsWriteCheck::NoPolicyApplies,
        precondition: nodedb_physical::physical_plan::EdgePrecondition::Unconditional,
    }
}

#[test]
fn graph_row_ops_name_their_collection() {
    let scoped = || Some(docs());
    assert_names_docs(vec![
        PhysicalPlan::Graph(GraphOp::EdgePut {
            collection: docs(),
            src_id: "a".into(),
            label: "L".into(),
            dst_id: "b".into(),
            edge_id: String::new(),
            properties: Vec::new(),
            src_surrogate: Surrogate::new(1),
            dst_surrogate: Surrogate::new(2),
            valid_from_ms: None,
            valid_until_ms: None,
        }),
        PhysicalPlan::Graph(edge_delete()),
        PhysicalPlan::Graph(GraphOp::ResolveEdgeDelete(Box::new(edge_delete()))),
        PhysicalPlan::Graph(GraphOp::Hop {
            collection: scoped(),
            start_nodes: Vec::new(),
            edge_labels: Vec::new(),
            direction: Direction::Out,
            depth: 1,
            options: GraphTraversalOptions::default(),
            rls_filters: Vec::new(),
            frontier_bitmap: None,
            scope: nodedb_physical::physical_plan::GraphReadScope::default(),
        }),
        PhysicalPlan::Graph(GraphOp::Neighbors {
            collection: scoped(),
            node_id: "n".into(),
            edge_labels: Vec::new(),
            direction: Direction::Out,
            rls_filters: Vec::new(),
            scope: nodedb_physical::physical_plan::GraphReadScope::default(),
        }),
        PhysicalPlan::Graph(GraphOp::NeighborsMulti {
            collection: scoped(),
            node_ids: Vec::new(),
            edge_labels: Vec::new(),
            direction: Direction::Out,
            max_results: 0,
            rls_filters: Vec::new(),
            edge_predicate: Vec::new(),
            with_properties: false,
            with_weights: false,
            scope: nodedb_physical::physical_plan::GraphReadScope::default(),
        }),
        PhysicalPlan::Graph(GraphOp::Path {
            collection: scoped(),
            src: "a".into(),
            dst: "b".into(),
            edge_labels: Vec::new(),
            max_depth: 1,
            options: GraphTraversalOptions::default(),
            rls_filters: Vec::new(),
            frontier_bitmap: None,
            scope: nodedb_physical::physical_plan::GraphReadScope::default(),
        }),
        PhysicalPlan::Graph(GraphOp::Subgraph {
            collection: scoped(),
            start_nodes: Vec::new(),
            edge_labels: Vec::new(),
            depth: 1,
            options: GraphTraversalOptions::default(),
            rls_filters: Vec::new(),
            scope: nodedb_physical::physical_plan::GraphReadScope::default(),
        }),
        PhysicalPlan::Graph(GraphOp::Stats {
            collection: scoped(),
            as_of: None,
        }),
        PhysicalPlan::Graph(GraphOp::TemporalNeighbors {
            collection: docs(),
            node_id: "n".into(),
            edge_label: None,
            direction: Direction::Out,
            scope: nodedb_physical::physical_plan::GraphReadScope::default(),
            rls_filters: Vec::new(),
        }),
        PhysicalPlan::Graph(GraphOp::NodeEdgeGuard {
            collection: docs(),
            node_id: "n".into(),
            expected: Vec::<BatchEdge>::new(),
        }),
        PhysicalPlan::Graph(GraphOp::NodePresenceGuard {
            collection: docs(),
            vshard: 0,
            present: Vec::new(),
            absent: Vec::new(),
        }),
        PhysicalPlan::Graph(GraphOp::TruncateEdges {
            collection: docs(),
            vshard: 0,
        }),
        PhysicalPlan::Graph(GraphOp::NodePresenceRead {
            collection: docs(),
            vshard: 0,
            ids: Vec::new(),
        }),
    ]);
}

/// An unscoped traversal names no collection.
#[test]
fn an_unscoped_traversal_names_no_collection() {
    let plan = PhysicalPlan::Graph(GraphOp::Stats {
        collection: None,
        as_of: None,
    });
    assert_eq!(extract_collection(&plan), None);
}

#[test]
fn columnar_and_spatial_row_ops_name_their_collection() {
    assert_names_docs(vec![
        PhysicalPlan::Columnar(ColumnarOp::ResolveDml {
            collection: docs(),
            filters: Vec::new(),
            updates: Vec::new(),
            is_update: true,
            rls_write_check: RlsWriteCheck::NoPolicyApplies,
            system_time: nodedb_types::SystemTimeScope::Current,
        }),
        PhysicalPlan::Columnar(ColumnarOp::MaterializeScan {
            collection: docs(),
            cursor: Vec::new(),
            count: 0,
            system_as_of_ms: None,
        }),
        PhysicalPlan::Spatial(SpatialOp::Insert {
            collection: docs(),
            field: "location".into(),
            surrogate: Surrogate::new(1),
            geometry: SridGeometry::wgs84(Geometry::point(0.0, 0.0)),
            provenance: None,
        }),
        PhysicalPlan::Spatial(SpatialOp::Delete {
            collection: docs(),
            field: "location".into(),
            surrogate: None,
            provenance: None,
        }),
    ]);
}
