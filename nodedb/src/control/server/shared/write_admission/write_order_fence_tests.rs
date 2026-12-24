use super::*;
use nodedb_types::{DatabaseId, QualifiedCollection, Surrogate};

fn point_update(resolved_sum_targets: usize) -> PhysicalPlan {
    PhysicalPlan::Document(DocumentOp::PointUpdate {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "docs"),
        document_id: "d1".to_string(),
        surrogate: Some(Surrogate::new(1)),
        pk_bytes: Vec::new(),
        updates: Vec::new(),
        returning: None,
        rls_filters: Vec::new(),
        rls_write_check: nodedb_types::RlsWriteCheck::pending_injection(),
        resolved_sum_targets: (0..resolved_sum_targets)
            .map(|i| {
                nodedb_physical::physical_plan::ResolvedSumTarget::new(
                    "totals",
                    "k",
                    Surrogate::new(100 + i as u32),
                )
            })
            .collect(),
        declared_primary_key: None,
        valid_time: Default::default(),
    })
}

#[test]
fn a_single_row_write_is_scoped_to_its_row() {
    assert!(matches!(
        row_write_scope(&point_update(0)),
        Some(WriteScope::Row(_))
    ));
}

#[test]
fn a_write_that_folds_a_target_row_spans_rows() {
    assert!(matches!(
        row_write_scope(&point_update(1)),
        Some(WriteScope::Rows)
    ));
}

#[test]
fn an_edge_batch_spans_rows() {
    let plan = PhysicalPlan::Graph(GraphOp::EdgePutBatch {
        edges: vec![nodedb_physical::physical_plan::BatchEdge {
            collection: QualifiedCollection::new(DatabaseId::DEFAULT, "knows"),
            src_id: "a".into(),
            label: "KNOWS".into(),
            dst_id: "b".into(),
            edge_id: String::new(),
            src_surrogate: Surrogate::new(1),
            dst_surrogate: Surrogate::new(2),
            valid_from_ms: None,
            valid_until_ms: None,
            properties: Vec::new(),
            precondition: nodedb_physical::physical_plan::EdgePrecondition::Unconditional,
        }],
    });
    assert!(matches!(row_write_scope(&plan), Some(WriteScope::Rows)));
}

#[test]
fn a_predicate_write_spans_rows() {
    let plan = PhysicalPlan::Document(DocumentOp::Truncate {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "docs"),
        restart_identity: false,
        resolved_sum_targets: Vec::new(),
        declared_primary_key: None,
    });
    assert!(matches!(row_write_scope(&plan), Some(WriteScope::Rows)));
}

#[test]
fn a_read_takes_no_order() {
    let plan = PhysicalPlan::Document(DocumentOp::EstimateCount {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "docs"),
        field: "f".into(),
    });
    assert!(row_write_scope(&plan).is_none());
}

/// An exclusive holder keeps every other write of its vShard out, and a
/// write of another vShard proceeds.
#[tokio::test]
async fn an_exclusive_holder_excludes_its_vshard_only() {
    let fence = WriteOrderFence::new();
    let held = fence.shard(VShardId::new(3)).write_owned().await;
    assert!(fence.shard(VShardId::new(3)).try_read_owned().is_err());
    assert!(fence.shard(VShardId::new(4)).try_read_owned().is_ok());
    drop(held);
    assert!(fence.shard(VShardId::new(3)).try_read_owned().is_ok());
}
