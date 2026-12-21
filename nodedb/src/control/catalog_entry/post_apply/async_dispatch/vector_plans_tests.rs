use super::*;

fn stored() -> StoredVectorIndexParams {
    StoredVectorIndexParams {
        database_id: 7,
        tenant_id: 3,
        collection: "documents".to_string(),
        field_name: "embedding".to_string(),
        dim: 384,
        metric: "l2".to_string(),
        m: 32,
        ef_construction: 400,
        index_type: "hnsw_pq".to_string(),
        pq_m: 8,
        ivf_cells: 64,
        ivf_nprobe: 16,
        modification_hlc: nodedb_types::Hlc::ZERO,
    }
}

/// Every build parameter the catalog row carries reaches the plan. A field
/// dropped here is a follower index built with a different shape than the
/// node that ran the statement.
#[test]
fn set_params_plan_carries_every_stored_parameter() {
    let entry = stored();
    let PhysicalPlan::Vector(VectorOp::SetParams {
        collection,
        field_name,
        dim,
        m,
        ef_construction,
        metric,
        index_type,
        pq_m,
        ivf_cells,
        ivf_nprobe,
    }) = set_params_plan(&entry)
    else {
        panic!("set_params_plan must build a VectorOp::SetParams");
    };
    assert_eq!(collection.as_str(), "7/documents");
    assert_eq!(field_name, "embedding");
    assert_eq!(dim, 384);
    assert_eq!(m, 32);
    assert_eq!(ef_construction, 400);
    assert_eq!(metric, "l2");
    assert_eq!(index_type, "hnsw_pq");
    assert_eq!(pq_m, 8);
    assert_eq!(ivf_cells, 64);
    assert_eq!(ivf_nprobe, 16);
}

/// The reshape plan carries the committed HNSW shape, with `m0` at the
/// `2 * m` ratio every other install path applies. A core reshaped to a
/// different ratio diverges from one that seeds from the same row at boot.
#[test]
fn rebuild_plan_carries_the_committed_hnsw_shape() {
    let entry = stored();
    let PhysicalPlan::Vector(VectorOp::Rebuild {
        collection,
        field_name,
        m,
        m0,
        ef_construction,
    }) = rebuild_plan(&entry)
    else {
        panic!("rebuild_plan must build a VectorOp::Rebuild");
    };
    assert_eq!(collection.as_str(), "7/documents");
    assert_eq!(field_name, "embedding");
    assert_eq!(m, 32);
    assert_eq!(m0, 64);
    assert_eq!(ef_construction, 400);
}

/// The drop plan targets the same `(database, collection, field)` the
/// create plan installed, so it removes what the create built.
#[test]
fn drop_index_plan_targets_the_created_index() {
    let entry = stored();
    let PhysicalPlan::Vector(VectorOp::DropIndex {
        collection,
        field_name,
    }) = drop_index_plan(entry.database_id, &entry.collection, &entry.field_name)
    else {
        panic!("drop_index_plan must build a VectorOp::DropIndex");
    };
    assert_eq!(collection.as_str(), "7/documents");
    assert_eq!(field_name, "embedding");
}

/// An unnamed vector field keys on the empty string, matching
/// `CoreLoop::vector_index_key`'s default-field slot.
#[test]
fn an_unnamed_field_keeps_the_empty_field_slot() {
    let PhysicalPlan::Vector(VectorOp::DropIndex { field_name, .. }) =
        drop_index_plan(DatabaseId::DEFAULT.as_u64(), "documents", "")
    else {
        panic!("drop_index_plan must build a VectorOp::DropIndex");
    };
    assert!(field_name.is_empty());
}
