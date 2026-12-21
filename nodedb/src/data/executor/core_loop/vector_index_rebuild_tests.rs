use crate::data::executor::core_loop::tests::make_core_with_dir;
use crate::engine::document::store::StorageKey;

const COLLECTION: &str = "rebuild_vec";

fn entry() -> nodedb_types::StoredVectorIndexParams {
    nodedb_types::StoredVectorIndexParams {
        database_id: crate::types::DatabaseId::DEFAULT.as_u64(),
        tenant_id: 1,
        collection: COLLECTION.to_string(),
        field_name: "embedding".to_string(),
        dim: 3,
        metric: "cosine".to_string(),
        m: 0,
        ef_construction: 0,
        index_type: String::new(),
        pq_m: 0,
        ivf_cells: 0,
        ivf_nprobe: 0,
        modification_hlc: nodedb_types::Hlc::ZERO,
    }
}

/// A store row that does not read fails the rebuild. A rebuild that
/// continues publishes an index without that row, and boot reports success.
#[test]
fn a_row_that_does_not_read_fails_the_rebuild() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _req_tx, _resp_rx) = make_core_with_dir(dir.path());
    let db = crate::types::DatabaseId::DEFAULT.as_u64();
    let key = StorageKey::for_surrogate(nodedb_types::Surrogate::new(9));
    core.sparse
        .corrupt_current_version_for_test(db, 1, COLLECTION, &key);

    let error = core
        .rebuild_vector_indexes_from_store(&[entry()])
        .expect_err("an unreadable row fails the rebuild");

    assert!(
        matches!(error, crate::Error::Storage { ref detail, .. } if detail.contains(COLLECTION)),
        "{error}"
    );
}

#[test]
fn an_empty_store_rebuilds_without_error() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _req_tx, _resp_rx) = make_core_with_dir(dir.path());
    core.rebuild_vector_indexes_from_store(&[entry()])
        .expect("nothing to read");
}
