use nodedb_types::Surrogate;

use super::*;
use crate::data::executor::core_loop::tests::make_core_with_dir;
use crate::engine::vector::collection::VectorCollection;
use crate::engine::vector::distance::DistanceMetric;
use crate::engine::vector::hnsw::HnswParams;

const TID: u64 = 1;

/// A row whose node no `vector_doc_map` entry records, as after a
/// restart or a snapshot install, still loses its node on delete: the
/// surrogate binding names it. Undo binds it again.
#[test]
fn a_delete_ends_the_bound_node_the_map_does_not_record() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _req, _resp) = make_core_with_dir(dir.path());
    let key = CoreLoop::vector_index_key(0, TID, "docs", "emb");
    core.vector_params
        .insert(key.clone(), HnswParams::default());
    let row = Surrogate::new(4);
    let mut coll = VectorCollection::new(2, HnswParams::default());
    coll.insert_at(vec![1.0, 0.0], row, 10).expect("insert");
    core.vector_collections.insert(key.clone(), coll);
    assert!(core.vector_doc_map.is_empty(), "no recorded entry");

    let deltas =
        core.remove_document_vector_indexes(0, TID, "docs", StorageKey::for_surrogate(row), 20);
    assert_eq!(deltas.len(), 1);
    assert_eq!(deltas[0].removal, VectorRemoval::Bound);
    let live = |core: &CoreLoop| core.vector_collections.get(&key).map(|c| c.live_count());
    assert_eq!(live(&core), Some(0), "the delete ends the node");
    assert_eq!(
        core.vector_collections
            .get(&key)
            .and_then(|c| c.vector_for_surrogate_at(row, 15)),
        Some(vec![1.0, 0.0]),
        "a read below the delete still finds it"
    );

    let undo = deltas
        .into_iter()
        .map(VectorIndexDelta::into_delete_undo)
        .collect();
    core.undo_memory_effects(0, TID, undo).expect("undo");
    assert_eq!(live(&core), Some(1), "undo revives the node");
    assert!(core.vector_doc_map.is_empty(), "undo records no map entry");
}

/// A row's multi-vector document ends with the row in an index the
/// collection declares no field for. A read below the removal scores it,
/// and undo revives it with its membership.
#[test]
fn a_delete_ends_the_rows_multi_vector_document() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _req, _resp) = make_core_with_dir(dir.path());
    let key = CoreLoop::vector_index_key(0, TID, "docs", "tokens");
    let row = Surrogate::new(9);
    let mut coll = VectorCollection::new(2, HnswParams::default());
    let ids = coll
        .insert_multi_vector_at(&[&[1.0, 0.0], &[0.0, 1.0]], row, 10)
        .expect("insert");
    core.vector_collections.insert(key.clone(), coll);

    let deltas =
        core.remove_document_vector_indexes(0, TID, "docs", StorageKey::for_surrogate(row), 20);
    assert_eq!(deltas.len(), 1);
    assert_eq!(
        deltas[0].removal,
        VectorRemoval::MultiVector {
            members: ids.clone(),
            ended: ids.clone(),
        }
    );
    let coll = core.vector_collections.get(&key).expect("index");
    assert_eq!(coll.live_count(), 0);
    assert!(coll.multi_vector_documents().is_empty());
    let at_cut = coll
        .search_at(&[1.0, 0.0], 10, 32, DistanceMetric::L2, None, 15)
        .expect("search");
    assert_eq!(
        at_cut.len(),
        2,
        "a read below the delete scores the document"
    );

    let undo = deltas
        .into_iter()
        .map(VectorIndexDelta::into_delete_undo)
        .collect();
    core.undo_memory_effects(0, TID, undo).expect("undo");
    let coll = core.vector_collections.get(&key).expect("index");
    assert_eq!(coll.live_count(), 2);
    assert_eq!(coll.multi_vector_documents(), vec![row]);
}
