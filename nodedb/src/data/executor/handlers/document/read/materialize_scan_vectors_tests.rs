use nodedb_vector::collection::VectorCollection;
use nodedb_vector::hnsw::HnswParams;

use super::*;
use crate::data::executor::core_loop::tests::make_core_with_dir;

/// A row carries its node in each index of its collection, and an
/// index of another collection whose name it prefixes is no index of
/// it.
#[test]
fn a_row_carries_its_node_in_each_index_of_its_collection() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _req, _resp) = make_core_with_dir(dir.path());
    let row = Surrogate::new(5);
    for (collection, field, vector) in [
        ("docs", "emb", vec![1.0, 0.0]),
        ("docs", "", vec![0.0, 1.0]),
        ("docs2", "emb", vec![0.5, 0.5]),
    ] {
        let mut coll = VectorCollection::new(2, HnswParams::default());
        coll.insert_at(vector, row, 10).expect("insert");
        core.vector_collections
            .insert(CoreLoop::vector_index_key(0, 1, collection, field), coll);
    }
    let indexes = core.collection_vector_indexes(0, 1, "docs");
    let fields: Vec<&str> = indexes.iter().map(|i| i.field_name.as_str()).collect();
    assert_eq!(fields, vec!["", "emb"]);

    let bytes = core
        .copied_vector_nodes(&indexes, row, None)
        .expect("export");
    let nodes = CopiedVectorNodes::decode(&bytes).expect("decode");
    assert_eq!(nodes.len(), 2);
    assert_eq!(nodes[1].field_name, "emb");
    assert_eq!(nodes[1].vectors, vec![vec![1.0, 0.0]]);
    assert_eq!(nodes[1].sys_from, 10);
    assert!(
        core.copied_vector_nodes(&indexes, row, Some(5))
            .expect("export")
            .is_empty(),
        "a cut before the row's node carries none"
    );
}
