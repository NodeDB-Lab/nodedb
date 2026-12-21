use nodedb_types::{PayloadIndexKind, Surrogate};
use nodedb_vector::collection::{FilterPredicate, VectorCollection};
use nodedb_vector::hnsw::HnswParams;

use super::*;
use crate::data::executor::core_loop::tests::make_core_with_dir;

fn tag(value: &str) -> HashMap<String, Value> {
    HashMap::from([("tag".to_string(), Value::String(value.into()))])
}

fn admitted(core: &CoreLoop, key: &VectorIndexKey, value: &str) -> Vec<u32> {
    core.vector_collections[key]
        .payload
        .pre_filter(&FilterPredicate::Eq {
            field: "tag".into(),
            value: Value::String(value.into()),
        })
        .expect("an indexed field")
        .iter()
        .collect()
}

/// The undo removes the added row and puts the taken row back.
#[test]
fn the_undo_restores_the_taken_row() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _req, _resp) = make_core_with_dir(dir.path());
    let key = CoreLoop::vector_index_key(0, 1, "vp", "emb");
    let mut coll = VectorCollection::new(2, HnswParams::default());
    coll.payload
        .add_index("tag".to_string(), PayloadIndexKind::Equality);
    let old = coll
        .insert_at(vec![1.0, 0.0], Surrogate::new(3), 10)
        .expect("old node");
    let new = coll
        .insert_at(vec![0.0, 1.0], Surrogate::new(3), 20)
        .expect("new node");
    coll.payload.insert_row(new, &tag("b"));
    core.vector_collections.insert(key.clone(), coll);

    core.apply_undo_vector_payload_rows(VectorPayloadRowsUndo {
        index_key: key.clone(),
        removed: Some(PayloadRow {
            node_id: old,
            fields: tag("a"),
        }),
        inserted: Some(PayloadRow {
            node_id: new,
            fields: tag("b"),
        }),
    });
    assert_eq!(admitted(&core, &key, "a"), vec![old]);
    assert!(admitted(&core, &key, "b").is_empty());
}
