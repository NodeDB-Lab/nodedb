use nodedb_types::{DatabaseId, Surrogate, Value};

use super::*;
use crate::data::executor::core_loop::tests::make_core_with_dir;
use crate::data::executor::handlers::point::apply_put::VectorIndexPutParams;
use crate::engine::document::store::StorageKey;
use crate::engine::vector::hnsw::HnswParams;
use crate::types::TenantId;

#[test]
fn named_vector_index_does_not_hide_bare_default_embedding_field() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _req, _resp) = make_core_with_dir(dir.path());
    let (db_id, tid, collection) = (0u64, 1u64, "docs");
    let db = DatabaseId::new(db_id);
    let tenant = TenantId::new(tid);

    core.vector_params
        .insert((db, tenant, collection.to_string()), HnswParams::default());
    core.vector_params.insert(
        (db, tenant, format!("{collection}:title_vec")),
        HnswParams::default(),
    );

    let mut fields = core.schemaless_vector_field_names(db_id, tid, collection);
    fields.sort();
    assert_eq!(fields, vec!["embedding", "title_vec"]);

    let doc = nodedb_types::value_to_msgpack(&Value::Object(std::collections::HashMap::from([
        (
            "embedding".to_string(),
            Value::Array(vec![Value::Float(1.0), Value::Float(0.0)]),
        ),
        (
            "title_vec".to_string(),
            Value::Array(vec![
                Value::Float(0.0),
                Value::Float(1.0),
                Value::Float(0.0),
            ]),
        ),
    ])))
    .expect("encode doc");

    let inserted = core
        .apply_point_put_vector_indexes(
            VectorIndexPutParams {
                database_id: db_id,
                tid,
                collection,
                storage_key: StorageKey::for_surrogate(Surrogate::new(1)),
                value: &doc,
                wal_lsn: 0,
                sys_from: 1,
                replaces_row: false,
            },
            &mut Vec::new(),
        )
        .expect("put vector indexes");
    assert_eq!(inserted, 2);

    let emb_key = CoreLoop::vector_index_key(db_id, tid, collection, DEFAULT_VECTOR_FIELD);
    let title_key = CoreLoop::vector_index_key(db_id, tid, collection, "title_vec");
    assert_eq!(
        core.vector_collections
            .get(&emb_key)
            .map(|c| c.live_count()),
        Some(1)
    );
    assert_eq!(
        core.vector_collections
            .get(&title_key)
            .map(|c| c.live_count()),
        Some(1)
    );

    // If an explicit field-qualified "embedding" entry also exists, it must not duplicate.
    core.vector_params.insert(
        (db, tenant, format!("{collection}:{DEFAULT_VECTOR_FIELD}")),
        HnswParams::default(),
    );
    let mut fields_with_qualified = core.schemaless_vector_field_names(db_id, tid, collection);
    fields_with_qualified.sort();
    assert_eq!(fields_with_qualified, vec!["embedding", "title_vec"]);
}
