use super::*;
use crate::bridge::dispatch::{BridgeRequest, BridgeResponse};
use nodedb_bridge::buffer::{Consumer, Producer, RingBuffer};
use nodedb_types::{Surrogate, Value};

/// Holds the bridge endpoints + tempdir alive for the core's lifetime.
/// The tests drive `apply_point_put_vector_indexes` directly and never
/// tick the event loop, so the far ends are unused — they just must not
/// be dropped.
struct CoreHarness {
    core: CoreLoop,
    _req_tx: Producer<BridgeRequest>,
    _resp_rx: Consumer<BridgeResponse>,
    _dir: tempfile::TempDir,
}

fn make_core() -> CoreHarness {
    let dir = tempfile::tempdir().expect("tempdir");
    let (req_tx, req_rx) = RingBuffer::channel::<BridgeRequest>(64);
    let (resp_tx, resp_rx) = RingBuffer::channel::<BridgeResponse>(64);
    let core = CoreLoop::open(
        crate::data::executor::core_loop::CoreOpenParams::unencrypted(
            0,
            req_rx,
            resp_tx,
            dir.path(),
            std::sync::Arc::new(nodedb_types::OrdinalClock::new()),
            crate::data::executor::core_loop::test_governor(),
        ),
    )
    .expect("open core");
    CoreHarness {
        core,
        _req_tx: req_tx,
        _resp_rx: resp_rx,
        _dir: dir,
    }
}

/// Register a bare (default-"embedding") schemaless vector field so the put
/// path's schemaless indexing branch fires for it.
fn register_bare_field(core: &mut CoreLoop, db_id: u64, tid: u64, collection: &str) {
    core.vector_params.insert(
        (
            nodedb_types::DatabaseId::new(db_id),
            crate::types::TenantId::new(tid),
            collection.to_string(),
        ),
        crate::engine::vector::hnsw::HnswParams::default(),
    );
}

/// Register a named schemaless vector field (`{collection}:{field}`).
fn register_named_field(core: &mut CoreLoop, db_id: u64, tid: u64, collection: &str, field: &str) {
    core.vector_params.insert(
        (
            nodedb_types::DatabaseId::new(db_id),
            crate::types::TenantId::new(tid),
            format!("{collection}:{field}"),
        ),
        crate::engine::vector::hnsw::HnswParams::default(),
    );
}

/// A schemaless document body carrying the named vector fields.
fn doc_with_vectors(fields: &[(&str, &[f32])]) -> Vec<u8> {
    let mut obj = std::collections::HashMap::new();
    for (name, vector) in fields {
        obj.insert(
            (*name).to_string(),
            Value::Array(vector.iter().map(|f| Value::Float(*f as f64)).collect()),
        );
    }
    nodedb_types::value_to_msgpack(&Value::Object(obj)).expect("encode doc")
}

fn live_count(core: &CoreLoop, db_id: u64, tid: u64, collection: &str, field: &str) -> usize {
    let key = CoreLoop::vector_index_key(db_id, tid, collection, field);
    core.vector_collections
        .get(&key)
        .map(|c| c.live_count())
        .unwrap_or(0)
}

fn physical_len(core: &CoreLoop, db_id: u64, tid: u64, collection: &str, field: &str) -> usize {
    let key = CoreLoop::vector_index_key(db_id, tid, collection, field);
    core.vector_collections
        .get(&key)
        .map(|c| c.len())
        .unwrap_or(0)
}

/// Regression for the latent HNSW duplicate-node bug: a second `PointPut`
/// for the same surrogate — a live overwrite, or a replayed duplicate WAL
/// record — must replace the surrogate's prior vector node rather than
/// append a second one that keeps scoring in KNN forever.
#[test]
fn second_put_for_same_surrogate_replaces_not_duplicates_vector_node() {
    let mut harness = make_core();
    let core = &mut harness.core;

    let db_id = 0u64;
    let tid = 1u64;
    let collection = "docs";
    let surrogate = Surrogate::new(1);
    let storage_key = crate::engine::document::store::StorageKey::for_surrogate(surrogate);

    register_bare_field(core, db_id, tid, collection);

    let first = doc_with_vectors(&[("embedding", &[1.0, 0.0, 0.0])]);
    core.apply_point_put_vector_indexes(
        VectorIndexPutParams {
            database_id: db_id,
            tid,
            collection,
            storage_key,
            value: &first,
            wal_lsn: 0,
            sys_from: 1,
            replaces_row: true,
        },
        &mut Vec::new(),
    )
    .expect("vector indexing must accept this fixture");

    let second = doc_with_vectors(&[("embedding", &[0.0, 1.0, 0.0])]);
    core.apply_point_put_vector_indexes(
        VectorIndexPutParams {
            database_id: db_id,
            tid,
            collection,
            storage_key,
            value: &second,
            wal_lsn: 0,
            sys_from: 1,
            replaces_row: true,
        },
        &mut Vec::new(),
    )
    .expect("vector indexing must accept this fixture");

    assert_eq!(
        physical_len(core, db_id, tid, collection, "embedding"),
        2,
        "both puts must have physically indexed (guards against a silent no-op false pass)"
    );
    assert_eq!(
        live_count(core, db_id, tid, collection, "embedding"),
        1,
        "second put for the same surrogate must replace the prior node, not append a duplicate"
    );
}

/// Regression for the multi-vector-field case: a single put of a document
/// carrying TWO vector fields must leave exactly one live node in EACH
/// field's index. A whole-doc remove-before-insert inside the per-field
/// loop would delete the first field's just-inserted node while processing
/// the second, wiping every field but the last — breaking MetaEmbed /
/// ColBERT multi-vector collections on every put.
#[test]
fn single_put_with_two_vector_fields_keeps_one_live_node_each() {
    let mut harness = make_core();
    let core = &mut harness.core;

    let db_id = 0u64;
    let tid = 1u64;
    let collection = "docs";
    let surrogate = Surrogate::new(1);
    let storage_key = crate::engine::document::store::StorageKey::for_surrogate(surrogate);

    register_named_field(core, db_id, tid, collection, "embedding");
    register_named_field(core, db_id, tid, collection, "title_vec");

    let doc = doc_with_vectors(&[
        ("embedding", &[1.0, 0.0, 0.0]),
        ("title_vec", &[0.0, 1.0, 0.0, 0.0]),
    ]);
    core.apply_point_put_vector_indexes(
        VectorIndexPutParams {
            database_id: db_id,
            tid,
            collection,
            storage_key,
            value: &doc,
            wal_lsn: 0,
            sys_from: 1,
            replaces_row: true,
        },
        &mut Vec::new(),
    )
    .expect("vector indexing must accept this fixture");

    assert_eq!(
        live_count(core, db_id, tid, collection, "embedding"),
        1,
        "the `embedding` field must keep its live node — not be wiped by the sibling field's put"
    );
    assert_eq!(
        live_count(core, db_id, tid, collection, "title_vec"),
        1,
        "the `title_vec` field must have exactly one live node"
    );
}

/// A vector write over an indexed row replaces the node the document put
/// recorded. Deleting the row must remove the node that replaced it, or
/// the deleted row's vector keeps scoring in searches.
#[test]
fn deleting_a_row_removes_the_node_a_vector_write_bound_to_it() {
    let mut harness = make_core();
    let core = &mut harness.core;
    let (db_id, tid, collection) = (0u64, 1u64, "docs");
    let surrogate = Surrogate::new(1);
    let storage_key = crate::engine::document::store::StorageKey::for_surrogate(surrogate);
    register_bare_field(core, db_id, tid, collection);

    let doc = doc_with_vectors(&[("embedding", &[1.0, 0.0, 0.0])]);
    core.apply_point_put_vector_indexes(
        VectorIndexPutParams {
            database_id: db_id,
            tid,
            collection,
            storage_key,
            value: &doc,
            wal_lsn: 0,
            sys_from: 1,
            replaces_row: true,
        },
        &mut Vec::new(),
    )
    .expect("vector indexing must accept this fixture");
    let key = CoreLoop::vector_index_key(db_id, tid, collection, "embedding");
    core.vector_collections
        .get_mut(&key)
        .expect("collection")
        .insert_with_surrogate(vec![0.0, 1.0, 0.0], surrogate)
        .expect("vector write");
    assert_eq!(live_count(core, db_id, tid, collection, "embedding"), 1);

    let removed = core.remove_document_vector_indexes(db_id, tid, collection, storage_key, 2);
    assert_eq!(removed.len(), 1);
    assert_eq!(
        live_count(core, db_id, tid, collection, "embedding"),
        0,
        "the node bound to the deleted row must be gone"
    );
}

/// A put over a row whose surrogate binds a node no `vector_doc_map`
/// entry records displaces that node. Reversing the put's undo entries
/// brings the node and its binding back.
#[test]
fn undoing_a_put_restores_a_displaced_unrecorded_node() {
    let mut harness = make_core();
    let core = &mut harness.core;
    let (db_id, tid, collection) = (0u64, 1u64, "docs");
    let surrogate = Surrogate::new(1);
    let storage_key = crate::engine::document::store::StorageKey::for_surrogate(surrogate);
    register_bare_field(core, db_id, tid, collection);

    // A direct vector write binds a node to the surrogate. It records no
    // `vector_doc_map` entry.
    let key = CoreLoop::vector_index_key(db_id, tid, collection, "embedding");
    core.ensure_vector_collection(&key, &key, 3)
        .expect("vector index");
    let direct = core
        .vector_collections
        .get_mut(&key)
        .expect("collection")
        .insert_with_surrogate(vec![0.0, 1.0, 0.0], surrogate)
        .expect("vector write");

    let doc = doc_with_vectors(&[("embedding", &[1.0, 0.0, 0.0])]);
    let mut undo = Vec::new();
    core.apply_point_put_vector_indexes(
        VectorIndexPutParams {
            database_id: db_id,
            tid,
            collection,
            storage_key,
            value: &doc,
            wal_lsn: 0,
            sys_from: 1,
            replaces_row: true,
        },
        &mut undo,
    )
    .expect("vector indexing must accept this fixture");
    assert_eq!(live_count(core, db_id, tid, collection, "embedding"), 1);
    assert_ne!(
        core.vector_collections
            .get(&key)
            .and_then(|c| c.local_for_surrogate(surrogate)),
        Some(direct),
        "the put must bind its own node"
    );

    core.undo_memory_effects(db_id, tid, undo)
        .expect("the put's entries reverse");

    let coll = core.vector_collections.get(&key).expect("collection stays");
    assert_eq!(coll.live_count(), 1, "only the displaced node is live");
    assert_eq!(
        coll.local_for_surrogate(surrogate),
        Some(direct),
        "the displaced node is bound to the surrogate again"
    );
    assert!(
        core.vector_doc_map.is_empty(),
        "the put's `vector_doc_map` entry is gone, and none existed before"
    );
}

/// A schemaless vector arriving as an SQL string literal must be parsed
/// and indexed like an `ARRAY[...]` literal.
///
/// `INSERT ... VALUES ('id', '[0.1, 0.2, ...]')` carries the vector as a
/// text literal — the planner's `SqlValue::String` — which decodes to
/// `Value::String` in the document body. The put path parses it through
/// the same grammar as the strict UPDATE coerce path, so the document is
/// indexed and the durable-store rebuild finds it.
#[test]
fn json_string_embedding_is_indexed_not_silently_dropped() {
    let mut harness = make_core();
    let core = &mut harness.core;

    let db_id = 0u64;
    let tid = 1u64;
    let collection = "docs";
    let surrogate = Surrogate::new(1);
    let storage_key = crate::engine::document::store::StorageKey::for_surrogate(surrogate);

    register_bare_field(core, db_id, tid, collection);

    // Embedding arrives as a JSON-array string literal, the shape the
    // planner's SqlValue::String produces.
    let body = nodedb_types::value_to_msgpack(&Value::Object(std::collections::HashMap::from([(
        "embedding".to_string(),
        Value::String("[0.1, 0.2, 0.3]".to_string()),
    )])))
    .expect("encode doc");

    core.apply_point_put_vector_indexes(
        VectorIndexPutParams {
            database_id: db_id,
            tid,
            collection,
            storage_key,
            value: &body,
            wal_lsn: 0,
            sys_from: 1,
            replaces_row: true,
        },
        &mut Vec::new(),
    )
    .expect("vector indexing must accept a JSON-string embedding");

    assert_eq!(
        live_count(core, db_id, tid, collection, "embedding"),
        1,
        "a JSON-string embedding must be indexed, not silently dropped"
    );
}

/// A malformed JSON-string embedding must reject the put — a document
/// that silently loses its embedding is indistinguishable from one that
/// never had one.
#[test]
fn malformed_json_string_embedding_rejects_the_put() {
    let mut harness = make_core();
    let core = &mut harness.core;

    let db_id = 0u64;
    let tid = 1u64;
    let collection = "docs";
    let surrogate = Surrogate::new(1);
    let storage_key = crate::engine::document::store::StorageKey::for_surrogate(surrogate);

    register_bare_field(core, db_id, tid, collection);

    for bad in ["not-json", "7", "[0.1, \"bad\"]", "{}", "[nan]"] {
        let body = nodedb_types::value_to_msgpack(&Value::Object(std::collections::HashMap::from(
            [("embedding".to_string(), Value::String(bad.to_string()))],
        )))
        .expect("encode doc");

        let res = core.apply_point_put_vector_indexes(
            VectorIndexPutParams {
                database_id: db_id,
                tid,
                collection,
                storage_key,
                value: &body,
                wal_lsn: 0,
                sys_from: 1,
                replaces_row: true,
            },
            &mut Vec::new(),
        );

        assert!(
            matches!(res, Err(crate::Error::DataException { .. })),
            "malformed embedding '{bad}' must reject the put"
        );
        assert_eq!(
            live_count(core, db_id, tid, collection, "embedding"),
            0,
            "malformed embedding '{bad}' must not be indexed"
        );
    }
}

/// A document put the restored vector checkpoint's stamp names is not
/// indexed again on replay; one it does not name is indexed.
#[test]
fn a_put_the_vector_stamp_names_is_not_indexed_again() {
    let mut harness = make_core();
    let core = &mut harness.core;
    let (db_id, tid, collection) = (0u64, 1u64, "docs");
    register_bare_field(core, db_id, tid, collection);
    core.floors
        .replay_floors
        .vector
        .set(crate::types::replay_stamp::ReplayStamp {
            prefix: 5,
            applied_above: vec![crate::types::replay_stamp::LsnRange { start: 10, end: 10 }],
        });

    for (surrogate, wal_lsn) in [(1, 10), (2, 7)] {
        let storage_key =
            crate::engine::document::store::StorageKey::for_surrogate(Surrogate::new(surrogate));
        let doc = doc_with_vectors(&[("embedding", &[1.0, 0.0, 0.0])]);
        core.apply_point_put_vector_indexes(
            VectorIndexPutParams {
                database_id: db_id,
                tid,
                collection,
                storage_key,
                value: &doc,
                wal_lsn,
                sys_from: i64::try_from(wal_lsn).unwrap_or(i64::MAX),
                replaces_row: true,
            },
            &mut Vec::new(),
        )
        .expect("vector indexing must accept this fixture");
    }
    assert_eq!(
        physical_len(core, db_id, tid, collection, "embedding"),
        1,
        "the put at lsn 10 is held by the checkpoint; the in-flight put at lsn 7 is indexed"
    );
}
