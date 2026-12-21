use super::*;
use crate::bridge::dispatch::{BridgeRequest, BridgeResponse};
use crate::engine::document::store::CollectionConfig;
use nodedb_bridge::buffer::{Consumer, Producer, RingBuffer};
use nodedb_physical::physical_plan::StorageMode;
use nodedb_types::columnar::{ColumnDef, ColumnType, StrictSchema};
use nodedb_types::{Surrogate, Value};

/// Holds the bridge endpoints + tempdir alive for the core's lifetime. The
/// tests drive `apply_point_put_sparse_indexes` directly and never tick the
/// event loop, so the far ends are unused — they just must not be dropped.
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

/// Seed a strict collection whose schema declares a `SparseVector` column
/// named `field`, so `strict_sparse_fields` reports it.
fn register_strict_sparse(core: &mut CoreLoop, tid: u64, collection: &str, field: &str) {
    let schema = StrictSchema::new(vec![
        ColumnDef::required("_rowid", ColumnType::Int64),
        ColumnDef::nullable(field, ColumnType::SparseVector),
    ])
    .expect("schema");
    let config =
        CollectionConfig::new(collection).with_storage_mode(StorageMode::Strict { schema });
    core.doc_configs.insert(
        (
            crate::types::DatabaseId::DEFAULT,
            crate::types::TenantId::new(tid),
            collection.to_string(),
        ),
        config,
    );
}

/// A document body carrying a sparse-vector string literal for `field`.
fn doc_with_sparse(field: &str, literal: &str) -> Vec<u8> {
    let mut obj = std::collections::HashMap::new();
    obj.insert(field.to_string(), Value::String(literal.into()));
    nodedb_types::value_to_msgpack(&Value::Object(obj)).expect("encode doc")
}

/// Put `body` as row `surrogate` of `collection` at `sys_from`.
fn put(core: &mut CoreLoop, at: (u64, u64, &str), surrogate: u32, body: &[u8], sys_from: i64) {
    let (database_id, tid, collection) = at;
    core.apply_point_put_sparse_indexes(
        SparseIndexPut {
            database_id,
            tid,
            collection,
            storage_key: StorageKey::for_surrogate(Surrogate::new(surrogate)),
            value: body,
            sys_from,
        },
        &mut Vec::new(),
    );
}

fn doc_count(core: &CoreLoop, db: u64, tid: u64, collection: &str, field: &str) -> usize {
    let key = CoreLoop::sparse_index_key(db, tid, collection, field);
    core.sparse_vector_indexes
        .get(&key)
        .map(|idx| idx.doc_count())
        .unwrap_or(0)
}

/// A put of a strict document carrying a `SparseVector` field must upsert
/// exactly one document into that field's sparse inverted index, under the
/// hex-surrogate row key.
#[test]
fn put_indexes_sparse_field_once() {
    let mut harness = make_core();
    let core = &mut harness.core;

    let db = 0u64;
    let tid = 1u64;
    let collection = "docs";
    let field = "terms";

    register_strict_sparse(core, tid, collection, field);

    let doc = doc_with_sparse(field, "{3:0.5, 7:1.5}");
    put(core, (db, tid, collection), 1, &doc, 10);

    assert_eq!(
        doc_count(core, db, tid, collection, field),
        1,
        "the put must index exactly one document in the sparse field's index"
    );
}

/// A second put for the same row key must replace (upsert), not duplicate —
/// the sparse index stays at one document.
#[test]
fn second_put_for_same_row_key_replaces_not_duplicates() {
    let mut harness = make_core();
    let core = &mut harness.core;

    let db = 0u64;
    let tid = 1u64;
    let collection = "docs";
    let field = "terms";

    register_strict_sparse(core, tid, collection, field);

    put(
        core,
        (db, tid, collection),
        1,
        &doc_with_sparse(field, "{3:0.5, 7:1.5}"),
        10,
    );
    put(
        core,
        (db, tid, collection),
        1,
        &doc_with_sparse(field, "{1:0.9}"),
        20,
    );

    assert_eq!(
        doc_count(core, db, tid, collection, field),
        1,
        "a second put for the same row key must replace the prior entry, not append a duplicate"
    );
}

/// `remove_document_sparse_indexes` must drop the document's entry, taking
/// the field's index back to zero documents.
#[test]
fn remove_drops_sparse_entry() {
    let mut harness = make_core();
    let core = &mut harness.core;

    let db = 0u64;
    let tid = 1u64;
    let collection = "docs";
    let field = "terms";

    register_strict_sparse(core, tid, collection, field);

    put(
        core,
        (db, tid, collection),
        1,
        &doc_with_sparse(field, "{3:0.5, 7:1.5}"),
        10,
    );
    assert_eq!(doc_count(core, db, tid, collection, field), 1);

    let mut undo = Vec::new();
    core.remove_document_sparse_indexes(
        db,
        tid,
        collection,
        StorageKey::for_surrogate(Surrogate::new(1)),
        20,
        &mut undo,
    );
    assert_eq!(
        doc_count(core, db, tid, collection, field),
        0,
        "remove must drop the document from the sparse field's index"
    );
    assert_eq!(undo.len(), 1, "the removal pushes one undo entry");
}

/// Reversing a removal's undo entries puts the document's postings back
/// under the same internal id.
#[test]
fn undoing_a_remove_restores_the_sparse_entry() {
    let mut harness = make_core();
    let core = &mut harness.core;
    let (db, tid, collection, field) = (0u64, 1u64, "docs", "terms");
    register_strict_sparse(core, tid, collection, field);
    let row = StorageKey::for_surrogate(Surrogate::new(1));

    put(
        core,
        (db, tid, collection),
        1,
        &doc_with_sparse(field, "{3:0.5, 7:1.5}"),
        10,
    );
    let key = CoreLoop::sparse_index_key(db, tid, collection, field);
    let before = core
        .sparse_vector_indexes
        .get(&key)
        .and_then(|index| index.doc_image(&row.to_string()))
        .expect("the put indexed the row");

    let mut undo = Vec::new();
    core.remove_document_sparse_indexes(db, tid, collection, row, 20, &mut undo);
    assert_eq!(doc_count(core, db, tid, collection, field), 0);

    core.undo_memory_effects(db, tid, undo)
        .expect("the removal reverses");
    let after = core
        .sparse_vector_indexes
        .get(&key)
        .and_then(|index| index.doc_image(&row.to_string()))
        .expect("the row is indexed again");
    assert_eq!(after, before, "same internal id and postings");
}

/// An overwrite and a delete keep the replaced versions for a read at an
/// earlier cut, and a put without the column ends the live version.
#[test]
fn writes_stamp_their_ordinal_on_the_sparse_index() {
    let mut harness = make_core();
    let core = &mut harness.core;
    let (db, tid, collection, field) = (0u64, 1u64, "docs", "terms");
    register_strict_sparse(core, tid, collection, field);
    put(
        core,
        (db, tid, collection),
        1,
        &doc_with_sparse(field, "{3:1.0}"),
        10,
    );
    put(
        core,
        (db, tid, collection),
        1,
        &doc_with_sparse(field, "{3:2.0}"),
        20,
    );
    put(
        core,
        (db, tid, collection),
        2,
        &doc_with_sparse(field, "{3:4.0}"),
        25,
    );
    put(
        core,
        (db, tid, collection),
        2,
        &doc_with_sparse("other", "{3:9.0}"),
        28,
    );
    core.remove_document_sparse_indexes(
        db,
        tid,
        collection,
        StorageKey::for_surrogate(Surrogate::new(1)),
        30,
        &mut Vec::new(),
    );
    let key = CoreLoop::sparse_index_key(db, tid, collection, field);
    let index = core.sparse_vector_indexes.get(&key).expect("index");
    let query = nodedb_types::SparseVector::from_entries(vec![(3, 1.0)]).expect("query");
    let scores = |at: i64| -> Vec<f32> {
        crate::engine::vector::sparse::search::dot_product_topk_at(index, &query, 10, at)
            .into_iter()
            .map(|r| r.score)
            .collect()
    };
    assert_eq!(scores(15), vec![1.0]);
    assert_eq!(scores(26), vec![4.0, 2.0]);
    assert_eq!(scores(29), vec![2.0], "the column-less put ended row 2");
    assert!(scores(30).is_empty(), "deleted at 30");
    assert!(index.is_empty());
}

/// A collection with no `SparseVector` column is untouched: no index is
/// created and the maintenance call is a pure no-op.
#[test]
fn non_sparse_collection_is_unaffected() {
    let mut harness = make_core();
    let core = &mut harness.core;

    let db = 0u64;
    let tid = 1u64;
    let collection = "plain";

    // No strict sparse schema registered.
    assert!(
        core.strict_sparse_fields(crate::types::DatabaseId::DEFAULT.as_u64(), tid, collection,)
            .is_empty()
    );

    put(
        core,
        (db, tid, collection),
        1,
        &doc_with_sparse("terms", "{3:0.5}"),
        10,
    );

    assert!(
        core.sparse_vector_indexes.is_empty(),
        "a collection without a SparseVector column must create no sparse index"
    );
}
