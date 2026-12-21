use nodedb_types::StorageKey;

use super::*;
use crate::data::executor::core_loop::tests::make_core_with_dir;
use crate::data::executor::doc_format;
use crate::engine::durability_gate::GatedDatabase;
use crate::engine::sparse::btree_versioned::{TAG_LIVE, encode_value, versioned_doc_key};
use crate::engine::sparse::inverted::{DocumentText, FtsInstallOutcome, FtsRebuildBounds};
use crate::types::{DatabaseId, TenantId};

const DB: u64 = 0;
const TID: u64 = 1;
const COLL: &str = "no_text";

/// Register `COLL` with no declared text field, store row `id`, and
/// leave a text row for it in the inverted index.
fn seed(core: &mut CoreLoop, id: u32) {
    core.doc_configs.insert(
        (DatabaseId::new(DB), TenantId::new(TID), COLL.to_string()),
        crate::engine::document::store::CollectionConfig::new(COLL),
    );
    let key = StorageKey::for_surrogate(Surrogate::new(id));
    let body = doc_format::encode_to_msgpack(&serde_json::json!({"title": "alpha"}));
    let value = encode_value(TAG_LIVE, i64::MIN, i64::MAX, &body);
    core.sparse
        .put_versioned_document_raw(&versioned_doc_key(DB, TID, COLL, &key, 10), &value)
        .expect("store version");
    let text = DocumentText::from_fields([("title".to_string(), "alpha".to_string())]);
    core.inverted
        .index_document(DB, TenantId::new(TID), COLL, Surrogate::new(id), &text)
        .expect("text row");
}

fn delete(core: &mut CoreLoop, id: u32) {
    let txn = core.sparse.begin_write().expect("txn");
    let document_id = id.to_string();
    core.apply_point_delete(
        &txn,
        PointDeleteParams {
            database_id: DB,
            tid: TID,
            collection: COLL,
            document_id: &document_id,
            surrogate: Surrogate::new(id),
            user_roles: &[],
            enforce: false,
            resolved_targets: &[],
        },
    )
    .expect("delete");
    txn.commit().expect("commit");
}

fn text_docs(core: &CoreLoop) -> u32 {
    core.inverted
        .corpus_stats(DB, TenantId::new(TID), COLL)
        .expect("stats")
        .0
}

/// A delete on a collection with no declared text field writes nothing
/// to the text tables. While a rebuild of it is open, the delete still
/// removes the text and notes the document in the journal.
#[test]
fn a_delete_with_no_text_field_leaves_the_text_tables_alone() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _req, _resp) = make_core_with_dir(dir.path());
    seed(&mut core, 1);
    seed(&mut core, 2);
    assert_eq!(text_docs(&core), 2);

    delete(&mut core, 1);
    assert_eq!(
        text_docs(&core),
        2,
        "the delete wrote nothing to the text tables"
    );

    let ticket = core
        .inverted
        .begin_rebuild(DB, TenantId::new(TID), COLL, FtsRebuildBounds::DEFAULT)
        .expect("open a rebuild");
    delete(&mut core, 2);
    assert_eq!(text_docs(&core), 1, "an open rebuild keeps the removal");

    let path = dir.path().join("scratch.redb");
    let scratch = std::sync::Arc::new(GatedDatabase::create(&path).expect("scratch"));
    // A build opens its scratch as an index, which creates every table.
    crate::engine::sparse::inverted::InvertedIndex::open(
        std::sync::Arc::clone(&scratch),
        crate::data::executor::core_loop::test_governor(),
    )
    .expect("scratch tables");
    let mut noted = Vec::new();
    let outcome = core
        .inverted
        .install_rebuild(ticket.finish(scratch, path), &mut |_, touched| {
            noted.extend_from_slice(touched);
            Ok(())
        })
        .expect("install");
    assert!(matches!(outcome, FtsInstallOutcome::Installed { .. }));
    assert_eq!(noted, vec![2], "the journal noted the delete");
}
