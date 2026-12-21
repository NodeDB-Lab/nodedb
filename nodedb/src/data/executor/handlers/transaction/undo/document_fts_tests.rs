use nodedb_physical::physical_plan::StorageMode;
use nodedb_types::DatabaseId;
use nodedb_types::columnar::{ColumnDef, ColumnType, StrictSchema};

use super::*;
use crate::data::executor::core_loop::tests::make_core_with_dir;
use crate::data::executor::handlers::transaction::redo_apply::test_commit::{
    doc_delete_sub_record, doc_put_sub_record,
};
use crate::engine::document::store::CollectionConfig;
use crate::types::TenantId;

const DB: u64 = 0;
const TID: u64 = 1;
const COLL: &str = "strict_docs";
const PK: &str = "row1";

/// Register a strict collection whose first column is a non-null `_rowid`
/// (so `apply_point_put` injects the surrogate) plus a nullable `body` text
/// column that feeds the inverted index.
fn register_strict(core: &mut CoreLoop) {
    let schema = StrictSchema::new(vec![
        ColumnDef::required("_rowid", ColumnType::Int64),
        ColumnDef::nullable("body", ColumnType::String),
    ])
    .unwrap();
    let mut config = CollectionConfig::new(COLL).with_storage_mode(StorageMode::Strict { schema });
    config.text_fields =
        nodedb_physical::physical_plan::TextFieldSet::all_readable(vec!["body".to_string()]);
    core.doc_configs.insert(
        (DatabaseId::DEFAULT, TenantId::new(TID), COLL.to_string()),
        config,
    );
}

/// MessagePack input document (no `_rowid` — the strict path injects it).
fn doc_bytes() -> Vec<u8> {
    use nodedb_types::Value;
    let mut obj = std::collections::HashMap::new();
    obj.insert(
        "body".to_string(),
        Value::String("searchable elephant paragraph".into()),
    );
    nodedb_types::value_to_msgpack(&Value::Object(obj)).unwrap()
}

fn fts_searchable(core: &CoreLoop) -> bool {
    !core
        .inverted
        .search(
            DB,
            TenantId::new(TID),
            COLL,
            nodedb_fts::FtsSearchParams {
                query: "elephant",
                top_k: 10,
                fuzzy_enabled: false,
                mode: nodedb_fts::posting::QueryMode::And,
                prefilter: None,
            },
        )
        .unwrap()
        .is_empty()
}

/// Commit an insert through the committed-redo install and discard its
/// undo log.
fn commit_put(core: &mut CoreLoop) {
    core.install_with_undo_for_test(TID, 10, vec![doc_put_sub_record(COLL, PK, &doc_bytes(), 1)]);
}

#[test]
fn strict_tx_delete_rollback_restores_fts_postings() {
    let dir = tempfile::tempdir().unwrap();
    let (mut core, _t, _r) = make_core_with_dir(dir.path());
    register_strict(&mut core);

    commit_put(&mut core);
    assert!(
        fts_searchable(&core),
        "strict body must be searchable after insert"
    );

    let undo_log =
        core.install_with_undo_for_test(TID, 20, vec![doc_delete_sub_record(COLL, PK, 1)]);
    assert!(
        !fts_searchable(&core),
        "delete cascade must remove strict FTS postings"
    );

    core.rollback_undo_log(DB, TID, undo_log)
        .expect("rollback must succeed");
    assert!(
        fts_searchable(&core),
        "strict FTS postings must be restored (searchable again) after delete-rollback"
    );
}

#[test]
fn strict_tx_put_rollback_removes_fts_postings() {
    let dir = tempfile::tempdir().unwrap();
    let (mut core, _t, _r) = make_core_with_dir(dir.path());
    register_strict(&mut core);

    assert!(!fts_searchable(&core));

    let undo_log = core.install_with_undo_for_test(
        TID,
        20,
        vec![doc_put_sub_record(COLL, PK, &doc_bytes(), 1)],
    );
    assert!(fts_searchable(&core), "strict body searchable mid-tx");

    core.rollback_undo_log(DB, TID, undo_log)
        .expect("rollback must succeed");
    assert!(
        !fts_searchable(&core),
        "strict FTS postings must be gone after put-rollback"
    );
}
