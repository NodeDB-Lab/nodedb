use super::*;
use crate::data::executor::core_loop::tests::make_core_with_dir;
use nodedb_types::columnar::{ColumnDef, ColumnType, ColumnarSchema};

#[test]
fn vector_error_leaves_fts_uncommitted() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _req, _resp) = make_core_with_dir(dir.path());
    let db = 0u64;
    let tid = 1u64;
    let collection = "docs";
    let schema = ColumnarSchema::new(vec![
        ColumnDef::required("body", ColumnType::String),
        ColumnDef::required("emb", ColumnType::Vector(3)),
    ])
    .expect("schema");
    let key = CoreLoop::vector_index_key(db, tid, collection, "emb");
    core.declared_dims.insert(key.clone(), 3);
    core.index_configs.insert(
        key,
        crate::engine::vector::index_config::IndexConfig::default(),
    );
    core.doc_configs
        .entry((
            DatabaseId::new(db),
            TenantId::new(tid),
            collection.to_string(),
        ))
        .or_insert_with(|| crate::engine::document::store::CollectionConfig::new(collection))
        .text_fields =
        nodedb_physical::physical_plan::TextFieldSet::all_readable(vec!["body".to_string()]);

    let row = ColumnarSearchRow {
        surrogate: Surrogate::new(11),
        values: vec![
            Value::String("needle".into()),
            Value::Bytes(vec![0u8; 8]), // 2 floats != declared dim 3
        ],
        sys_from: 10,
    };
    let target = ColumnarSearchTarget {
        database_id: db,
        tid,
        collection,
        schema: &schema,
    };
    let err = core
        .index_columnar_row_search(target, &row, None)
        .expect_err("dim mismatch must fail");
    assert!(
        matches!(err, crate::Error::DataException { .. }),
        "unexpected error: {err:?}"
    );
    let hits = core
        .inverted
        .search(
            db,
            TenantId::new(tid),
            collection,
            nodedb_fts::FtsSearchParams {
                query: "needle",
                top_k: 10,
                fuzzy_enabled: false,
                mode: nodedb_fts::QueryMode::And,
                prefilter: None,
            },
        )
        .expect("fts search");
    assert!(hits.is_empty(), "FTS must not commit when vector fails");
}
