// SPDX-License-Identifier: BUSL-1.1

use super::*;

fn parse(sql: &str) -> Result<VectorIndexParams, DdlError> {
    let stmt = parse_index_statement(sql, LEADING, &HEADER, OPTIONS, CONTEXT)?;
    validate(&stmt.options)
}

const BASE: &str = "CREATE VECTOR INDEX idx ON coll (emb)";

#[test]
fn documented_form_resolves_to_its_stated_values() {
    let p = parse(&format!(
        "{BASE} METRIC cosine DIM 384 M 32 EF_CONSTRUCTION 400"
    ))
    .unwrap();
    assert_eq!(p.metric, "cosine");
    assert_eq!(p.dim, 384);
    assert_eq!(p.m, 32);
    assert_eq!(p.ef_construction, 400);
    assert_eq!(p.index_type, "hnsw");
}

#[test]
fn metric_defaults_to_cosine_when_omitted() {
    assert_eq!(parse(&format!("{BASE} DIM 4")).unwrap().metric, "cosine");
}

#[test]
fn unknown_metric_is_rejected() {
    assert!(parse(&format!("{BASE} METRIC euclidian DIM 4")).is_err());
}

#[test]
fn metric_alias_is_normalized_not_rejected() {
    assert_eq!(
        parse(&format!("{BASE} METRIC EUCLIDEAN DIM 4"))
            .unwrap()
            .metric,
        "euclidean"
    );
}

#[test]
fn dim_is_required() {
    assert!(parse(&format!("{BASE} METRIC cosine")).is_err());
}

#[test]
fn zero_dim_is_rejected() {
    assert!(parse(&format!("{BASE} DIM 0")).is_err());
}

#[test]
fn non_numeric_dim_is_rejected() {
    assert!(parse(&format!("{BASE} DIM three")).is_err());
}

#[test]
fn non_numeric_ef_construction_is_rejected() {
    assert!(parse(&format!("{BASE} DIM 4 EF_CONSTRUCTION high")).is_err());
}

#[test]
fn zero_valued_build_parameter_is_rejected() {
    assert!(parse(&format!("{BASE} DIM 4 M 0")).is_err());
}

#[test]
fn unrecognized_option_syntax_is_rejected() {
    assert!(parse(&format!("{BASE} WITH (dim = 3, metric = 'cosine')")).is_err());
}

#[test]
fn unknown_index_type_is_rejected() {
    assert!(parse(&format!("{BASE} DIM 4 INDEX_TYPE bogus_type")).is_err());
}

#[test]
fn pq_m_must_divide_dim() {
    assert!(parse(&format!("{BASE} DIM 6 INDEX_TYPE hnsw_pq PQ_M 4")).is_err());
    assert!(parse(&format!("{BASE} DIM 4 INDEX_TYPE hnsw_pq PQ_M 2")).is_ok());
}

#[test]
fn quantization_parameters_require_a_quantized_index_type() {
    assert!(parse(&format!("{BASE} DIM 4 PQ_M 2")).is_err());
}

#[test]
fn ivf_nprobe_must_not_exceed_ivf_cells() {
    assert!(
        parse(&format!(
            "{BASE} DIM 4 INDEX_TYPE ivf_pq PQ_M 2 IVF_CELLS 8 IVF_NPROBE 64"
        ))
        .is_err()
    );
    assert!(
        parse(&format!(
            "{BASE} DIM 4 INDEX_TYPE ivf_pq PQ_M 2 IVF_CELLS 64 IVF_NPROBE 8"
        ))
        .is_ok()
    );
}

#[test]
fn if_not_exists_is_parsed_off_the_header() {
    let stmt = parse_index_statement(
        "CREATE VECTOR INDEX IF NOT EXISTS idx ON coll (emb) DIM 4",
        LEADING,
        &HEADER,
        OPTIONS,
        CONTEXT,
    )
    .unwrap();
    assert!(stmt.header.if_not_exists);
    assert_eq!(stmt.header.name, "idx");
    assert_eq!(stmt.header.column(), "emb");
}

#[test]
fn column_clause_is_optional() {
    let stmt = parse_index_statement(
        "CREATE VECTOR INDEX idx ON coll DIM 4",
        LEADING,
        &HEADER,
        OPTIONS,
        CONTEXT,
    )
    .unwrap();
    assert_eq!(stmt.header.column(), "");
}

#[test]
fn strict_collection_vector_column_validation() {
    use crate::control::security::catalog::StoredCollection;
    use nodedb_types::columnar::{ColumnDef, ColumnType, StrictSchema};
    use nodedb_types::{CollectionType, DatabaseId, DocumentMode, TenantId};

    let dir = tempfile::tempdir().unwrap();
    let wal = std::sync::Arc::new(
        crate::wal::WalManager::open_for_testing(&dir.path().join("t.wal")).unwrap(),
    );
    let (dispatcher, _) = crate::bridge::dispatch::Dispatcher::new(1, 64);
    let state = SharedState::new(dispatcher, wal).unwrap();
    let db = DatabaseId::DEFAULT;
    let tid = TenantId::new(1);

    let col = |name: &str, column_type: ColumnType| ColumnDef::nullable(name, column_type);

    // Single vector column collection
    let mut single = StoredCollection::stamped_for_test(tid.as_u64(), "single_vec", "admin");
    single.database_id = db;
    single.collection_type = CollectionType::Document(DocumentMode::Strict(
        StrictSchema::new(vec![
            col("id", ColumnType::String),
            col("emb", ColumnType::Vector(4)),
        ])
        .unwrap(),
    ));
    state
        .credentials
        .catalog()
        .put_collection(db, &single)
        .unwrap();

    // Missing column
    let err = validate_strict_vector_column(&state, db, tid, "single_vec", "nope", 4).unwrap_err();
    assert!(err.message.contains("does not exist"));

    // Non-vector column
    let err = validate_strict_vector_column(&state, db, tid, "single_vec", "id", 4).unwrap_err();
    assert!(err.message.contains("not a VECTOR column"));

    // Dimension mismatch on named column
    let err = validate_strict_vector_column(&state, db, tid, "single_vec", "emb", 8).unwrap_err();
    assert!(err.message.contains("dimension mismatch"));

    // Dimension mismatch on omitted column
    let err = validate_strict_vector_column(&state, db, tid, "single_vec", "", 8).unwrap_err();
    assert!(err.message.contains("dimension mismatch"));

    // Valid named vector column
    assert_eq!(
        validate_strict_vector_column(&state, db, tid, "single_vec", "emb", 4).unwrap(),
        None
    );

    // Valid omitted column resolves to the single VECTOR column's name
    assert_eq!(
        validate_strict_vector_column(&state, db, tid, "single_vec", "", 4).unwrap(),
        Some("emb".to_string())
    );

    // Multi-vector column collection
    let mut multi = StoredCollection::stamped_for_test(tid.as_u64(), "multi_vec", "admin");
    multi.database_id = db;
    multi.collection_type = CollectionType::Document(DocumentMode::Strict(
        StrictSchema::new(vec![
            col("id", ColumnType::String),
            col("text_emb", ColumnType::Vector(4)),
            col("clip_emb", ColumnType::Vector(8)),
        ])
        .unwrap(),
    ));
    state
        .credentials
        .catalog()
        .put_collection(db, &multi)
        .unwrap();

    // Omitted column on multi-vector collection -> ambiguous error
    let err = validate_strict_vector_column(&state, db, tid, "multi_vec", "", 4).unwrap_err();
    assert!(err.message.contains("multiple VECTOR columns"));

    // Valid named column on multi-vector collection
    assert_eq!(
        validate_strict_vector_column(&state, db, tid, "multi_vec", "clip_emb", 8).unwrap(),
        None
    );
}
