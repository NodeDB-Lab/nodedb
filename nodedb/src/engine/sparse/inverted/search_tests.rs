use std::sync::Arc;

use nodedb_fts::posting::QueryMode;

use super::*;
use crate::engine::sparse::inverted::test_support::body;

const DB: u64 = 0;
const T: TenantId = TenantId::new(1);

fn open_temp() -> (InvertedIndex, tempfile::TempDir) {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("test-inverted.redb");
    let db = Arc::new(crate::engine::durability_gate::GatedDatabase::create(&path).unwrap());
    let idx = InvertedIndex::open(db, crate::data::executor::core_loop::test_governor()).unwrap();
    (idx, dir)
}

#[test]
fn index_and_search() {
    let (idx, _dir) = open_temp();
    idx.index_document(
        DB,
        T,
        "docs",
        Surrogate::new(1),
        &body("The quick brown fox jumps over the lazy dog"),
    )
    .unwrap();
    idx.index_document(
        DB,
        T,
        "docs",
        Surrogate::new(2),
        &body("A fast brown dog runs across the field"),
    )
    .unwrap();
    idx.index_document(
        DB,
        T,
        "docs",
        Surrogate::new(3),
        &body("Rust programming language for systems"),
    )
    .unwrap();

    let results = idx
        .search(
            DB,
            T,
            "docs",
            FtsSearchParams {
                query: "brown fox",
                top_k: 10,
                fuzzy_enabled: false,
                mode: QueryMode::And,
                prefilter: None,
            },
        )
        .unwrap();
    assert!(!results.is_empty());
    assert_eq!(results[0].doc_id, Surrogate::new(1));
}

#[test]
fn search_with_stemming() {
    let (idx, _dir) = open_temp();
    idx.index_document(
        DB,
        T,
        "docs",
        Surrogate::new(1),
        &body("running distributed databases"),
    )
    .unwrap();
    idx.index_document(
        DB,
        T,
        "docs",
        Surrogate::new(2),
        &body("the cat sat on a mat"),
    )
    .unwrap();

    let results = idx
        .search(
            DB,
            T,
            "docs",
            FtsSearchParams {
                query: "database distribution",
                top_k: 10,
                fuzzy_enabled: false,
                mode: QueryMode::And,
                prefilter: None,
            },
        )
        .unwrap();
    assert!(!results.is_empty());
    assert_eq!(results[0].doc_id, Surrogate::new(1));
}

#[test]
fn fuzzy_search() {
    let (idx, _dir) = open_temp();
    idx.index_document(
        DB,
        T,
        "docs",
        Surrogate::new(1),
        &body("distributed database systems"),
    )
    .unwrap();

    let results = idx
        .search(
            DB,
            T,
            "docs",
            FtsSearchParams {
                query: "databse",
                top_k: 10,
                fuzzy_enabled: true,
                mode: QueryMode::And,
                prefilter: None,
            },
        )
        .unwrap();
    assert!(!results.is_empty());
    assert!(results[0].fuzzy);
}

#[test]
fn empty_query() {
    let (idx, _dir) = open_temp();
    idx.index_document(DB, T, "docs", Surrogate::new(1), &body("some text here"))
        .unwrap();

    let results = idx
        .search(
            DB,
            T,
            "docs",
            FtsSearchParams {
                query: "the a is",
                top_k: 10,
                fuzzy_enabled: false,
                mode: QueryMode::And,
                prefilter: None,
            },
        )
        .unwrap();
    assert!(results.is_empty());
}

#[test]
fn collections_isolated() {
    let (idx, _dir) = open_temp();
    idx.index_document(
        DB,
        T,
        "col_a",
        Surrogate::new(1),
        &body("alpha bravo charlie"),
    )
    .unwrap();
    idx.index_document(
        DB,
        T,
        "col_b",
        Surrogate::new(1),
        &body("delta echo foxtrot"),
    )
    .unwrap();

    let results = idx
        .search(
            DB,
            T,
            "col_a",
            FtsSearchParams {
                query: "alpha",
                top_k: 10,
                fuzzy_enabled: false,
                mode: QueryMode::And,
                prefilter: None,
            },
        )
        .unwrap();
    assert_eq!(results.len(), 1);

    let results = idx
        .search(
            DB,
            T,
            "col_b",
            FtsSearchParams {
                query: "alpha",
                top_k: 10,
                fuzzy_enabled: false,
                mode: QueryMode::And,
                prefilter: None,
            },
        )
        .unwrap();
    assert!(results.is_empty());
}
