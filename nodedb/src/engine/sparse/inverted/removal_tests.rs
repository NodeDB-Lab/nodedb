use std::sync::Arc;

use nodedb_fts::FtsSearchParams;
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
fn remove_document() {
    let (idx, _dir) = open_temp();
    idx.index_document(DB, T, "docs", Surrogate::new(1), &body("hello world"))
        .unwrap();
    idx.index_document(DB, T, "docs", Surrogate::new(2), &body("hello rust"))
        .unwrap();

    idx.remove_document(DB, T, "docs", Surrogate::new(1))
        .unwrap();

    let results = idx
        .search(
            DB,
            T,
            "docs",
            FtsSearchParams {
                query: "hello",
                top_k: 10,
                fuzzy_enabled: false,
                mode: QueryMode::And,
                prefilter: None,
            },
        )
        .unwrap();
    assert_eq!(results.len(), 1);
    assert_eq!(results[0].doc_id, Surrogate::new(2));
}

/// Removing a document must decrement both doc count and total token sum
/// by its prior length, consistent with how insert/re-index adjust STATS.
#[test]
fn remove_document_decrements_stats() {
    let (idx, _dir) = open_temp();

    idx.index_document(
        DB,
        T,
        "docs",
        Surrogate::new(1),
        &body("alpha bravo charlie"),
    )
    .unwrap();
    idx.index_document(DB, T, "docs", Surrogate::new(2), &body("delta echo"))
        .unwrap();
    let (count, avg_len) = idx.corpus_stats(DB, T, "docs").unwrap();
    assert_eq!(count, 2);
    assert_eq!(avg_len, 2.5); // (3 + 2) / 2

    idx.remove_document(DB, T, "docs", Surrogate::new(1))
        .unwrap();
    let (count, avg_len) = idx.corpus_stats(DB, T, "docs").unwrap();
    assert_eq!(count, 1, "remove must decrement doc count");
    assert_eq!(
        avg_len, 2.0,
        "remove must subtract the removed doc's length"
    );
}
