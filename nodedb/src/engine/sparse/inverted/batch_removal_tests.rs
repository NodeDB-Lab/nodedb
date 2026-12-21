use std::sync::Arc;

use nodedb_fts::FtsSearchParams;
use nodedb_fts::posting::QueryMode;

use super::*;
use crate::engine::durability_gate::GatedDatabase;
use crate::engine::sparse::inverted::test_support::{body, fields};

const DB: u64 = 0;
const T: TenantId = TenantId::new(1);

fn open_temp() -> (InvertedIndex, tempfile::TempDir) {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("test-inverted.redb");
    let db = Arc::new(GatedDatabase::create(&path).unwrap());
    let idx = InvertedIndex::open(db, crate::data::executor::core_loop::test_governor()).unwrap();
    (idx, dir)
}

fn hits(idx: &InvertedIndex, index: IndexScope<'_>, query: &str) -> Vec<Surrogate> {
    idx.search(
        DB,
        T,
        index,
        FtsSearchParams {
            query,
            top_k: 100,
            fuzzy_enabled: false,
            mode: QueryMode::And,
            prefilter: None,
        },
    )
    .unwrap()
    .into_iter()
    .map(|h| h.doc_id)
    .collect()
}

/// A batch removal leaves the index exactly as removing each document
/// one by one does: postings, counters, and field indexes.
#[test]
fn batch_removal_matches_one_by_one_removal() {
    let (idx, _dir) = open_temp();
    for i in 1..=5u32 {
        idx.index_document(
            DB,
            T,
            "docs",
            Surrogate::new(i),
            &fields(&[("title", "rust"), ("body", "shared words here")]),
        )
        .unwrap();
    }
    idx.index_document(DB, T, "docs", Surrogate::new(6), &body("rust only"))
        .unwrap();

    let removed: Vec<Surrogate> = (1..=5u32).map(Surrogate::new).collect();
    idx.remove_documents(DB, T, "docs", &removed, super::super::UNVERSIONED)
        .unwrap();

    assert_eq!(
        hits(&idx, IndexScope::document("docs"), "rust"),
        vec![Surrogate::new(6)]
    );
    assert!(hits(&idx, IndexScope::document("docs"), "shared").is_empty());
    let title = IndexScope::field("docs", "title").unwrap();
    assert!(hits(&idx, title, "rust").is_empty());
    assert_eq!(idx.corpus_stats(DB, T, "docs").unwrap().0, 1);
    assert_eq!(idx.corpus_stats(DB, T, title).unwrap().0, 0);
}

/// A surrogate the index does not hold is a no-op, not a second
/// decrement.
#[test]
fn removing_an_unindexed_document_changes_nothing() {
    let (idx, _dir) = open_temp();
    idx.index_document(DB, T, "docs", Surrogate::new(1), &body("alpha"))
        .unwrap();
    idx.remove_documents(
        DB,
        T,
        "docs",
        &[Surrogate::new(9)],
        super::super::UNVERSIONED,
    )
    .unwrap();
    assert_eq!(idx.corpus_stats(DB, T, "docs").unwrap().0, 1);
}
