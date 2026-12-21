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

/// The whole-document POSTINGS rows of `term`: `(surrogate, value bytes)`.
fn term_rows(idx: &InvertedIndex, term: &str) -> Vec<(u32, Vec<u8>)> {
    use crate::engine::sparse::fts_redb::scan;
    use redb::ReadableDatabase as _;

    let txn = idx.backend().db().begin_read().unwrap();
    let table = txn.open_table(POSTINGS).unwrap();
    scan::posting_rows(&table, DB, T.as_u64(), "docs")
        .unwrap()
        .into_iter()
        .filter(|row| row.field.is_empty() && row.term == term)
        .map(|row| (row.surrogate, row.value))
        .collect()
}

/// Indexing one more document into a term that N documents already hold
/// adds one row and leaves the N existing rows byte-for-byte unchanged,
/// so the write cost does not depend on N.
#[test]
fn indexing_into_a_long_list_writes_one_row() {
    let (idx, _dir) = open_temp();
    const N: u32 = 300;
    for i in 1..=N {
        idx.index_document(DB, T, "docs", Surrogate::new(i), &body("bravo"))
            .unwrap();
    }
    let before = term_rows(&idx, "bravo");
    assert_eq!(before.len(), N as usize, "one row per document");

    idx.index_document(DB, T, "docs", Surrogate::new(N + 1), &body("bravo"))
        .unwrap();

    let after = term_rows(&idx, "bravo");
    assert_eq!(after.len(), N as usize + 1);
    assert_eq!(&after[..N as usize], &before[..], "an existing row changed");
    let (surrogate, value) = &after[N as usize];
    assert_eq!(*surrogate, N + 1);
    let expected = Posting {
        doc_id: Surrogate::new(N + 1),
        term_freq: 1,
        positions: vec![0],
    };
    assert_eq!(value, &posting_rows::encode(&expected, 1).unwrap());

    // A re-index of one document rewrites only its own row.
    idx.index_document(DB, T, "docs", Surrogate::new(7), &body("bravo bravo"))
        .unwrap();
    let reindexed = term_rows(&idx, "bravo");
    for (old, new) in after.iter().zip(&reindexed) {
        if old.0 != 7 {
            assert_eq!(old, new, "row of document {} changed", old.0);
        }
    }
    assert_eq!(reindexed.len(), N as usize + 1);
    assert_eq!(idx.term_df(DB, T, "docs", "bravo").unwrap(), N + 1);
}

/// A term that an UPDATE removed from a document must leave no posting for
/// that document, and its `df` must fall back to the documents that really do
/// contain it — a stale posting would keep the document matching a word it no
/// longer has AND inflate the term's IDF for every other query.
#[test]
fn update_dropping_a_term_removes_its_posting_and_restores_df() {
    let (idx, _dir) = open_temp();
    idx.index_document(DB, T, "docs", Surrogate::new(1), &body("alpha bravo"))
        .unwrap();
    idx.index_document(DB, T, "docs", Surrogate::new(2), &body("bravo charlie"))
        .unwrap();
    assert_eq!(idx.term_df(DB, T, "docs", "bravo").unwrap(), 2);

    // Document 1 loses "bravo" and gains "delta".
    idx.index_document(DB, T, "docs", Surrogate::new(1), &body("alpha delta"))
        .unwrap();

    assert_eq!(
        idx.term_df(DB, T, "docs", "bravo").unwrap(),
        1,
        "only the document that still contains the term may be counted"
    );
    let results = idx
        .search(
            DB,
            T,
            "docs",
            FtsSearchParams {
                query: "bravo",
                top_k: 10,
                fuzzy_enabled: false,
                mode: QueryMode::And,
                prefilter: None,
            },
        )
        .unwrap();
    assert_eq!(results.len(), 1, "the updated document must not match");
    assert_eq!(results[0].doc_id, Surrogate::new(2));

    // The corpus itself is unchanged: still two documents, both two tokens.
    let (count, avg_len) = idx.corpus_stats(DB, T, "docs").unwrap();
    assert_eq!(count, 2);
    assert_eq!(avg_len, 2.0);
}

/// A term the update ADDS must be indexed, so the retraction above cannot be
/// implemented by simply refusing to touch a re-indexed document.
#[test]
fn update_adding_a_term_indexes_it() {
    let (idx, _dir) = open_temp();
    idx.index_document(DB, T, "docs", Surrogate::new(1), &body("alpha"))
        .unwrap();
    assert_eq!(idx.term_df(DB, T, "docs", "delta").unwrap(), 0);

    idx.index_document(DB, T, "docs", Surrogate::new(1), &body("alpha delta"))
        .unwrap();

    assert_eq!(idx.term_df(DB, T, "docs", "alpha").unwrap(), 1);
    assert_eq!(
        idx.term_df(DB, T, "docs", "delta").unwrap(),
        1,
        "a term introduced by the update must be searchable"
    );
}

/// Re-indexing with an UNCHANGED token set must not move any count — this is
/// the WAL-replay shape, and the retraction path must not disturb it.
#[test]
fn reindex_with_unchanged_tokens_is_a_no_op_for_counts() {
    let (idx, _dir) = open_temp();
    idx.index_document(
        DB,
        T,
        "docs",
        Surrogate::new(1),
        &body("alpha bravo charlie"),
    )
    .unwrap();
    idx.index_document(DB, T, "docs", Surrogate::new(2), &body("bravo"))
        .unwrap();

    let before = (
        idx.corpus_stats(DB, T, "docs").unwrap(),
        idx.term_df(DB, T, "docs", "alpha").unwrap(),
        idx.term_df(DB, T, "docs", "bravo").unwrap(),
        idx.term_df(DB, T, "docs", "charlie").unwrap(),
    );

    idx.index_document(
        DB,
        T,
        "docs",
        Surrogate::new(1),
        &body("alpha bravo charlie"),
    )
    .unwrap();

    let after = (
        idx.corpus_stats(DB, T, "docs").unwrap(),
        idx.term_df(DB, T, "docs", "alpha").unwrap(),
        idx.term_df(DB, T, "docs", "bravo").unwrap(),
        idx.term_df(DB, T, "docs", "charlie").unwrap(),
    );
    assert_eq!(before, after, "an identical re-index must change nothing");
}

/// A document whose stored term set is missing must still retract dropped
/// terms on its next re-index, via the fallback scan.
#[test]
fn update_of_a_document_without_a_stored_term_set_still_retracts() {
    use crate::engine::sparse::fts_redb::tables::DOC_TERMS;

    let (idx, _dir) = open_temp();
    idx.index_document(DB, T, "docs", Surrogate::new(1), &body("alpha bravo"))
        .unwrap();

    // Drop the term-set row of the whole-document index.
    {
        let db = idx.backend().db();
        let txn = db.begin_write().unwrap();
        {
            let mut table = txn.open_table(DOC_TERMS).unwrap();
            table
                .remove(doc_key(
                    DB,
                    T.as_u64(),
                    IndexScope::document("docs"),
                    Surrogate::new(1),
                ))
                .unwrap();
        }
        txn.commit().unwrap();
    }

    idx.index_document(DB, T, "docs", Surrogate::new(1), &body("alpha"))
        .unwrap();

    assert_eq!(
        idx.term_df(DB, T, "docs", "bravo").unwrap(),
        0,
        "the fallback scan must retract the dropped term"
    );
    assert_eq!(idx.term_df(DB, T, "docs", "alpha").unwrap(), 1);
}

/// An update that leaves a document with no indexable text at all is the
/// extreme case of the same bug: every term dropped out, so the document must
/// leave the index entirely rather than keep matching its old words.
#[test]
fn update_to_empty_text_removes_the_document() {
    let (idx, _dir) = open_temp();
    idx.index_document(DB, T, "docs", Surrogate::new(1), &body("alpha bravo"))
        .unwrap();
    idx.index_document(DB, T, "docs", Surrogate::new(2), &body("bravo"))
        .unwrap();

    idx.index_document(DB, T, "docs", Surrogate::new(1), &body(""))
        .unwrap();

    assert_eq!(idx.term_df(DB, T, "docs", "alpha").unwrap(), 0);
    assert_eq!(
        idx.term_df(DB, T, "docs", "bravo").unwrap(),
        1,
        "the other document keeps its posting"
    );
    let (count, avg_len) = idx.corpus_stats(DB, T, "docs").unwrap();
    assert_eq!(count, 1, "the emptied document is no longer in the corpus");
    assert_eq!(avg_len, 1.0);
    let body_index = IndexScope::field("docs", "body").unwrap();
    assert_eq!(idx.term_df(DB, T, body_index, "alpha").unwrap(), 0);
    assert_eq!(idx.corpus_stats(DB, T, body_index).unwrap().0, 1);
}
