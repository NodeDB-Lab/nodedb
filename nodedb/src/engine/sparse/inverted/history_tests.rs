use std::sync::Arc;

use nodedb_fts::posting::QueryMode;
use nodedb_fts::{FtsSearchParams, StagedView};
use nodedb_types::{Surrogate, TenantId};

use super::InvertedIndex;
use crate::engine::durability_gate::GatedDatabase;
use crate::engine::sparse::inverted::test_support::body;

const DB: u64 = 0;
const T: TenantId = TenantId::new(1);

fn open_temp() -> (InvertedIndex, tempfile::TempDir) {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("test-inverted.redb");
    let db = Arc::new(GatedDatabase::create(&path).unwrap());
    let idx = InvertedIndex::open(db, crate::data::executor::core_loop::test_governor()).unwrap();
    (idx, dir)
}

/// The documents a search for `query` at ordinal `at` matches, sorted.
fn hits_at(idx: &InvertedIndex, query: &str, at: i64) -> Vec<u32> {
    let view = idx.text_cut_view(DB, T, "docs".into(), at).unwrap();
    let staged = StagedView::new(view.hidden, false, view.docs);
    let mut hits: Vec<u32> = idx
        .search_staged(
            DB,
            T,
            "docs",
            FtsSearchParams {
                query,
                top_k: 10,
                fuzzy_enabled: false,
                mode: QueryMode::And,
                prefilter: None,
            },
            Some(&staged),
        )
        .unwrap()
        .into_iter()
        .map(|h| h.doc_id.as_u32())
        .collect();
    hits.sort_unstable();
    hits
}

/// Index at 10, update at 20, delete at 30: each cut matches the text of
/// the version visible there.
#[test]
fn each_cut_matches_the_version_visible_there() {
    let (idx, _dir) = open_temp();
    let s = Surrogate::new(1);
    idx.index_document_at(DB, T, "docs", s, &body("alpha words"), 10)
        .unwrap();
    idx.index_document_at(DB, T, "docs", Surrogate::new(2), &body("alpha other"), 10)
        .unwrap();
    idx.index_document_at(DB, T, "docs", s, &body("beta words"), 20)
        .unwrap();
    idx.remove_document_at(DB, T, "docs", s, 30).unwrap();

    assert!(hits_at(&idx, "alpha", 5).is_empty());
    assert_eq!(hits_at(&idx, "alpha", 15), vec![1, 2]);
    assert_eq!(hits_at(&idx, "beta", 15), Vec::<u32>::new());
    assert_eq!(hits_at(&idx, "alpha", 25), vec![2]);
    assert_eq!(hits_at(&idx, "beta", 25), vec![1]);
    assert!(hits_at(&idx, "beta", 35).is_empty(), "deleted at 30");
}

/// The history stores the tokens this rebuild returns. A length the
/// postings do not cover is an error, and never a text with empty tokens.
#[test]
fn a_length_the_postings_do_not_cover_is_refused() {
    use nodedb_fts::IndexScope;

    use crate::engine::sparse::inverted::doc_image::tokens_from_postings;
    use crate::engine::sparse::inverted::indexing::IndexDocScope;

    let (idx, _dir) = open_temp();
    let s = Surrogate::new(1);
    idx.index_document_at(DB, T, "docs", s, &body("alpha words"), 10)
        .unwrap();
    let doc = IndexDocScope {
        database_id: DB,
        tid: T,
        collection: "docs",
        surrogate: s,
        ordinal: 20,
    };
    let index = IndexScope::document("docs");
    let txn = idx.inner.backend().db().begin_write().unwrap();

    let tokens = tokens_from_postings(&txn, doc, index, 2).expect("covered");
    assert_eq!(tokens.len(), 2);
    assert!(tokens.iter().all(|token| !token.is_empty()));

    assert!(tokens_from_postings(&txn, doc, index, 3).is_err(), "gap");
    assert!(
        tokens_from_postings(&txn, doc, index, 1).is_err(),
        "past end"
    );
    assert!(
        tokens_from_postings(&txn, doc, index, u32::MAX).is_err(),
        "a corrupt length allocates nothing"
    );
}

/// A WAL replay of the write that indexed a version ends nothing.
#[test]
fn a_reapplied_write_keeps_no_history() {
    let (idx, _dir) = open_temp();
    let s = Surrogate::new(1);
    idx.index_document_at(DB, T, "docs", s, &body("alpha"), 10)
        .unwrap();
    idx.index_document_at(DB, T, "docs", s, &body("alpha"), 10)
        .unwrap();
    let view = idx.text_cut_view(DB, T, "docs".into(), 15).unwrap();
    assert!(view.docs.is_empty());
    assert_eq!(idx.purge_text_versions_below(i64::MAX).unwrap(), 0);
}

/// An undo of the update puts the prior version back live, and a purge
/// drops the versions no cut at or above the horizon reads.
#[test]
fn undo_and_purge() {
    let (idx, _dir) = open_temp();
    let s = Surrogate::new(1);
    idx.index_document_at(DB, T, "docs", s, &body("alpha"), 10)
        .unwrap();
    idx.index_document_at(DB, T, "docs", s, &body("beta"), 20)
        .unwrap();
    assert!(idx.undo_text_version(DB, T, "docs", s, 20).unwrap());
    assert_eq!(hits_at(&idx, "alpha", 25), vec![1]);
    assert!(hits_at(&idx, "beta", 25).is_empty());

    idx.index_document_at(DB, T, "docs", s, &body("gamma"), 30)
        .unwrap();
    assert_eq!(hits_at(&idx, "alpha", 25), vec![1]);
    assert!(idx.purge_text_versions_below(30).unwrap() > 0);
    assert!(hits_at(&idx, "alpha", 25).is_empty(), "purged below 30");
    assert_eq!(hits_at(&idx, "gamma", 30), vec![1]);
}

/// A collection whose horizon is `None` keeps its text history. A
/// collection at a horizon keeps the version a read at it sees.
#[test]
fn a_per_collection_purge_keeps_a_retained_history() {
    let (idx, _dir) = open_temp();
    let s = Surrogate::new(1);
    for coll in ["docs", "audit"] {
        idx.index_document_at(DB, T, coll, s, &body("alpha"), 10)
            .unwrap();
        idx.index_document_at(DB, T, coll, s, &body("beta"), 20)
            .unwrap();
    }
    let dropped = idx
        .purge_text_versions_below_by(&|_, _, collection| (collection != "audit").then_some(25))
        .unwrap();
    // A document's text is indexed whole and per field, so docs' alpha
    // version ended in two indexes: the document's and `body`'s.
    assert_eq!(dropped, 2, "only docs' alpha version ended at or below 25");
    assert!(
        idx.text_cut_view(DB, T, "docs".into(), 15)
            .unwrap()
            .docs
            .is_empty(),
        "docs no longer reads alpha at 15"
    );
    let audit_hits = idx
        .text_cut_view(DB, T, "audit".into(), 15)
        .unwrap()
        .docs
        .len();
    assert_eq!(
        audit_hits, 1,
        "the retained collection still reads alpha at 15"
    );
}

/// The text history bytes of a collection count its stored sync-frame
/// versions, tombstones included, and no other collection's frames.
#[test]
fn the_text_history_bytes_count_stored_frame_versions() {
    use crate::engine::sparse::fts_redb::bytes::synced_key_len;
    use crate::engine::sparse::inverted::IndexDocScope;

    let (idx, _dir) = open_temp();
    assert_eq!(idx.text_history_bytes(DB, T, "docs").unwrap(), 0);
    let pairs = vec![("body".to_string(), "alpha".to_string())];
    let txn = idx.inner.backend().db().begin_write().unwrap();
    for (collection, ordinal, fields) in [
        ("docs", 10, pairs.clone()),
        ("docs", 20, Vec::new()),
        ("other", 10, pairs.clone()),
    ] {
        let doc = IndexDocScope {
            database_id: DB,
            tid: T,
            collection,
            surrogate: Surrogate::new(1),
            ordinal,
        };
        idx.put_synced_text_in_txn(&txn, doc, &fields).unwrap();
    }
    txn.commit().unwrap();

    let value_bytes = zerompk::to_msgpack_vec(&pairs).unwrap().len();
    let expected = 2 * synced_key_len("docs") + value_bytes;
    assert_eq!(
        idx.text_history_bytes(DB, T, "docs").unwrap(),
        expected as u64,
        "one frame version and one tombstone"
    );
}
