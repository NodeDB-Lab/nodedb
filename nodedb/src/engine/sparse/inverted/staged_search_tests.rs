use std::sync::Arc;

use nodedb_fts::posting::QueryMode;
use nodedb_fts::{DocScore, FtsSearchParams, StagedDoc, StagedView, TextQuery};
use nodedb_types::{Surrogate, SurrogateBitmap, TenantId};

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

/// Search scores read from the redb posting table equal the point scores
/// of the same documents, and a document with no text is absent.
#[test]
fn redb_point_scores_equal_search_scores() {
    let (idx, _dir) = open_temp();
    idx.index_document(DB, T, "docs", Surrogate::new(1), &body("rust systems rust"))
        .unwrap();
    idx.index_document(DB, T, "docs", Surrogate::new(2), &body("rust web"))
        .unwrap();
    idx.index_document(DB, T, "docs", Surrogate::new(3), &body("python"))
        .unwrap();

    let hits = idx
        .search_staged(
            DB,
            T,
            "docs",
            FtsSearchParams {
                query: "rust",
                top_k: 10,
                fuzzy_enabled: false,
                mode: QueryMode::And,
                prefilter: None,
            },
            None,
        )
        .unwrap();
    assert_eq!(hits.len(), 2);
    let scorer = idx
        .doc_scorer(
            DB,
            T,
            "docs",
            TextQuery {
                query: "rust",
                fuzzy_enabled: false,
                mode: QueryMode::And,
            },
            None,
            None,
        )
        .unwrap();
    let docs: Vec<Surrogate> = hits.iter().map(|h| h.doc_id).collect();
    for (hit, score) in hits.iter().zip(scorer.score(&docs).unwrap()) {
        assert_eq!(score, DocScore::Match(hit.score));
    }
    assert_eq!(
        scorer
            .score(&[Surrogate::new(3), Surrogate::new(4)])
            .unwrap(),
        vec![DocScore::Miss, DocScore::Absent]
    );
}

/// A staged update that removes the top hit leaves the next one inside
/// the limit.
#[test]
fn staged_removal_of_the_top_hit_keeps_the_limit_full() {
    let (idx, _dir) = open_temp();
    idx.index_document(DB, T, "docs", Surrogate::new(1), &body("rust rust rust"))
        .unwrap();
    idx.index_document(DB, T, "docs", Surrogate::new(2), &body("rust lang"))
        .unwrap();
    let mut hidden = SurrogateBitmap::new();
    hidden.insert(Surrogate::new(1));
    let view = StagedView::new(
        hidden,
        false,
        vec![StagedDoc {
            doc_id: Surrogate::new(1),
            tokens: vec!["golang".into()],
        }],
    );
    let hits = idx
        .search_staged(
            DB,
            T,
            "docs",
            FtsSearchParams {
                query: "rust",
                top_k: 1,
                fuzzy_enabled: false,
                mode: QueryMode::And,
                prefilter: None,
            },
            Some(&view),
        )
        .unwrap();
    assert_eq!(hits.len(), 1);
    assert_eq!(hits[0].doc_id, Surrogate::new(2));
}
