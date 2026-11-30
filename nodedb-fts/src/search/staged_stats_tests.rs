// SPDX-License-Identifier: Apache-2.0

use nodedb_types::{Surrogate, SurrogateBitmap};

use crate::backend::memory::MemoryBackend;
use crate::bm25;
use crate::index::FtsIndex;
use crate::posting::{QueryMode, TextSearchResult};
use crate::scope::IndexScope;
use crate::search::bm25_search::FtsSearchParams;
use crate::search::doc_scorer::DocScore;
use crate::search::query_terms::TextQuery;
use crate::search::staged::{StagedDoc, StagedView};
use crate::test_support::test_governor;

const DB: u64 = 0;
const T: u64 = 1;

fn staged_doc(idx: &FtsIndex<MemoryBackend>, id: u32, text: &str) -> StagedDoc {
    StagedDoc {
        doc_id: Surrogate(id),
        tokens: idx.analyze_for_collection(DB, T, "docs", text).unwrap(),
    }
}

fn search(
    idx: &FtsIndex<MemoryBackend>,
    query: &str,
    mode: QueryMode,
    staged: Option<&StagedView>,
) -> Vec<TextSearchResult> {
    idx.search_staged(
        DB,
        T,
        "docs",
        FtsSearchParams {
            query,
            top_k: 100,
            fuzzy_enabled: false,
            mode,
            prefilter: None,
        },
        staged,
    )
    .unwrap()
}

fn assert_hits_close(actual: &[TextSearchResult], expected: &[TextSearchResult]) {
    assert_eq!(actual.len(), expected.len());
    for (got, want) in actual.iter().zip(expected) {
        assert_eq!(got.doc_id, want.doc_id);
        assert!(
            (got.score - want.score).abs() < 1e-6,
            "doc {:?}: staged={} committed={}",
            got.doc_id,
            got.score,
            want.score
        );
    }
}

/// Staged insert, update, and delete match a fresh committed index within 1e-6
/// for both `search_staged` and `DocScorer::score`.
#[test]
fn committed_vs_staged_parity_after_insert_update_delete() {
    let staged_idx = FtsIndex::new(MemoryBackend::new(), test_governor());
    let committed_idx = FtsIndex::new(MemoryBackend::new(), test_governor());

    for (id, text) in [
        (1u32, "rust kernel safety memory"),
        (2, "rust legacy parser"),
        (3, "rust web router"),
        (4, "python scripting guide"),
        (5, "rust compiler llvm"),
    ] {
        staged_idx
            .index_document(DB, T, "docs", Surrogate(id), text)
            .unwrap();
    }

    // Final logical state: D2 deleted, D3 updated, D6 inserted.
    for (id, text) in [
        (1u32, "rust kernel safety memory"),
        (3, "rust tokio async runtime server"),
        (4, "python scripting guide"),
        (5, "rust compiler llvm"),
        (6, "rust tokio embedded driver"),
    ] {
        committed_idx
            .index_document(DB, T, "docs", Surrogate(id), text)
            .unwrap();
    }

    let mut hidden = SurrogateBitmap::new();
    hidden.insert(Surrogate(2));
    hidden.insert(Surrogate(3));
    let view = StagedView::new(
        hidden,
        false,
        vec![
            staged_doc(&staged_idx, 3, "rust tokio async runtime server"),
            staged_doc(&staged_idx, 6, "rust tokio embedded driver"),
        ],
    );

    for (query, mode) in [
        ("rust", QueryMode::And),
        ("rust tokio", QueryMode::And),
        ("rust python", QueryMode::Or),
        ("tokio kernel", QueryMode::Or),
    ] {
        let staged_hits = search(&staged_idx, query, mode, Some(&view));
        let committed_hits = search(&committed_idx, query, mode, None);
        assert_hits_close(&staged_hits, &committed_hits);

        let text_query = TextQuery {
            query,
            fuzzy_enabled: false,
            mode,
        };
        let staged_scorer = staged_idx
            .doc_scorer(DB, T, "docs", text_query, None, Some(view.clone()))
            .unwrap();
        let committed_scorer = committed_idx
            .doc_scorer(DB, T, "docs", text_query, None, None)
            .unwrap();
        let probe = [
            Surrogate(1),
            Surrogate(2),
            Surrogate(3),
            Surrogate(4),
            Surrogate(5),
            Surrogate(6),
            Surrogate(99),
        ];
        let staged_scores = staged_scorer.score(&probe).unwrap();
        let committed_scores = committed_scorer.score(&probe).unwrap();
        for (got, want) in staged_scores.iter().zip(&committed_scores) {
            match (got, want) {
                (DocScore::Match(a), DocScore::Match(b)) => {
                    assert!(
                        (a - b).abs() < 1e-6,
                        "query={query} staged={a} committed={b}"
                    );
                }
                _ => assert_eq!(got, want, "query={query}"),
            }
        }
    }
}

/// Both sparse (`hidden.len() * 16 < df`) and dense (`hidden.len() * 16 >= df`)
/// base DF adjustment paths match a fresh committed index.
#[test]
fn sparse_and_dense_hidden_df_paths_match_committed_index() {
    for delete_count in [1u32, 10] {
        let staged_idx = FtsIndex::new(MemoryBackend::new(), test_governor());
        let committed_idx = FtsIndex::new(MemoryBackend::new(), test_governor());

        let mut hidden = SurrogateBitmap::new();
        for id in 1..=100u32 {
            let text = if id.is_multiple_of(2) {
                "rust systems engine memory"
            } else {
                "rust compiler"
            };
            staged_idx
                .index_document(DB, T, "docs", Surrogate(id), text)
                .unwrap();
            if id <= delete_count {
                hidden.insert(Surrogate(id));
            } else {
                committed_idx
                    .index_document(DB, T, "docs", Surrogate(id), text)
                    .unwrap();
            }
        }

        let view = StagedView::new(hidden, false, Vec::new());
        let staged_hits = search(&staged_idx, "rust", QueryMode::And, Some(&view));
        let committed_hits = search(&committed_idx, "rust", QueryMode::And, None);
        assert_hits_close(&staged_hits, &committed_hits);
    }
}

/// `hide_all = true` (TRUNCATE) + 2 staged docs over 100 base docs matches a
/// fresh 2-doc index for both `search_staged` and `DocScorer::score`.
#[test]
fn truncate_with_two_staged_docs_over_hundred_base_docs_matches_fresh_index() {
    let staged_idx = FtsIndex::new(MemoryBackend::new(), test_governor());
    for id in 1..=100u32 {
        staged_idx
            .index_document(
                DB,
                T,
                "docs",
                Surrogate(id),
                "rust legacy distributed systems filler words",
            )
            .unwrap();
    }

    let fresh_idx = FtsIndex::new(MemoryBackend::new(), test_governor());
    fresh_idx
        .index_document(DB, T, "docs", Surrogate(101), "rust alpha")
        .unwrap();
    fresh_idx
        .index_document(DB, T, "docs", Surrogate(102), "rust beta gamma")
        .unwrap();

    let view = StagedView::new(
        SurrogateBitmap::new(),
        true,
        vec![
            staged_doc(&staged_idx, 101, "rust alpha"),
            staged_doc(&staged_idx, 102, "rust beta gamma"),
        ],
    );

    let staged_hits = search(&staged_idx, "rust", QueryMode::And, Some(&view));
    let fresh_hits = search(&fresh_idx, "rust", QueryMode::And, None);
    assert_hits_close(&staged_hits, &fresh_hits);

    let q = TextQuery {
        query: "rust",
        fuzzy_enabled: false,
        mode: QueryMode::And,
    };
    let staged_scorer = staged_idx
        .doc_scorer(DB, T, "docs", q, None, Some(view))
        .unwrap();
    let fresh_scorer = fresh_idx.doc_scorer(DB, T, "docs", q, None, None).unwrap();
    let probe = [Surrogate(1), Surrogate(101), Surrogate(102), Surrogate(999)];
    let staged_scores = staged_scorer.score(&probe).unwrap();
    let fresh_scores = fresh_scorer.score(&probe).unwrap();
    for (got, want) in staged_scores.iter().zip(&fresh_scores) {
        match (got, want) {
            (DocScore::Match(a), DocScore::Match(b)) => {
                assert!((a - b).abs() < 1e-6, "staged={a} fresh={b}");
            }
            _ => assert_eq!(got, want),
        }
    }
}

/// Staged deletion shrinks both `df` and `total_docs` together so IDF stays
/// positive (`idf(1, 1) > 0`).
#[test]
fn staged_deletion_shrinks_df_and_total_docs_without_negative_idf() {
    let idx = FtsIndex::new(MemoryBackend::new(), test_governor());
    idx.index_document(DB, T, "docs", Surrogate(1), "rust alpha")
        .unwrap();
    idx.index_document(DB, T, "docs", Surrogate(2), "rust beta")
        .unwrap();

    let mut hidden = SurrogateBitmap::new();
    hidden.insert(Surrogate(1));
    let view = StagedView::new(hidden, false, Vec::new());

    let resolved = idx
        .resolve_query(
            DB,
            T,
            IndexScope::document("docs"),
            TextQuery {
                query: "rust",
                fuzzy_enabled: false,
                mode: QueryMode::And,
            },
            Some(&view),
        )
        .unwrap()
        .expect("resolved query");
    assert_eq!(resolved.total_docs, 1);
    assert_eq!(resolved.dfs, vec![1]);
    assert!(bm25::idf(resolved.dfs[0], resolved.total_docs) > 0.0);

    let hits = search(&idx, "rust", QueryMode::And, Some(&view));
    assert_eq!(hits.len(), 1);
    assert_eq!(hits[0].doc_id, Surrogate(2));
    assert!(hits[0].score > 0.0);
}

/// Empty-token `StagedDoc` does not cause `NaN` or count in `total_docs`, and
/// duplicate query terms (`"rust rust"`) do not double-count `df`.
#[test]
fn empty_token_staged_doc_and_duplicate_query_terms() {
    let idx = FtsIndex::new(MemoryBackend::new(), test_governor());
    idx.index_document(DB, T, "docs", Surrogate(1), "rust systems")
        .unwrap();

    // Empty staged corpus + empty-token staged doc must never yield NaN.
    let mut only_empty_hidden = SurrogateBitmap::new();
    only_empty_hidden.insert(Surrogate(1));
    let only_empty = StagedView::new(
        only_empty_hidden,
        false,
        vec![StagedDoc {
            doc_id: Surrogate(1),
            tokens: Vec::new(),
        }],
    );
    let empty_resolved = idx
        .resolve_query(
            DB,
            T,
            IndexScope::document("docs"),
            TextQuery {
                query: "rust",
                fuzzy_enabled: false,
                mode: QueryMode::And,
            },
            Some(&only_empty),
        )
        .unwrap()
        .expect("resolved");
    assert_eq!(empty_resolved.total_docs, 0);
    assert_eq!(empty_resolved.dfs, vec![0]);
    assert!(!empty_resolved.avg_doc_len.is_nan());
    assert!(search(&idx, "rust", QueryMode::And, Some(&only_empty)).is_empty());

    // Empty-token doc alongside a live doc does not inflate total_docs or NaN scores,
    // and duplicate query terms ("rust rust") keep df = 2 rather than 4.
    let view = StagedView::new(
        SurrogateBitmap::new(),
        false,
        vec![
            StagedDoc {
                doc_id: Surrogate(2),
                tokens: Vec::new(),
            },
            staged_doc(&idx, 3, "rust rust tokio"),
        ],
    );
    let resolved = idx
        .resolve_query(
            DB,
            T,
            IndexScope::document("docs"),
            TextQuery {
                query: "rust rust",
                fuzzy_enabled: false,
                mode: QueryMode::And,
            },
            Some(&view),
        )
        .unwrap()
        .expect("resolved");
    assert_eq!(resolved.total_docs, 2);
    assert_eq!(resolved.dfs, vec![2, 2]);
    assert!((resolved.avg_doc_len - 2.5).abs() < 1e-6);

    let committed_idx = FtsIndex::new(MemoryBackend::new(), test_governor());
    committed_idx
        .index_document(DB, T, "docs", Surrogate(1), "rust systems")
        .unwrap();
    committed_idx
        .index_document(DB, T, "docs", Surrogate(3), "rust rust tokio")
        .unwrap();

    let staged_hits = search(&idx, "rust rust", QueryMode::And, Some(&view));
    let committed_hits = search(&committed_idx, "rust rust", QueryMode::And, None);
    for hit in &staged_hits {
        assert!(!hit.score.is_nan());
    }
    assert_hits_close(&staged_hits, &committed_hits);
}
