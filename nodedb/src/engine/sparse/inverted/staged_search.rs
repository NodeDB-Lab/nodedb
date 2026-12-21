// SPDX-License-Identifier: BUSL-1.1

//! Transaction-aware BM25 reads: a ranked search that folds an open
//! transaction's staged documents in before the top-k cut, and per-document
//! score columns read by point lookups.

use nodedb_fts::posting::TextSearchResult;
use nodedb_fts::{DocScore, DocScorer, FtsSearchParams, IndexScope, StagedView, TextQuery};
use nodedb_types::{Surrogate, SurrogateBitmap, TenantId};

use super::core::InvertedIndex;
use super::errors::fts_index_err;
use crate::engine::sparse::fts_redb::RedbFtsBackend;

/// Scores documents against one query on one index.
pub struct TextDocScorer<'a> {
    inner: DocScorer<'a, RedbFtsBackend>,
}

impl TextDocScorer<'_> {
    /// The score of each of `docs`, parallel to `docs`.
    pub fn score(&self, docs: &[Surrogate]) -> crate::Result<Vec<DocScore>> {
        self.inner.score(docs).map_err(fts_index_err)
    }
}

impl InvertedIndex {
    /// BM25 search with `staged`, the issuing transaction's view of the
    /// index, folded in before the top-k cut.
    pub fn search_staged<'a>(
        &self,
        database_id: u64,
        tid: TenantId,
        index: impl Into<IndexScope<'a>>,
        params: FtsSearchParams<'_>,
        staged: Option<&StagedView>,
    ) -> crate::Result<Vec<TextSearchResult>> {
        self.inner
            .search_staged(database_id, tid.as_u64(), index, params, staged)
            .map_err(fts_index_err)
    }

    /// A per-document scorer of `query` on `index`. `eligible` is the set of
    /// rows the reading query admits, over which the AND-mode fallback is
    /// decided.
    pub fn doc_scorer<'a>(
        &'a self,
        database_id: u64,
        tid: TenantId,
        index: impl Into<IndexScope<'a>>,
        query: TextQuery<'_>,
        eligible: Option<&SurrogateBitmap>,
        staged: Option<StagedView>,
    ) -> crate::Result<TextDocScorer<'a>> {
        self.inner
            .doc_scorer(database_id, tid.as_u64(), index, query, eligible, staged)
            .map(|inner| TextDocScorer { inner })
            .map_err(fts_index_err)
    }
}

#[cfg(test)]
#[path = "staged_search_tests.rs"]
mod tests;
