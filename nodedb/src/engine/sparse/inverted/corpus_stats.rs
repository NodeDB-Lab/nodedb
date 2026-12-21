// SPDX-License-Identifier: BUSL-1.1

//! Corpus-statistics accessors exposing the same `df` / `total_docs` /
//! `avg_doc_len` the base BM25 search reads from the durable index, so the
//! in-transaction FTS overlay merge (read-your-own-writes) can score a
//! staged, not-yet-durable document against the IDENTICAL corpus stats the
//! base search used — a staged doc must not shift the corpus itself, only
//! be scored against it.

use nodedb_fts::IndexScope;
use nodedb_fts::backend::FtsBackend;
use nodedb_types::TenantId;

use super::core::InvertedIndex;

impl InvertedIndex {
    /// Total document count and average document length of one index, as
    /// read by the base BM25 search (`FtsIndex::index_stats`).
    pub fn corpus_stats<'a>(
        &self,
        database_id: u64,
        tid: TenantId,
        index: impl Into<IndexScope<'a>>,
    ) -> crate::Result<(u32, f32)> {
        self.inner.index_stats(database_id, tid.as_u64(), index)
    }

    /// Document frequency (number of documents containing `term`) for a
    /// single already-analyzed term in one index, read from the same POSTINGS
    /// table the base search scores against.
    pub fn term_df<'a>(
        &self,
        database_id: u64,
        tid: TenantId,
        index: impl Into<IndexScope<'a>>,
        term: &str,
    ) -> crate::Result<u32> {
        let count =
            self.inner
                .backend()
                .term_doc_count(database_id, tid.as_u64(), index.into(), term)?;
        Ok(u32::try_from(count).unwrap_or(u32::MAX))
    }

    /// Every document one index holds, read in one transaction. An index
    /// holds a document exactly when it records the document's length.
    pub fn index_members<'a>(
        &self,
        database_id: u64,
        tid: TenantId,
        index: impl Into<IndexScope<'a>>,
    ) -> crate::Result<std::collections::HashSet<nodedb_types::Surrogate>> {
        self.inner
            .backend()
            .index_members(database_id, tid.as_u64(), index.into())
    }

    /// Whether any document currently holds text in one index.
    pub fn has_text<'a>(
        &self,
        database_id: u64,
        tid: TenantId,
        index: impl Into<IndexScope<'a>>,
    ) -> crate::Result<bool> {
        let (count, _) =
            self.inner
                .backend()
                .collection_stats(database_id, tid.as_u64(), index.into())?;
        Ok(count > 0)
    }
}

#[cfg(test)]
#[path = "corpus_stats_tests.rs"]
mod tests;
