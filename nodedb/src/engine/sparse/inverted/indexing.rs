// SPDX-License-Identifier: BUSL-1.1

//! Per-index writes for the inverted index.
//!
//! All writes bypass the LSM memtable and go directly to the persistent
//! POSTINGS / DOC_LENGTHS / DOC_TERMS / STATS tables so they can participate
//! in the caller's redb write transaction (Origin transactional indexing).
//!
//! A re-index of one index is a full replacement of the document's footprint
//! there, not an overlay: the terms the new text no longer contains are
//! retracted first (see the `doc_terms` sibling module), then the new text's
//! postings are written. The per-document orchestration across indexes lives
//! in the `document` sibling module. Removal lives in the `removal` sibling
//! module.

use std::collections::{BTreeSet, HashMap};

use redb::{ReadableTable as _, WriteTransaction};
use tracing::debug;

use nodedb_fts::posting::Posting;
use nodedb_fts::{DocumentText, IndexScope};
use nodedb_types::{Surrogate, TenantId};

use super::core::InvertedIndex;
use super::doc_terms;
use super::errors::inverted_err;
use crate::engine::sparse::fts_redb::backend::posting_rows::{self, PostingWrite};
use crate::engine::sparse::fts_redb::bytes::put_doc_row;
use crate::engine::sparse::fts_redb::keys::{doc_key, stats_key};
use crate::engine::sparse::fts_redb::tables::{DOC_LENGTHS, POSTINGS, STATS};
use crate::engine::storage_bytes::StorageDelta;

/// `(database_id, tenant, collection, surrogate)` scope shared by the
/// transaction-participating indexing entry points.
#[derive(Clone, Copy)]
pub struct IndexDocScope<'a> {
    /// Owning database id.
    pub database_id: u64,
    /// Owning tenant id.
    pub tid: TenantId,
    /// Collection the document belongs to.
    pub collection: &'a str,
    /// Global surrogate identity of the document.
    pub surrogate: Surrogate,
    /// System-time ordinal of the write: the document's prior indexed
    /// version ends there, and the version it indexes starts there.
    /// [`super::UNVERSIONED`] keeps no history.
    pub ordinal: i64,
}

impl InvertedIndex {
    /// Tokenize `text` with the collection's configured analyzer (falls back
    /// to the default analyzer when the collection has none bound).
    ///
    /// This is the single analyzer-resolution entry point for the whole
    /// inverted-index module: forward indexing (`index_document`,
    /// `index_document_in_txn`) and query-term canonicalization
    /// (`phrase_search`) all call through here so a document is always
    /// tokenized the same way it is later matched against, whether the write
    /// is durable or still staged in an open transaction. Every index of a
    /// collection shares its analyzer.
    pub fn analyze_for_collection(
        &self,
        database_id: u64,
        tid: TenantId,
        collection: &str,
        text: &str,
    ) -> crate::Result<Vec<String>> {
        self.inner
            .analyze_for_collection(database_id, tid.as_u64(), collection, text)
    }

    /// Bind a collection's per-collection FTS analyzer, persisted to backend
    /// metadata. `analyze_for_collection` resolves it from this point on for
    /// every write and read of the collection's text.
    pub fn set_collection_analyzer(
        &self,
        database_id: u64,
        tid: TenantId,
        collection: &str,
        analyzer_name: &str,
    ) -> crate::Result<()> {
        self.inner
            .set_collection_analyzer(database_id, tid.as_u64(), collection, analyzer_name)
    }

    /// The analyzer and fuzzy default this core holds for `collection`. An
    /// unset analyzer reads as `None`, an unset fuzzy default as `false`.
    pub fn collection_analysis(
        &self,
        database_id: u64,
        tid: TenantId,
        collection: &str,
    ) -> crate::Result<(Option<String>, bool)> {
        let analyzer = self
            .inner
            .get_collection_analyzer(database_id, tid.as_u64(), collection)?;
        let fuzzy = self
            .inner
            .get_collection_fuzzy(database_id, tid.as_u64(), collection)?;
        Ok((analyzer, fuzzy))
    }

    /// Bind whether searches over `collection` fall back to fuzzy matching by
    /// default, persisted to backend metadata. `FtsIndex::search` ORs it into
    /// every query's own fuzzy flag.
    pub fn set_collection_fuzzy(
        &self,
        database_id: u64,
        tid: TenantId,
        collection: &str,
        fuzzy: bool,
    ) -> crate::Result<()> {
        self.inner
            .set_collection_fuzzy(database_id, tid.as_u64(), collection, fuzzy)
    }

    /// Index a document's text into its whole-document index and one index
    /// per top-level string field, in its own write transaction.
    ///
    /// Text that analyzes to no terms is a removal, not a no-op: an update
    /// that strips a document (or one field) of every indexable word must take
    /// it out of that index, or it keeps matching the words it used to
    /// contain.
    pub fn index_document(
        &self,
        database_id: u64,
        tid: TenantId,
        collection: &str,
        surrogate: Surrogate,
        text: &DocumentText,
    ) -> crate::Result<()> {
        self.index_document_at(
            database_id,
            tid,
            collection,
            surrogate,
            text,
            super::UNVERSIONED,
        )
    }

    /// [`Self::index_document`] at system-time ordinal `ordinal`: the
    /// document's prior indexed version ends there, and the new one starts
    /// there.
    pub fn index_document_at(
        &self,
        database_id: u64,
        tid: TenantId,
        collection: &str,
        surrogate: Surrogate,
        text: &DocumentText,
        ordinal: i64,
    ) -> crate::Result<()> {
        let doc = IndexDocScope {
            database_id,
            tid,
            collection,
            surrogate,
            ordinal,
        };
        let db = self.inner.backend().db();
        let write_txn = db.begin_write().map_err(|e| inverted_err("write txn", e))?;
        self.index_document_in_txn(&write_txn, doc, text)?;
        write_txn
            .commit()
            .map_err(|e| inverted_err("commit index", e))?;
        Ok(())
    }

    /// Core per-index write: postings, doc length, term set, and stats of
    /// `doc` in `index`, within a transaction. Bypasses the LSM memtable so
    /// Origin transactions can stay atomic with the document write. `delta`
    /// records the stored bytes the write changes.
    pub(super) fn write_index_data(
        &self,
        txn: &WriteTransaction,
        doc: IndexDocScope<'_>,
        index: IndexScope<'_>,
        tokens: &[String],
        delta: &mut StorageDelta,
    ) -> crate::Result<()> {
        let IndexDocScope {
            database_id,
            tid,
            surrogate,
            ..
        } = doc;
        let t = tid.as_u64();

        let mut term_postings: HashMap<&str, (u32, Vec<u32>)> = HashMap::new();
        for (pos, token) in tokens.iter().enumerate() {
            let entry = term_postings
                .entry(token.as_str())
                .or_insert((0, Vec::new()));
            entry.0 += 1;
            entry.1.push(pos as u32);
        }

        let doc_len = tokens.len() as u32;

        // The surrogate's prior length is read BEFORE anything is written, in
        // the same write transaction as every mutation below, so the
        // check-and-increment is atomic (no TOCTOU). Its presence is the
        // idempotency key AND the "is this an update?" signal: it means this
        // surrogate was already counted into this index's STATS by a prior
        // index (live write or an earlier WAL replay pass), so a repeat index
        // of the SAME surrogate must not increment `count` again — and it
        // means a previous version of the document holds postings that may
        // need retracting.
        let prior_len = prior_doc_length(txn, doc, index)?;
        // The prior version's tokens leave for the history before the
        // strip below removes its postings.
        if let Some(len) = prior_len {
            self.end_text_version_in_txn(txn, doc, index, len, delta)?;
        }

        // Retract the document from every term the previous version put it in
        // that the new text does not: the loop below only touches terms
        // present in `tokens`, so without this a word deleted by an update
        // keeps its posting and its inflated `df` forever.
        let new_terms: BTreeSet<&str> = term_postings.keys().copied().collect();
        let dropped: Vec<String> = doc_terms::occupied_terms(txn, doc, index, prior_len.is_some())?
            .into_iter()
            .filter(|term| !new_terms.contains(term.as_str()))
            .collect();
        doc_terms::strip_postings(txn, doc, index, &dropped, delta)?;
        doc_terms::put(txn, doc, index, &new_terms, delta)?;

        let mut postings_table = txn
            .open_table(POSTINGS)
            .map_err(|e| inverted_err("open postings", e))?;

        let term_count = term_postings.len();
        // One row per term, keyed by the surrogate: writing it replaces the
        // document's prior posting and leaves every other document's row
        // untouched, so the cost does not grow with the term's list.
        for (term, (freq, positions)) in term_postings {
            let posting = Posting {
                doc_id: surrogate,
                term_freq: freq,
                positions,
            };
            let row = PostingWrite {
                term,
                posting: &posting,
                doc_len,
            };
            posting_rows::put(&mut postings_table, database_id, t, index, row, delta)?;
        }
        drop(postings_table);

        let mut lengths = txn
            .open_table(DOC_LENGTHS)
            .map_err(|e| inverted_err("open doc_lengths", e))?;

        let len_bytes =
            zerompk::to_msgpack_vec(&doc_len).map_err(|e| inverted_err("serialize doc_len", e))?;
        put_doc_row(
            &mut lengths,
            doc_key(database_id, t, index, surrogate),
            len_bytes.as_slice(),
            delta,
        )
        .map_err(|e| inverted_err("insert doc_len", e))?;
        drop(lengths);

        let (count_delta, total_delta) = match prior_len {
            // New document: bump the doc count and add its full length.
            None => (1i64, doc_len as i64),
            // Re-index of an already-counted surrogate (replay of an
            // unchanged doc, or a genuine re-index of changed content): the
            // doc was already counted once, so `count` does not change;
            // `total` only moves by the delta between the new and prior
            // length (zero for an identical replay).
            Some(prior) => (0i64, doc_len as i64 - prior as i64),
        };

        Self::update_stats_in_txn(txn, database_id, tid, index, count_delta, total_delta)?;
        self.start_text_version_in_txn(txn, doc, index, delta)?;

        debug!(
            database_id,
            tid = t,
            collection = index.collection(),
            field = index.field_key(),
            surrogate = surrogate.as_u32(),
            tokens = tokens.len(),
            terms = term_count,
            "indexed document"
        );
        Ok(())
    }

    /// Atomically update one index's `(doc_count, total_token_sum)` in STATS
    /// by the given explicit deltas.
    ///
    /// Callers compute `count_delta` / `total_delta` themselves rather than
    /// this function inferring "new doc vs. removal" from the sign of a
    /// single combined delta: a re-index of an already-counted surrogate
    /// (e.g. WAL replay) needs `count_delta == 0` with a `total_delta` that
    /// may be positive, negative, or zero.
    pub(super) fn update_stats_in_txn(
        txn: &WriteTransaction,
        database_id: u64,
        tid: TenantId,
        index: IndexScope<'_>,
        count_delta: i64,
        total_delta: i64,
    ) -> crate::Result<()> {
        let key = stats_key(database_id, tid.as_u64(), index);
        let mut stats = txn
            .open_table(STATS)
            .map_err(|e| inverted_err("open stats", e))?;
        let (count, total) = match stats.get(key).map_err(|e| inverted_err("read stats", e))? {
            Some(v) => zerompk::from_msgpack::<(u32, u64)>(v.value())
                .map_err(|e| inverted_err("decode stats", e))?,
            None => (0, 0),
        };

        let new_count = (i64::from(count) + count_delta).clamp(0, i64::from(u32::MAX)) as u32;
        let new_total = (total as i64).saturating_add(total_delta).max(0) as u64;

        let bytes = zerompk::to_msgpack_vec(&(new_count, new_total))
            .map_err(|e| inverted_err("serialize stats", e))?;
        stats
            .insert(key, bytes.as_slice())
            .map_err(|e| inverted_err("insert stats", e))?;
        Ok(())
    }
}

/// The token length a previous index recorded for this surrogate in `index`,
/// or `None` when the document is not in that index.
///
/// Shared by the index and removal paths: both need it as the authoritative
/// "is this document already counted into STATS?" answer, and both must read
/// it inside the same write transaction as the mutation it gates.
pub(super) fn prior_doc_length(
    txn: &WriteTransaction,
    doc: IndexDocScope<'_>,
    index: IndexScope<'_>,
) -> crate::Result<Option<u32>> {
    let table = txn
        .open_table(DOC_LENGTHS)
        .map_err(|e| inverted_err("open doc_lengths", e))?;
    let key = doc_key(doc.database_id, doc.tid.as_u64(), index, doc.surrogate);
    match table
        .get(key)
        .map_err(|e| inverted_err("read doc_length", e))?
    {
        Some(v) => zerompk::from_msgpack::<u32>(v.value())
            .map(Some)
            .map_err(|e| inverted_err("decode doc_length", e)),
        None => Ok(None),
    }
}

#[cfg(test)]
#[path = "indexing_tests.rs"]
mod tests;
