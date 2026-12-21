// SPDX-License-Identifier: BUSL-1.1

//! Removal of many documents from the inverted index in one write
//! transaction.
//!
//! A bulk delete removes its rows' text in batches. Each removed document
//! drops one POSTINGS row per term it holds, and each index's corpus counters
//! are updated once per batch, so a batch costs the postings it removes, not
//! the length of the lists they sit in.

use std::collections::{BTreeMap, HashSet};

use nodedb_fts::IndexScope;
use nodedb_types::{Surrogate, TenantId};

use super::core::InvertedIndex;
use super::doc_fields;
use super::doc_terms;
use super::errors::inverted_err;
use super::indexing::{IndexDocScope, prior_doc_length};
use crate::engine::sparse::btree::storage_bytes::SPARSE_COUNTER;
use crate::engine::sparse::fts_redb::bytes::remove_doc_row;
use crate::engine::sparse::fts_redb::keys::doc_key;
use crate::engine::sparse::fts_redb::tables::DOC_LENGTHS;
use crate::engine::storage_bytes::StorageDelta;

/// The edits one index takes from a batch.
#[derive(Default)]
struct IndexEdits {
    /// Term → documents leaving its posting list.
    postings: BTreeMap<String, HashSet<Surrogate>>,
    /// Documents leaving the index.
    count: i64,
    /// Token length leaving the index.
    total: i64,
}

impl InvertedIndex {
    /// Remove `surrogates` from every index of `collection` in one write
    /// transaction, each document's indexed version ending at system-time
    /// ordinal `ordinal`. A document not in an index is left alone there.
    /// Either every removal commits or none does.
    pub fn remove_documents(
        &self,
        database_id: u64,
        tid: TenantId,
        collection: &str,
        surrogates: &[Surrogate],
        ordinal: i64,
    ) -> crate::Result<()> {
        if surrogates.is_empty() {
            return Ok(());
        }
        let db = self.inner.backend().db();
        let txn = db.begin_write().map_err(|e| inverted_err("write txn", e))?;
        // Keyed by field key: empty for the whole-document index.
        let mut edits: BTreeMap<String, IndexEdits> = BTreeMap::new();
        let mut delta = StorageDelta::default();
        for surrogate in surrogates {
            let doc = IndexDocScope {
                database_id,
                tid,
                collection,
                surrogate: *surrogate,
                ordinal,
            };
            self.note_doc_write(doc);
            let mut field_keys = doc_fields::read(&txn, doc)?;
            field_keys.push(String::new());
            for field_key in field_keys {
                let index = scope_of(collection, &field_key)?;
                let Some(old_len) = prior_doc_length(&txn, doc, index)? else {
                    continue;
                };
                // The version's tokens leave for the history before its
                // postings go.
                self.end_text_version_in_txn(&txn, doc, index, old_len, &mut delta)?;
                let terms = doc_terms::occupied_terms(&txn, doc, index, true)?;
                doc_terms::clear(&txn, doc, index, &mut delta)?;
                {
                    let mut lengths = txn
                        .open_table(DOC_LENGTHS)
                        .map_err(|e| inverted_err("open doc_lengths", e))?;
                    remove_doc_row(
                        &mut lengths,
                        doc_key(database_id, tid.as_u64(), index, *surrogate),
                        &mut delta,
                    )
                    .map_err(|e| inverted_err("remove doc length", e))?;
                }
                let entry = edits.entry(field_key).or_default();
                for term in terms {
                    entry.postings.entry(term).or_default().insert(*surrogate);
                }
                entry.count -= 1;
                entry.total -= i64::from(old_len);
            }
            doc_fields::clear(&txn, doc, &mut delta)?;
        }
        for (field_key, index_edits) in &edits {
            let index = scope_of(collection, field_key)?;
            doc_terms::strip_postings_many(
                &txn,
                (database_id, tid.as_u64()),
                index,
                &index_edits.postings,
                &mut delta,
            )?;
            Self::update_stats_in_txn(
                &txn,
                database_id,
                tid,
                index,
                index_edits.count,
                index_edits.total,
            )?;
        }
        delta.apply(&txn, SPARSE_COUNTER)?;
        txn.commit()
            .map_err(|e| inverted_err("commit batch remove", e))?;
        Ok(())
    }
}

/// The index a stored field key names: the whole-document index for the
/// empty key.
fn scope_of<'a>(collection: &'a str, field_key: &'a str) -> crate::Result<IndexScope<'a>> {
    if field_key.is_empty() {
        return Ok(IndexScope::document(collection));
    }
    IndexScope::field(collection, field_key)
        .ok_or_else(|| inverted_err("doc_fields", "stored field name is empty"))
}

#[cfg(test)]
#[path = "batch_removal_tests.rs"]
mod tests;
