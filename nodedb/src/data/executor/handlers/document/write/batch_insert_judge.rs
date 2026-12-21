// SPDX-License-Identifier: BUSL-1.1

//! The per-row primary-key judgment of a `BatchInsert` page.
//!
//! A page row is an INSERT, judged as `PointInsert` judges one: a key already
//! stored is a `unique` violation (23505), and so is a key an earlier row of
//! the same page names. Under `if_absent` (`ON CONFLICT DO NOTHING`) such a
//! row is skipped instead. The probe runs inside the page's write
//! transaction, so no other writer lands a key between the probe and the
//! commit.

use std::collections::HashSet;

use crate::data::executor::core_loop::CoreLoop;
use crate::engine::document::store::StorageKey;

/// A key the page refuses: stored already, or named twice by the page.
fn duplicate_key(collection: &str, document_id: &str) -> crate::Error {
    crate::Error::RejectedConstraint {
        collection: collection.to_string(),
        constraint: "unique".to_string(),
        detail: format!(
            "duplicate key value '{document_id}' violates primary-key uniqueness on \
             '{collection}'"
        ),
    }
}

/// How the judgment reads one page row.
pub(in crate::data::executor) struct RowProbe<S, D> {
    /// Whether row `i`'s key is already stored.
    pub stored: S,
    /// The key value row `i` names, for the refusal message.
    pub describe: D,
}

/// Which page rows land, in page order, given which keys are stored and
/// whether a duplicate skips. A row's identity is its surrogate, the one
/// `PointInsert` probes: two rows with one primary-key value share it.
pub(in crate::data::executor) fn landing_rows<S, D>(
    collection: &str,
    surrogates: &[nodedb_types::Surrogate],
    if_absent: bool,
    probe: RowProbe<S, D>,
) -> crate::Result<Vec<usize>>
where
    S: FnMut(usize) -> crate::Result<bool>,
    D: Fn(usize) -> String,
{
    let RowProbe {
        mut stored,
        describe,
    } = probe;
    let mut seen: HashSet<u32> = HashSet::with_capacity(surrogates.len());
    let mut landing = Vec::with_capacity(surrogates.len());
    for (i, surrogate) in surrogates.iter().enumerate() {
        let duplicate = !seen.insert(surrogate.as_u32()) || stored(i)?;
        match (duplicate, if_absent) {
            (false, _) => landing.push(i),
            (true, true) => {}
            (true, false) => return Err(duplicate_key(collection, &describe(i))),
        }
    }
    Ok(landing)
}

/// The key value a page row names: its identity column's value in the body
/// (the declared primary key), else the row's document id.
fn row_key_text(identity_column: &str, document_id: &str, body: &[u8]) -> String {
    match nodedb_types::value_from_msgpack(body) {
        Ok(nodedb_types::Value::Object(map)) => match map.get(identity_column) {
            Some(nodedb_types::Value::String(text)) => text.clone(),
            Some(value) if !value.is_null() => value.to_string(),
            Some(_) | None => document_id.to_string(),
        },
        _ => document_id.to_string(),
    }
}

/// One `BatchInsert` page, as its judgment reads it.
pub(in crate::data::executor) struct BatchPage<'a> {
    pub database_id: u64,
    pub tid: u64,
    pub collection: &'a str,
    pub documents: &'a [(String, Vec<u8>)],
    pub surrogates: &'a [nodedb_types::Surrogate],
    pub if_absent: bool,
}

impl CoreLoop {
    /// The rows of a `BatchInsert` page that land, probing each key inside
    /// `txn`. See [`landing_rows`].
    pub(in crate::data::executor) fn batch_insert_landing_rows(
        &self,
        txn: &redb::WriteTransaction,
        page: BatchPage<'_>,
    ) -> crate::Result<Vec<usize>> {
        let BatchPage {
            database_id,
            tid,
            collection,
            documents,
            surrogates,
            if_absent,
        } = page;
        let identity_column = self.identity_column(database_id, tid, collection);
        landing_rows(
            collection,
            surrogates,
            if_absent,
            RowProbe {
                stored: |i: usize| {
                    let key = StorageKey::for_surrogate(surrogates[i]);
                    self.sparse
                        .exists_in_txn(txn, database_id, tid, collection, &key)
                },
                describe: |i: usize| {
                    let (document_id, body) = &documents[i];
                    row_key_text(&identity_column, document_id, body)
                },
            },
        )
    }
}

#[cfg(test)]
#[path = "batch_insert_judge_tests.rs"]
mod tests;
