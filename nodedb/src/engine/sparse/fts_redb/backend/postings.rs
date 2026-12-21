// SPDX-License-Identifier: BUSL-1.1

//! Posting-list operations against the `POSTINGS` table, each in its own
//! transaction. Rows are keyed by
//! `(database_id, tenant_id, collection, field, term, surrogate)`: one row
//! per document per term (see the `posting_rows` sibling module).

use nodedb_fts::IndexScope;
use nodedb_fts::posting::Posting;
use nodedb_types::Surrogate;
use redb::{ReadableDatabase, ReadableTable};

use super::core::RedbFtsBackend;
use super::posting_rows::{self, PostingWrite};
use super::shared::redb_err;
use crate::engine::sparse::btree::storage_bytes::SPARSE_COUNTER;
use crate::engine::sparse::fts_redb::keys::{KeyOwner, doc_key};
use crate::engine::sparse::fts_redb::scan;
use crate::engine::sparse::fts_redb::tables::{DOC_LENGTHS, POSTINGS};
use crate::engine::storage_bytes::StorageDelta;

pub(super) fn read(
    backend: &RedbFtsBackend,
    database_id: u64,
    tid: u64,
    index: IndexScope<'_>,
    term: &str,
) -> crate::Result<Vec<Posting>> {
    let read_txn = backend
        .db
        .begin_read()
        .map_err(|e| redb_err("read txn", e))?;
    let table = read_txn
        .open_table(POSTINGS)
        .map_err(|e| redb_err("open postings", e))?;
    posting_rows::read_list(&table, database_id, tid, index, term)
}

/// The posting list of `term` with the token count of each posting's
/// document, read from the posting rows alone.
pub(super) fn read_with_lengths(
    backend: &RedbFtsBackend,
    database_id: u64,
    tid: u64,
    index: IndexScope<'_>,
    term: &str,
) -> crate::Result<Vec<(Posting, u32)>> {
    let read_txn = backend
        .db
        .begin_read()
        .map_err(|e| redb_err("read txn", e))?;
    let table = read_txn
        .open_table(POSTINGS)
        .map_err(|e| redb_err("open postings", e))?;
    posting_rows::read_list_with_lengths(&table, database_id, tid, index, term)
}

/// The number of documents holding a posting under `term`.
pub(super) fn doc_count(
    backend: &RedbFtsBackend,
    database_id: u64,
    tid: u64,
    index: IndexScope<'_>,
    term: &str,
) -> crate::Result<usize> {
    let read_txn = backend
        .db
        .begin_read()
        .map_err(|e| redb_err("read txn", e))?;
    let table = read_txn
        .open_table(POSTINGS)
        .map_err(|e| redb_err("open postings", e))?;
    posting_rows::count(&table, database_id, tid, index, term)
}

/// The token count a row records for `posting`'s document: the length the
/// index holds, or the term frequency, the tightest length the posting
/// proves, when the index holds none.
fn length_of(
    lengths: &impl ReadableTable<scan::DocKeyDef, &'static [u8]>,
    database_id: u64,
    tid: u64,
    index: IndexScope<'_>,
    posting: &Posting,
) -> crate::Result<u32> {
    let Some(value) = lengths
        .get(doc_key(database_id, tid, index, posting.doc_id))
        .map_err(|e| redb_err("get doc_length", e))?
    else {
        return Ok(posting.term_freq);
    };
    zerompk::from_msgpack::<u32>(value.value()).map_err(|e| redb_err("deserialize doc_length", e))
}

/// Run `apply` on the POSTINGS table in one committed write transaction,
/// and apply the stored-bytes change it records before the commit.
fn with_postings<R>(
    backend: &RedbFtsBackend,
    apply: impl FnOnce(&mut posting_rows::PostingTable<'_>, &mut StorageDelta) -> crate::Result<R>,
) -> crate::Result<R> {
    let write_txn = backend
        .db
        .begin_write()
        .map_err(|e| redb_err("write txn", e))?;
    let mut delta = StorageDelta::default();
    let out = {
        let mut table = write_txn
            .open_table(POSTINGS)
            .map_err(|e| redb_err("open postings", e))?;
        apply(&mut table, &mut delta)?
    };
    delta.apply(&write_txn, SPARSE_COUNTER)?;
    write_txn.commit().map_err(|e| redb_err("commit", e))?;
    Ok(out)
}

/// Run `apply` on the POSTINGS table and the DOC_LENGTHS table in one
/// committed write transaction, and apply the stored-bytes change it
/// records before the commit.
fn with_postings_and_lengths<R>(
    backend: &RedbFtsBackend,
    apply: impl FnOnce(
        &mut posting_rows::PostingTable<'_>,
        &redb::Table<'_, scan::DocKeyDef, &'static [u8]>,
        &mut StorageDelta,
    ) -> crate::Result<R>,
) -> crate::Result<R> {
    let write_txn = backend
        .db
        .begin_write()
        .map_err(|e| redb_err("write txn", e))?;
    let mut delta = StorageDelta::default();
    let out = {
        let lengths = write_txn
            .open_table(DOC_LENGTHS)
            .map_err(|e| redb_err("open doc_lengths", e))?;
        let mut table = write_txn
            .open_table(POSTINGS)
            .map_err(|e| redb_err("open postings", e))?;
        apply(&mut table, &lengths, &mut delta)?
    };
    delta.apply(&write_txn, SPARSE_COUNTER)?;
    write_txn.commit().map_err(|e| redb_err("commit", e))?;
    Ok(out)
}

pub(super) fn write(
    backend: &RedbFtsBackend,
    database_id: u64,
    tid: u64,
    index: IndexScope<'_>,
    term: &str,
    postings: &[Posting],
) -> crate::Result<()> {
    with_postings_and_lengths(backend, |table, lengths, delta| {
        let rows = postings
            .iter()
            .map(|posting| {
                Ok(PostingWrite {
                    term,
                    posting,
                    doc_len: length_of(lengths, database_id, tid, index, posting)?,
                })
            })
            .collect::<crate::Result<Vec<PostingWrite<'_>>>>()?;
        posting_rows::replace_list(table, database_id, tid, index, term, &rows, delta)
    })
}

pub(super) fn remove(
    backend: &RedbFtsBackend,
    database_id: u64,
    tid: u64,
    index: IndexScope<'_>,
    term: &str,
) -> crate::Result<()> {
    with_postings(backend, |table, delta| {
        posting_rows::remove_list(table, database_id, tid, index, term, delta).map(|_| ())
    })
}

pub(super) fn upsert_one(
    backend: &RedbFtsBackend,
    database_id: u64,
    tid: u64,
    index: IndexScope<'_>,
    term: &str,
    posting: &Posting,
) -> crate::Result<()> {
    with_postings_and_lengths(backend, |table, lengths, delta| {
        let row = PostingWrite {
            term,
            posting,
            doc_len: length_of(lengths, database_id, tid, index, posting)?,
        };
        posting_rows::put(table, database_id, tid, index, row, delta)
    })
}

pub(super) fn remove_one(
    backend: &RedbFtsBackend,
    database_id: u64,
    tid: u64,
    index: IndexScope<'_>,
    term: &str,
    doc_id: Surrogate,
) -> crate::Result<()> {
    with_postings(backend, |table, delta| {
        posting_rows::remove(table, database_id, tid, index, term, doc_id, delta).map(|_| ())
    })
}

pub(super) fn collection_terms(
    backend: &RedbFtsBackend,
    database_id: u64,
    tid: u64,
    index: IndexScope<'_>,
) -> crate::Result<Vec<String>> {
    let read_txn = backend
        .db
        .begin_read()
        .map_err(|e| redb_err("read txn", e))?;
    let table = read_txn
        .open_table(POSTINGS)
        .map_err(|e| redb_err("open postings", e))?;
    let terms = scan::posting_terms(&table, KeyOwner::index(database_id, tid, index))
        .map_err(|e| redb_err("postings range", e))?;
    Ok(terms.into_iter().map(|(_, term)| term).collect())
}

#[cfg(test)]
#[path = "postings_tests.rs"]
mod tests;
