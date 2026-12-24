// SPDX-License-Identifier: BUSL-1.1

//! The one place a staged put body becomes a row a search reads.
//!
//! A staged body keeps the encoding its engine stages: a columnar-family row
//! is a positional array, a KV row is the value without its key, a
//! vector-primary row holds its sidecar beside its vector, and a document row
//! is the stored body. A committed row reaches a search in another form: the
//! columnar and KV readers hand out a MessagePack map (`engine_row_body`),
//! and the sparse store hands out the stored body.
//!
//! [`StagedRows`] turns a staged body into the form the committed rows of the
//! same collection have. Every text, vector, sparse and hybrid search reads a
//! staged body through it and never decodes the staged bytes itself.

use std::borrow::Cow;
use std::collections::HashMap;

use nodedb_types::StorageKey;
use nodedb_types::columnar::ColumnarSchema;
use nodedb_types::value::Value;

use super::super::stage_write::unhex_key;
use super::staged::CollKey;
use super::{Staged, TxnOverlay, staged_vector_sidecar};
use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::doc_format::decode_document;
use crate::data::executor::handlers::engine_row_body::encode_columnar_row_msgpack;
use crate::data::executor::handlers::search_cut::SearchCut;
use crate::data::executor::row_shape::{kv_row_to_doc, sparse_body_to_msgpack};
use crate::data::executor::sparse_body_format::{SparseBodyFormat, SparseBodyFormatRef};
use crate::data::executor::task::ExecutionTask;
use crate::types::TxnId;

/// How the staged bodies of one collection are laid out.
enum StagedLayout {
    /// A positional row in the transaction's schema, or a synced geometry
    /// document.
    Columnar(ColumnarSchema),
    /// A KV value. The map holds each staged row's raw key by slot.
    Kv(HashMap<u32, Vec<u8>>),
    /// A body in the sparse store's encoding.
    Sparse(SparseBodyFormat),
}

/// What a transaction reads for one row.
#[derive(Debug, PartialEq, Eq)]
pub(in crate::data::executor) enum StagedRead {
    /// The transaction did not write the row. The committed row stands.
    Base,
    /// The transaction removed the row.
    Hidden,
    /// The staged row, in the format [`StagedRows::format`] names.
    Row(Vec<u8>),
}

/// The staged rows of one collection in one transaction, read in the form
/// its committed rows have.
pub(in crate::data::executor) struct StagedRows<'a> {
    pub overlay: &'a TxnOverlay,
    pub(super) coll_key: CollKey,
    layout: StagedLayout,
}

impl StagedRows<'_> {
    /// The format of every row this reader returns, and of every committed
    /// row of the collection.
    pub(in crate::data::executor) fn format(&self) -> SparseBodyFormatRef<'_> {
        match &self.layout {
            StagedLayout::Columnar(_) | StagedLayout::Kv(_) => SparseBodyFormatRef::Document,
            StagedLayout::Sparse(format) => format.as_format_ref(),
        }
    }

    /// The staged put `body` of `slot`, in [`Self::format`].
    ///
    /// # Errors
    ///
    /// A body its layout does not read, or a KV row whose key is not bound.
    pub(in crate::data::executor) fn row<'b>(
        &self,
        slot: u32,
        body: &'b [u8],
    ) -> crate::Result<Cow<'b, [u8]>> {
        match &self.layout {
            StagedLayout::Columnar(schema) => {
                let value = nodedb_types::value_from_msgpack(body)
                    .map_err(|e| self.undecodable(slot, &e.to_string()))?;
                match value {
                    Value::Array(values) => {
                        encode_columnar_row_msgpack(schema, &values).map(Cow::Owned)
                    }
                    Value::Object(_) => Ok(Cow::Borrowed(body)),
                    _ => Err(self.undecodable(slot, "not a positional row or a document")),
                }
            }
            StagedLayout::Kv(keys) => {
                let key = keys
                    .get(&slot)
                    .ok_or_else(|| self.undecodable(slot, "its KV key is not bound"))?;
                Ok(Cow::Owned(kv_row_to_doc(key, body)?.1))
            }
            StagedLayout::Sparse(SparseBodyFormat::VectorSidecar) => {
                staged_vector_sidecar(body).map(Cow::Owned)
            }
            StagedLayout::Sparse(SparseBodyFormat::Document | SparseBodyFormat::Strict(_)) => {
                Ok(Cow::Borrowed(body))
            }
        }
    }

    /// The staged put `body` of `slot` as the MessagePack body a search
    /// attaches to a hit, the form `engine_row_body_at` returns.
    pub(in crate::data::executor) fn msgpack(
        &self,
        slot: u32,
        body: &[u8],
    ) -> crate::Result<Vec<u8>> {
        let row = self.row(slot, body)?;
        Ok(sparse_body_to_msgpack(&row, self.format())?.into_owned())
    }

    /// What the transaction reads for row `key`.
    pub(in crate::data::executor) fn read(&self, key: &StorageKey) -> crate::Result<StagedRead> {
        let slot = key.surrogate().as_u32();
        Ok(match self.overlay.get(&self.coll_key, slot)?.as_deref() {
            Some(Staged::Put(body)) => StagedRead::Row(self.row(slot, body)?.into_owned()),
            Some(Staged::Tombstone) => StagedRead::Hidden,
            None if self.overlay.base_visible(&self.coll_key) => StagedRead::Base,
            None => StagedRead::Hidden,
        })
    }

    /// [`Self::read`] with the row as [`Self::msgpack`] renders it.
    pub(in crate::data::executor) fn read_msgpack(
        &self,
        key: &StorageKey,
    ) -> crate::Result<StagedRead> {
        Ok(match self.read(key)? {
            StagedRead::Row(row) => {
                StagedRead::Row(sparse_body_to_msgpack(&row, self.format())?.into_owned())
            }
            other => other,
        })
    }

    fn undecodable(&self, slot: u32, reason: &str) -> crate::Error {
        crate::Error::Serialization {
            format: "msgpack".into(),
            detail: format!(
                "staged row {slot} of '{}' does not decode: {reason}",
                self.coll_key.2
            ),
        }
    }
}

impl CoreLoop {
    /// The staged rows `txn_id` holds for `coll_key`. `None` when the
    /// transaction staged nothing for the collection, so every committed row
    /// stands.
    ///
    /// Refreshes the transaction's lease: a read of its own writes keeps it
    /// alive.
    pub(in crate::data::executor) fn staged_rows(
        &self,
        txn_id: TxnId,
        coll_key: &CollKey,
    ) -> crate::Result<Option<StagedRows<'_>>> {
        self.touch_overlay(txn_id);
        let Some(overlay) = self
            .txn_overlays
            .get(&txn_id)
            .filter(|overlay| overlay.stages_collection(coll_key))
        else {
            return Ok(None);
        };
        let (database_id, tid, collection) = coll_key;
        let layout = if let Some(schema) = self.columnar_txn_schema(coll_key, Some(txn_id))? {
            StagedLayout::Columnar(schema)
        } else if overlay.stages_kv_rows(coll_key)
            || self.is_kv_collection(database_id.as_u64(), tid.as_u64(), collection)
        {
            StagedLayout::Kv(staged_kv_keys(overlay, coll_key)?)
        } else {
            StagedLayout::Sparse(self.sparse_body_format(*database_id, *tid, collection))
        };
        Ok(Some(StagedRows {
            overlay,
            coll_key: coll_key.clone(),
            layout,
        }))
    }

    /// The staged rows a search at `cut` merges: those of the issuing
    /// transaction when the cut merges them.
    pub(in crate::data::executor) fn search_staged_rows(
        &self,
        task: &ExecutionTask,
        coll_key: &CollKey,
        cut: SearchCut,
    ) -> crate::Result<Option<StagedRows<'_>>> {
        match task.request.txn_id.filter(|_| cut.merge_overlay) {
            Some(txn_id) => self.staged_rows(txn_id, coll_key),
            None => Ok(None),
        }
    }

    /// The staged put `body` of `slot` as the document its COMMIT indexes.
    /// `None` when a sparse collection has no registered config, so nothing
    /// of it is indexed.
    pub(in crate::data::executor) fn staged_indexed_doc(
        &self,
        rows: &StagedRows<'_>,
        slot: u32,
        body: &[u8],
    ) -> crate::Result<Option<serde_json::Value>> {
        match &rows.layout {
            StagedLayout::Columnar(_) | StagedLayout::Kv(_) => {
                decode_document(&rows.row(slot, body)?).map(Some)
            }
            StagedLayout::Sparse(SparseBodyFormat::VectorSidecar) => {
                self.decode_indexed_body(&rows.coll_key, &rows.msgpack(slot, body)?)
            }
            StagedLayout::Sparse(SparseBodyFormat::Document | SparseBodyFormat::Strict(_)) => {
                self.decode_indexed_body(&rows.coll_key, body)
            }
        }
    }
}

/// The raw key of each staged KV value of `coll_key`, by slot.
fn staged_kv_keys(
    overlay: &TxnOverlay,
    coll_key: &CollKey,
) -> crate::Result<HashMap<u32, Vec<u8>>> {
    let mut keys = HashMap::new();
    for item in overlay.iter_staged_bindings_for_collection(coll_key) {
        let (identity, slot, staged) = item?;
        if matches!(&*staged, Staged::Put(_))
            && let Some(key) = unhex_key(identity.as_str())
        {
            keys.insert(slot, key);
        }
    }
    Ok(keys)
}

#[cfg(test)]
#[path = "staged_rows_tests.rs"]
mod tests;
