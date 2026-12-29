// SPDX-License-Identifier: BUSL-1.1

//! Undo of one sync-ingested full-text write (`TextOp::FtsIndexDoc` /
//! `FtsDeleteDoc`).
//!
//! The write replaces the document's whole index footprint and stores one
//! frame version. Its pre-image is the footprint before the write
//! (`InvertedIndex::document_image`) and a mark of the stored frame
//! versions. The undo puts the frame versions back to the mark, then
//! re-indexes the footprint, or removes the document when it was not
//! indexed.

use nodedb_types::Surrogate;
use nodedb_types::sync::wire::SyncProvenance;

use crate::data::executor::core_loop::CoreLoop;
use crate::engine::sparse::inverted::{FtsDocImage, SyncedTextMark};
use crate::types::{DatabaseId, TenantId};

use super::{UndoEntry, UndoError};

/// The pre-image of one document's index footprint.
#[derive(zerompk::ToMessagePack, zerompk::FromMessagePack)]
pub(in crate::data::executor) struct FtsDocUndo {
    pub database_id: u64,
    pub tid: u64,
    pub collection: String,
    pub surrogate: Surrogate,
    /// `None` when the document was not indexed before the write.
    pub prior: Option<FtsDocImage>,
    /// The document's stored frame versions before the write. The write
    /// stores one more, and the undo takes it out.
    pub frames: SyncedTextMark,
}

impl FtsDocUndo {
    /// The bytes this pre-image holds, its own size included.
    pub(in crate::data::executor) fn held_bytes(&self) -> usize {
        std::mem::size_of::<Self>()
            + self.collection.len()
            + self.prior.as_ref().map_or(0, FtsDocImage::heap_bytes)
            + self.frames.heap_bytes()
    }
}

impl CoreLoop {
    /// The full-text pre-images of the rows `surrogates` of a vector-primary
    /// collection. Empty when the collection holds no text.
    pub(super) fn capture_vector_rows_text(
        &self,
        database_id: u64,
        tid: u64,
        collection: &str,
        surrogates: &[Surrogate],
    ) -> crate::Result<Vec<FtsDocUndo>> {
        if !self.removal_touches_text(database_id, tid, collection) {
            return Ok(Vec::new());
        }
        surrogates
            .iter()
            .map(|&surrogate| {
                self.capture_fts_doc_image(database_id, tid, collection, surrogate, None)
            })
            .collect()
    }

    /// Put the text pre-images `texts` back.
    pub(super) fn apply_undo_vector_rows_text(
        &mut self,
        entry_index: usize,
        texts: Vec<FtsDocUndo>,
    ) -> Result<(), UndoError> {
        texts
            .into_iter()
            .try_for_each(|text| self.apply_undo_fts_doc(entry_index, text))
    }

    /// The pre-image of one document's stored frames and index footprint.
    fn capture_fts_doc_image(
        &self,
        database_id: u64,
        tid: u64,
        collection: &str,
        surrogate: Surrogate,
        sys_from: Option<i64>,
    ) -> crate::Result<FtsDocUndo> {
        let tenant = TenantId::new(tid);
        Ok(FtsDocUndo {
            database_id,
            tid,
            collection: collection.to_string(),
            surrogate,
            prior: self
                .inverted
                .document_image(database_id, tenant, collection, surrogate)?,
            frames: self.inverted.synced_text_mark(
                database_id,
                tenant,
                collection,
                surrogate,
                sys_from,
            )?,
        })
    }

    /// The undo entries of one full-text write: the document's footprint and
    /// the sync high-water mark its provenance advances. `sys_from` is the
    /// source ordinal a re-issued frame version writes.
    pub(in crate::data::executor) fn capture_fts_doc_undo(
        &self,
        database_id: DatabaseId,
        tid: u64,
        collection: &str,
        surrogate: Surrogate,
        sys_from: Option<i64>,
        provenance: Option<&SyncProvenance>,
    ) -> crate::Result<Vec<UndoEntry>> {
        let image =
            self.capture_fts_doc_image(database_id.as_u64(), tid, collection, surrogate, sys_from)?;
        let mut undo = vec![UndoEntry::FtsDocument(Box::new(image))];
        undo.extend(self.capture_sync_hwm_undo(provenance));
        Ok(undo)
    }

    /// Put the document's stored frame versions and index footprint back.
    pub(super) fn apply_undo_fts_doc(
        &mut self,
        entry_index: usize,
        undo: FtsDocUndo,
    ) -> Result<(), UndoError> {
        self.inverted
            .restore_synced_text_mark(
                undo.database_id,
                TenantId::new(undo.tid),
                &undo.collection,
                undo.surrogate,
                &undo.frames,
            )
            .map_err(|e| {
                UndoError::failed(
                    entry_index,
                    format!(
                        "restoring the stored frame text of {} in '{}'",
                        undo.surrogate.as_u32(),
                        undo.collection
                    ),
                    e,
                )
            })?;
        self.inverted
            .restore_document_image(
                undo.database_id,
                TenantId::new(undo.tid),
                &undo.collection,
                undo.surrogate,
                undo.prior.as_ref(),
            )
            .map_err(|e| {
                UndoError::failed(
                    entry_index,
                    format!(
                        "restoring the full-text footprint of {} in '{}'",
                        undo.surrogate.as_u32(),
                        undo.collection
                    ),
                    e,
                )
            })
    }
}
