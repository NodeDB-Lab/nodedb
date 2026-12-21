// SPDX-License-Identifier: BUSL-1.1

//! Full-text re-indexing for a rolled-back document DELETE.
//!
//! The forward delete cascade removes a document's inverted-index postings
//! unconditionally (both plain and bitemporal collections). A transactional
//! rollback restores the document body into the primary store, so it must also
//! recompute and re-insert the FTS postings — otherwise the row comes back
//! restored-but-unsearchable. `nodedb_fts::analyze` is deterministic, so the
//! recomputed text (extracted via the same [`extract_fts_fields`] helper the
//! forward PUT path uses) reproduces byte-identical postings in every index.

use tracing::error;

use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::fts_text::extract_fts_fields;

use super::UndoError;
use super::document::UndoDocumentContext;

impl CoreLoop {
    /// Restore a deleted document's text during DELETE rollback: the text
    /// version the delete ended at `delete_ordinal` is live again. A delete
    /// that kept no history re-indexes the restored body instead
    /// ([`Self::reindex_restored_document_fts`]).
    pub(super) fn restore_deleted_document_fts(
        &self,
        ctx: UndoDocumentContext<'_>,
        surrogate: nodedb_types::Surrogate,
        old_value: &[u8],
        delete_ordinal: i64,
    ) -> Result<(), UndoError> {
        // A collection with no declared text field and no open rebuild
        // holds no text to restore.
        if !self.removal_touches_text(ctx.database_id, ctx.tid, ctx.collection) {
            return Ok(());
        }
        let restored = self
            .inverted
            .undo_text_version(
                ctx.database_id,
                crate::types::TenantId::new(ctx.tid),
                ctx.collection,
                surrogate,
                delete_ordinal,
            )
            .map_err(|e| {
                let err = UndoError::failed(
                    ctx.entry_index,
                    format!(
                        "fts version restore on {}/{}",
                        ctx.collection, ctx.document_id
                    ),
                    e,
                );
                error!(
                    core = self.core_id,
                    entry_index = ctx.entry_index,
                    collection = %ctx.collection,
                    error = %err,
                    "transaction undo: FTS version restore failed; shard state unknown"
                );
                err
            })?;
        if restored {
            return Ok(());
        }
        self.reindex_restored_document_fts(ctx, surrogate, old_value)
    }

    /// Re-index a restored document's text into the inverted index during
    /// DELETE rollback. Decodes the restored body through the storage-mode-aware
    /// helper (strict → Binary Tuple, schemaless → MessagePack) so both modes
    /// recompute their real text. Returns an [`UndoError`] on failure, so a
    /// partial FTS restore escalates to `RollbackFailed`.
    pub(super) fn reindex_restored_document_fts(
        &self,
        ctx: UndoDocumentContext<'_>,
        surrogate: nodedb_types::Surrogate,
        old_value: &[u8],
    ) -> Result<(), UndoError> {
        let UndoDocumentContext {
            database_id,
            tid,
            entry_index,
            collection,
            document_id,
        } = ctx;
        let Some(config) = self.doc_config(database_id, tid, collection) else {
            // No config → cannot decode a strict tuple and no index paths to
            // reconstruct; the forward cascade could not have indexed text it
            // could not decode either, so there is nothing to restore.
            return Ok(());
        };
        // A rollback that cannot read the body it is restoring cannot rebuild
        // the row's FTS postings, so the restored row would be permanently
        // unsearchable. That is a failed rollback, not a no-op.
        let doc = self
            .decode_stored_document(config, old_value)
            .map_err(|e| {
                UndoError::failed(
                    entry_index,
                    format!("decoding the restored body of {collection}/{document_id}"),
                    e,
                )
            })?;
        // The restored row indexes exactly the declared fields, as the
        // forward PUT did. No declared field means no text to restore.
        let text = extract_fts_fields(&doc, config.text_fields.indexed());
        if text.is_empty() {
            return Ok(());
        }
        self.inverted
            .index_document(
                database_id,
                crate::types::TenantId::new(tid),
                collection,
                surrogate,
                &text,
            )
            .map_err(|e| {
                let err = UndoError::failed(
                    entry_index,
                    format!("fts re-index on {collection}/{document_id}"),
                    e,
                );
                error!(
                    core = self.core_id,
                    entry_index,
                    collection = %collection,
                    document_id = %document_id,
                    error = %err,
                    "transaction undo: FTS re-index failed; shard state unknown"
                );
                err
            })
    }
}

/// FTS rollback coverage for a STRICT (Binary Tuple) collection — the
/// first-time strict FTS-undo code path.
///
/// A rolled-back transactional DELETE must re-index the restored strict body
/// (decoded via the schema-aware `decode_stored_document`) so the document is
/// searchable again; a rolled-back PUT must remove the postings it wrote.
#[cfg(test)]
#[path = "document_fts_tests.rs"]
mod tests;
