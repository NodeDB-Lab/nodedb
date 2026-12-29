// SPDX-License-Identifier: BUSL-1.1

//! The full-text index entries of a vector-primary row, kept in step with its
//! sidecar.

use nodedb_types::Surrogate;

use crate::bridge::envelope::ErrorCode;
use crate::data::executor::core_loop::CoreLoop;

impl CoreLoop {
    /// Re-index `surrogate`'s declared full-text fields from its tagged
    /// `sidecar` bytes at `sys_from`. No-op when the collection declares no
    /// text fields.
    pub(in crate::data::executor) fn sync_vector_direct_fts(
        &self,
        database_id: u64,
        tid: u64,
        collection: &str,
        surrogate: Surrogate,
        sidecar: &[u8],
        sys_from: i64,
    ) -> Result<(), ErrorCode> {
        let text_fields = self.declared_text_fields(database_id, tid, collection);
        if text_fields.is_empty() {
            return Ok(());
        }
        crate::fail_point_err!(
            self.fail_scope,
            "vector_direct::text_write",
            |detail: String| ErrorCode::Internal { detail }
        );
        let normalized = crate::data::executor::scan_normalize::sparse_body_to_msgpack(
            sidecar,
            crate::data::executor::sparse_body_format::SparseBodyFormatRef::VectorSidecar,
        )
        .map_err(ErrorCode::from)?;
        let doc = crate::data::executor::response_codec::decode_body_plain_json(&normalized)
            .map_err(ErrorCode::from)?;
        let text = crate::data::executor::fts_text::extract_fts_fields(&doc, text_fields);
        self.inverted
            .index_document_at(
                database_id,
                crate::types::TenantId::new(tid),
                collection,
                surrogate,
                &text,
                sys_from,
            )
            .map_err(ErrorCode::from)
    }

    /// Remove the text of `surrogate`'s ended row at `sys_from`. No-op when
    /// the collection declares no text fields.
    pub(in crate::data::executor) fn remove_vector_direct_fts(
        &self,
        database_id: u64,
        tid: u64,
        collection: &str,
        surrogate: Surrogate,
        sys_from: i64,
    ) -> Result<(), ErrorCode> {
        if self
            .declared_text_fields(database_id, tid, collection)
            .is_empty()
        {
            return Ok(());
        }
        self.inverted
            .remove_document_at(
                database_id,
                crate::types::TenantId::new(tid),
                collection,
                surrogate,
                sys_from,
            )
            .map_err(ErrorCode::from)
    }
}
