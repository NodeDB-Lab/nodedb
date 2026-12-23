// SPDX-License-Identifier: BUSL-1.1

//! The helpers the staging paths share: overlay primary-key state, the write
//! policy gate, the staged put and the count reply.

use super::constraint::OverlayPk;
use super::context::StageCtx;
use crate::bridge::envelope::Response;
use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::handlers::transaction::overlay::Staged;
use crate::data::executor::response_codec;
use crate::data::executor::task::ExecutionTask;

impl CoreLoop {
    pub(super) fn stage_overlay_pk(&self, ctx: &StageCtx<'_>) -> crate::Result<OverlayPk> {
        let staged = match self.txn_overlays.get(&ctx.txn_id) {
            Some(o) => o.get(&ctx.coll_key, ctx.surrogate.0)?,
            None => None,
        };
        Ok(match staged.as_deref() {
            Some(Staged::Put(_)) => OverlayPk::Present,
            Some(Staged::Tombstone) => OverlayPk::Absent,
            None if !self.stage_base_visible(ctx.txn_id, &ctx.coll_key) => OverlayPk::Absent,
            None => OverlayPk::Unstaged,
        })
    }

    /// Decide one staged row body against the compiled RLS write policy.
    /// Staging must decide here since commit install writes the overlay's
    /// bodies as-is. `body` is the stored form, so decode must resolve the
    /// collection's storage mode — reading a strict Binary Tuple as
    /// MessagePack would yield a columnless document.
    pub(in crate::data::executor) fn stage_admit_write(
        &self,
        rls_write_check: &nodedb_types::RlsWriteCheck,
        body: &[u8],
        identity: &crate::engine::document::store::RowIdentity,
        database_id: u64,
        tid: u64,
        collection: &str,
    ) -> crate::Result<()> {
        if matches!(
            rls_write_check.decision(),
            nodedb_types::WriteGateDecision::AdmitAll
        ) {
            return Ok(());
        }
        let schema = self.resolve_strict_schema(database_id, tid, collection);
        crate::data::executor::handlers::rls_write_gate::admit_stored_row(
            rls_write_check,
            crate::data::executor::handlers::rls_write_gate::GatedRow {
                body,
                identity,
                strict_schema: schema.as_ref(),
                identity_column: &self.identity_column(database_id, tid, collection),
            },
            tid,
            collection,
            &self.crs_context(),
        )
    }

    /// Decide one staged KV row body against the compiled RLS write policy.
    /// KV values are always MessagePack/raw bytes, never Binary Tuple, even when
    /// the collection has a declared strict schema for its named primary key.
    pub(in crate::data::executor) fn stage_admit_kv_write(
        &self,
        rls_write_check: &nodedb_types::RlsWriteCheck,
        body: &[u8],
        identity: &crate::engine::document::store::RowIdentity,
        database_id: u64,
        tid: u64,
        collection: &str,
    ) -> crate::Result<()> {
        if matches!(
            rls_write_check.decision(),
            nodedb_types::WriteGateDecision::AdmitAll
        ) {
            return Ok(());
        }
        crate::data::executor::handlers::rls_write_gate::admit_stored_row(
            rls_write_check,
            crate::data::executor::handlers::rls_write_gate::GatedRow {
                body,
                identity,
                strict_schema: None,
                identity_column: &self.identity_column(database_id, tid, collection),
            },
            tid,
            collection,
            &self.crs_context(),
        )
    }

    /// Stage a put. Past `[tuning.query] max_txn_overlay_bytes` of hot
    /// entries the overlay spills to the transaction's spill directory.
    pub(super) fn stage_put(&mut self, ctx: &StageCtx<'_>, body: Vec<u8>) -> crate::Result<()> {
        let overlay = self.txn_overlay_mut(ctx.txn_id);
        match ctx.wal_surrogate {
            Some(wal) => overlay.insert_put_with_wal_surrogate(
                ctx.coll_key.clone(),
                ctx.surrogate.0,
                &ctx.document_id,
                body,
                wal.0,
            ),
            None => overlay.insert_put(
                ctx.coll_key.clone(),
                ctx.surrogate.0,
                &ctx.document_id,
                body,
            ),
        }
    }

    pub(super) fn stage_count_response(&self, task: &ExecutionTask, affected: usize) -> Response {
        match response_codec::encode_count("affected", affected) {
            Ok(payload) => self.response_with_payload(task, payload),
            Err(e) => self.response_error(task, e),
        }
    }
}
