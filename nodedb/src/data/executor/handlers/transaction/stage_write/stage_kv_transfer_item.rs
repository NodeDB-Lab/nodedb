// SPDX-License-Identifier: BUSL-1.1

//! Statement-time staging of `TransferItem`, the atomic cross-collection
//! move of one row: a tombstone at the source and a put at the destination,
//! which takes the source row's absolute expiry.

use nodedb_physical::physical_plan::DeclaredColumn;
use nodedb_types::Surrogate;

use super::stage_kv_transfer::StageKvTxn;
use crate::bridge::envelope::{ErrorCode, Response};
use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::handlers::kv::declared_body::fit_kv_image;
use crate::data::executor::response_codec;

/// The per-statement inputs of a staged cross-collection item move. The two
/// write predicates stay separate because the two collections carry
/// independent policies.
pub(super) struct StageTransferItem<'a> {
    pub source_collection: &'a str,
    pub dest_collection: &'a str,
    pub item_key: &'a [u8],
    pub dest_key: &'a [u8],
    pub dest_surrogate: Surrogate,
    pub source_rls_write_check: &'a nodedb_types::RlsWriteCheck,
    pub dest_rls_write_check: &'a nodedb_types::RlsWriteCheck,
    /// The destination's declared columns the plan carries.
    pub declared: &'a [DeclaredColumn],
}

impl CoreLoop {
    // ── TransferItem: cross-collection tombstone + put ──────────────────

    pub(super) fn stage_kv_transfer_item(
        &mut self,
        cx: &StageKvTxn<'_>,
        params: StageTransferItem<'_>,
    ) -> Response {
        let StageTransferItem {
            source_collection,
            dest_collection,
            item_key,
            dest_key,
            dest_surrogate,
            source_rls_write_check,
            dest_rls_write_check,
            declared,
        } = params;
        let task = cx.task;
        let source_ctx = match self.kv_stage_ctx_resolved(
            task,
            cx.tid,
            cx.txn_id,
            source_collection,
            item_key,
            None,
        ) {
            Ok(ctx) => ctx,
            Err(e) => return self.response_error(task, e),
        };
        let item_bytes = match self.resolve_kv_current(&source_ctx, item_key) {
            Ok(Some(bytes)) => bytes,
            Ok(None) => return self.response_error(task, ErrorCode::NotFound),
            Err(e) => return self.response_error(task, e),
        };
        // The moved row keeps the source row's absolute expiry, read before
        // the source is tombstoned.
        let expire_at_ms = match self.stage_kv_expiry_of(&source_ctx, item_key) {
            Ok(at) => at,
            Err(e) => return self.response_error(task, e),
        };
        let mut dest_ctx = match self.kv_stage_ctx_resolved(
            task,
            cx.tid,
            cx.txn_id,
            dest_collection,
            dest_key,
            Some(dest_surrogate),
        ) {
            Ok(ctx) => ctx,
            Err(e) => return self.response_error(task, e),
        };
        if let Err(e) = self.disambiguate_dest_kv_ctx(
            &source_ctx,
            item_key,
            &mut dest_ctx,
            dest_key,
            dest_surrogate,
        ) {
            return self.response_error(task, e);
        }
        // The row arriving at the destination meets the destination's
        // declared numeric columns.
        let fitted = match fit_kv_image(&item_bytes, declared) {
            Ok(fitted) => fitted,
            Err(e) => return self.response_error(task, e),
        };

        // The row leaving the source and the row arriving at the destination
        // are two images to two independent policies. Both are decided before
        // the source is tombstoned, so a rejected move never removes the row
        // it could not deliver.
        if let Err(e) = self.stage_admit_kv_image(&source_ctx, &item_bytes, source_rls_write_check)
        {
            return self.response_error(task, e);
        }
        let dest_bytes = fitted.unwrap_or(item_bytes);
        if let Err(e) = self.stage_admit_kv_image(&dest_ctx, &dest_bytes, dest_rls_write_check) {
            return self.response_error(task, e);
        }
        // So is the row the move replaces.
        if let Err(e) = self.stage_admit_kv_current(&dest_ctx, dest_key, dest_rls_write_check) {
            return self.response_error(task, e);
        }
        if let Err(e) = self.check_kv_constraints(
            dest_ctx.database_id,
            cx.tid,
            dest_collection,
            &dest_bytes,
            dest_key,
        ) {
            return self.response_error(task, e);
        }
        // The arriving row is held to the row limit before the source row is
        // tombstoned.
        if let Err(e) =
            crate::engine::kv::KvRowTooLarge::check(dest_ctx.collection, dest_key, &dest_bytes)
        {
            return self.response_error(task, e);
        }

        if let Err(e) = self.stage_tombstone_clearing_ttl(&source_ctx) {
            return self.response_error(task, e);
        }

        if let Err(e) = self
            .stage_kv_absolute_expiry(&dest_ctx, expire_at_ms)
            .and_then(|()| self.stage_put(&dest_ctx, dest_bytes))
        {
            return self.response_error(task, e);
        }

        let item_str = String::from_utf8_lossy(item_key);
        let dest_str = String::from_utf8_lossy(dest_key);
        match response_codec::encode_json_as_msgpack(&serde_json::json!({
            "item_key": item_str,
            "dest_key": dest_str,
            "source_collection": source_collection,
            "dest_collection": dest_collection,
        })) {
            Ok(payload) => self.response_with_payload(task, payload),
            Err(e) => self.response_error(task, e),
        }
    }
}
