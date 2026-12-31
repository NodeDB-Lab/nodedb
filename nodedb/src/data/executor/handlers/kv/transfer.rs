// SPDX-License-Identifier: BUSL-1.1

//! Atomic transfer handlers: Transfer (fungible) and TransferItem (non-fungible).
//!
//! These execute entirely within a single TPC core pass — no TOCTOU race.
//! Read + validate + write happens atomically because the TPC core is
//! single-threaded and owns all keys in its hash table.

use tracing::debug;

use super::declared_body::fit_kv_image;
use super::search_index::KvSearchTarget;
use super::transfer_compute::{TransferError, compute_transfer};
use crate::bridge::envelope::{ErrorCode, Response};
use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::core_loop::newest_ordinals::collection_vshard;
use crate::data::executor::response_codec;
use crate::data::executor::task::ExecutionTask;

/// Parameters for an atomic fungible transfer.
pub(in crate::data::executor) struct TransferParams<'a> {
    pub did: u64,
    pub tid: u64,
    pub collection: &'a str,
    pub source_key: &'a [u8],
    pub dest_key: &'a [u8],
    pub field: &'a str,
    /// The amount, typed by the field it moves.
    pub amount: nodedb_physical::physical_plan::TransferAmount,
    /// Cross-engine surrogate of the debit (source) row.
    pub debit_surrogate: nodedb_types::Surrogate,
    /// Cross-engine surrogate of the credit (dest) row.
    pub credit_surrogate: nodedb_types::Surrogate,
    /// Compiled row-level-security WRITE predicate for the collection both
    /// rows live in.
    pub rls_write_check: &'a nodedb_types::RlsWriteCheck,
    /// The declared columns the plan carries. Both written rows re-type
    /// under them.
    pub declared: &'a [nodedb_physical::physical_plan::DeclaredColumn],
}

/// Parameters for an atomic non-fungible item transfer.
pub(in crate::data::executor) struct TransferItemParams<'a> {
    pub did: u64,
    pub tid: u64,
    pub source_collection: &'a str,
    pub dest_collection: &'a str,
    pub item_key: &'a [u8],
    pub dest_key: &'a [u8],
    /// Cross-engine surrogate of the moved row at its destination.
    pub surrogate: nodedb_types::Surrogate,
    /// Compiled row-level-security WRITE predicate of the SOURCE collection,
    /// decided against the row being removed from it.
    pub source_rls_write_check: &'a nodedb_types::RlsWriteCheck,
    /// Compiled row-level-security WRITE predicate of the DESTINATION
    /// collection, decided against the same bytes being inserted there. The
    /// two collections carry independent policies, so the two checks stay
    /// separate.
    pub dest_rls_write_check: &'a nodedb_types::RlsWriteCheck,
    /// The destination's declared columns the plan carries. The moved row
    /// re-types under them.
    pub declared: &'a [nodedb_physical::physical_plan::DeclaredColumn],
}

impl CoreLoop {
    /// Atomic fungible transfer: source.field -= amount, dest.field += amount.
    ///
    /// Entire read-validate-write is one Data Plane pass. No TOCTOU.
    pub(in crate::data::executor) fn execute_kv_transfer(
        &mut self,
        task: &ExecutionTask,
        params: TransferParams<'_>,
    ) -> Response {
        let TransferParams {
            did,
            tid,
            collection,
            source_key,
            dest_key,
            field,
            amount,
            debit_surrogate,
            credit_surrogate,
            rls_write_check,
            declared,
        } = params;
        debug!(core = self.core_id, %collection, %field, %amount, "kv transfer");

        if self.kv_engine.is_over_budget() {
            return self.response_error(
                task,
                crate::data::executor::handlers::kv::over_budget_refusal(),
            );
        }

        let now_ms = self.kv_ttl_now_ms(task);

        // Step 1: Read both values atomically (same core, no interleaving).
        let source_val = self.kv_engine.get(did, tid, collection, source_key, now_ms);
        let dest_val = self.kv_engine.get(did, tid, collection, dest_key, now_ms);

        let Some(source_bytes) = source_val else {
            return self.response_error(task, ErrorCode::NotFound);
        };

        // Each row keeps its own live expiry. A destination with no live row
        // gets none.
        let source_expiry = self
            .kv_engine
            .stored_expiry_ms(did, tid, collection, source_key);
        let dest_expiry = dest_val.as_ref().map_or(0, |_| {
            self.kv_engine
                .stored_expiry_ms(did, tid, collection, dest_key)
        });

        // Step 2 + 3: validate + compute new values via the pure computation
        // shared with the in-transaction staging handler
        // (`stage_kv_transfer.rs`), so a staged pair of writes and their
        // COMMIT-time durable replay never diverge.
        let dest_bytes = dest_val.unwrap_or_default();
        let dest_ref = if dest_bytes.is_empty() {
            None
        } else {
            Some(dest_bytes.as_slice())
        };
        // Check existing pre-images BEFORE `compute_transfer` so unauthorized
        // callers cannot distinguish TypeMismatch / InsufficientBalance from an
        // authorization refusal.
        for (key, body) in [
            (source_key, Some(source_bytes.as_slice())),
            (dest_key, dest_ref),
        ] {
            if let Some(bytes) = body
                && let Err(e) =
                    self.admit_kv_image(rls_write_check, bytes, key, did, tid, collection)
            {
                return self.response_error(task, e);
            }
        }
        let computed = match compute_transfer(&source_bytes, dest_ref, field, amount, declared) {
            Ok(c) => c,
            Err(TransferError::Declared(e)) => return self.response_error(task, e),
            Err(TransferError::TypeMismatch(detail)) => {
                return self.response_error(
                    task,
                    ErrorCode::TypeMismatch {
                        collection: collection.to_string(),
                        detail,
                    },
                );
            }
            Err(TransferError::InsufficientBalance { have, need }) => {
                return self.response_error(
                    task,
                    ErrorCode::InsufficientBalance {
                        collection: collection.to_string(),
                        detail: format!("source has {have}, need {need}"),
                    },
                );
            }
        };
        let new_source = computed.new_source;
        let new_dest = computed.new_dest;
        let moved = computed.amount;
        let source_balance_after = computed.source_balance_after;
        let dest_balance_after = computed.dest_balance_after;

        // Check both post-images before either row is persisted.
        for (key, bytes) in [
            (source_key, new_source.as_slice()),
            (dest_key, new_dest.as_slice()),
        ] {
            if let Err(e) = self.admit_kv_image(rls_write_check, bytes, key, did, tid, collection) {
                return self.response_error(task, e);
            }
        }
        for (k, v) in [(source_key, &new_source), (dest_key, &new_dest)] {
            if let Err(e) = self.check_kv_constraints(did, tid, collection, v, k) {
                return self.response_error(task, e);
            }
        }

        // Both rows are bound and within the row limit before either is
        // written, so a transfer cannot half-apply.
        for (key, value, surrogate) in [
            (source_key, new_source.as_slice(), debit_surrogate),
            (dest_key, new_dest.as_slice(), credit_surrogate),
        ] {
            if let Err(e) =
                crate::engine::kv::KvWriteRefusal::check(collection, key, value, surrogate)
            {
                return self.response_error(task, e);
            }
        }

        // Each written key is noted under the collection's vShard. A name with
        // no vShard is refused before either row is written.
        if let Err(e) = collection_vshard(crate::types::DatabaseId::new(did), collection) {
            return self.response_error(task, e);
        }

        // Step 4: Write both atomically (deterministic order for consistency).
        // Write lower key first to match the documented lock ordering.
        let debit = (
            source_key,
            new_source.as_slice(),
            debit_surrogate,
            source_expiry,
        );
        let credit = (dest_key, new_dest.as_slice(), credit_surrogate, dest_expiry);
        let ordered = if source_key <= dest_key {
            [debit, credit]
        } else {
            [credit, debit]
        };
        let search_target = KvSearchTarget::new(did, tid, collection);
        let needs_search = self.kv_needs_search_index(did, tid, collection);
        let mut undo = Vec::new();
        for (key, value, surrogate, expire_at_ms) in ordered {
            let prior_entry = self.kv_put_undo_entry(search_target, key);
            let params = crate::engine::kv::KvPutParams {
                database_id: did,
                tenant_id: tid,
                collection,
                key,
                value,
                ttl_ms: 0,
                now_ms,
                surrogate,
            };
            if let Err(e) = self
                .kv_engine
                .put_with_absolute_expiry(params, expire_at_ms)
            {
                return self.rollback_kv_error(task, did, tid, undo, e.into());
            }
            undo.push(prior_entry);
            if needs_search
                && let Err(e) = self.sync_kv_key_search(search_target, key, Some(&mut undo))
            {
                return self.rollback_kv_error(task, did, tid, undo, e);
            }
        }
        // Commit validation compares a reader's snapshot with these notes.
        for key in [source_key, dest_key] {
            if let Err(e) = self.note_kv_write(task, did, tid, collection, key) {
                return self.rollback_kv_error(task, did, tid, undo, e);
            }
        }

        if let Some(ref m) = self.metrics {
            m.record_kv_put();
            m.record_kv_put();
        }

        // Emit CDC events.
        self.emit_kv_write_event(
            task,
            collection,
            crate::event::WriteOp::Update,
            source_key,
            Some(&new_source),
            Some(&source_bytes),
        );
        self.emit_kv_write_event(
            task,
            collection,
            crate::event::WriteOp::Update,
            dest_key,
            Some(&new_dest),
            if dest_bytes.is_empty() {
                None
            } else {
                Some(&dest_bytes)
            },
        );

        let src_str = String::from_utf8_lossy(source_key);
        let dst_str = String::from_utf8_lossy(dest_key);
        match response_codec::encode_json_as_msgpack(&serde_json::json!({
            "source_key": src_str,
            "dest_key": dst_str,
            "field": field,
            "amount": moved.to_json(),
            "source_balance": source_balance_after.to_json(),
            "dest_balance": dest_balance_after.to_json(),
        })) {
            Ok(payload) => self.response_with_payload(task, payload),
            Err(e) => self.response_error(task, ErrorCode::from(e)),
        }
    }

    /// Atomic non-fungible item transfer: verify + delete + insert in one pass.
    pub(in crate::data::executor) fn execute_kv_transfer_item(
        &mut self,
        task: &ExecutionTask,
        params: TransferItemParams<'_>,
    ) -> Response {
        let TransferItemParams {
            did,
            tid,
            source_collection,
            dest_collection,
            item_key,
            dest_key,
            surrogate,
            source_rls_write_check,
            dest_rls_write_check,
            declared,
        } = params;
        debug!(core = self.core_id, %source_collection, %dest_collection, "kv transfer item");

        if self.kv_engine.is_over_budget() {
            return self.response_error(
                task,
                crate::data::executor::handlers::kv::over_budget_refusal(),
            );
        }

        let now_ms = self.kv_ttl_now_ms(task);

        // Step 1: Verify source owns the item.
        let Some(item_data) = self
            .kv_engine
            .get(did, tid, source_collection, item_key, now_ms)
        else {
            return self.response_error(task, ErrorCode::NotFound);
        };
        // The moved row keeps the source row's absolute expiry.
        let expire_at_ms = self
            .kv_engine
            .stored_expiry_ms(did, tid, source_collection, item_key);

        // The row arriving at the destination meets the destination's
        // declared numeric columns, decided before either half runs.
        let fitted = match fit_kv_image(&item_data, declared) {
            Ok(fitted) => fitted,
            Err(e) => return self.response_error(task, e),
        };
        let dest_data: &[u8] = fitted.as_deref().unwrap_or(&item_data);

        // The row leaving the source and the row arriving at the destination
        // are two images to two different policies. Both are decided before
        // either half runs, so a move a policy rejects cannot delete from the
        // source and then fail to insert at the dest.
        if let Err(e) = self.admit_kv_image(
            source_rls_write_check,
            &item_data,
            item_key,
            did,
            tid,
            source_collection,
        ) {
            return self.response_error(task, e);
        }
        if let Err(e) = self.admit_kv_image(
            dest_rls_write_check,
            dest_data,
            dest_key,
            did,
            tid,
            dest_collection,
        ) {
            return self.response_error(task, e);
        }
        // The row the move replaces is decided against the destination's
        // policy too.
        if let Some(prior) = self
            .kv_engine
            .get(did, tid, dest_collection, dest_key, now_ms)
            && let Err(e) = self.admit_kv_image(
                dest_rls_write_check,
                &prior,
                dest_key,
                did,
                tid,
                dest_collection,
            )
        {
            return self.response_error(task, e);
        }
        if let Err(e) = self.check_kv_constraints(did, tid, dest_collection, dest_data, dest_key) {
            return self.response_error(task, e);
        }

        // The moved row is bound and within the row limit before the source
        // row is deleted, so a move cannot delete and then fail to insert.
        if let Err(e) = crate::engine::kv::KvWriteRefusal::check(
            dest_collection,
            dest_key,
            dest_data,
            surrogate,
        ) {
            return self.response_error(task, e);
        }
        if let Err(e) = self
            .kv_engine
            .check_collection_identity(did, tid, dest_collection)
        {
            return self.response_error(task, e);
        }

        // Both keys are noted under their collection's vShard. A name with no
        // vShard is refused before the move.
        for collection in [source_collection, dest_collection] {
            if let Err(e) = collection_vshard(crate::types::DatabaseId::new(did), collection) {
                return self.response_error(task, e);
            }
        }

        // Step 2: Delete from source, insert at dest — atomic (single core).
        let src_target = KvSearchTarget::new(did, tid, source_collection);
        let dst_target = KvSearchTarget::new(did, tid, dest_collection);
        let src_surrogate = self.kv_key_surrogate_for_search(src_target, item_key);
        let src_prior = self.kv_delete_search_undo(src_target, item_key);
        let mut undo = Vec::new();
        self.kv_engine
            .delete(did, tid, source_collection, &[item_key.to_vec()], now_ms);
        if let Some(entry) = src_prior {
            undo.push(entry);
        }
        if let Some(s) = src_surrogate {
            let sys_to = self.bitemporal_ordinal();
            if let Err(e) = self.remove_kv_row_search(src_target, s, sys_to, Some(&mut undo)) {
                return self.rollback_kv_error(task, did, tid, undo, e);
            }
        }
        let dst_prior = self.kv_put_undo_entry(dst_target, dest_key);
        let params = crate::engine::kv::KvPutParams {
            database_id: did,
            tenant_id: tid,
            collection: dest_collection,
            key: dest_key,
            value: dest_data,
            ttl_ms: 0,
            now_ms,
            surrogate,
        };
        if let Err(e) = self
            .kv_engine
            .put_with_absolute_expiry(params, expire_at_ms)
        {
            return self.rollback_kv_error(task, did, tid, undo, e.into());
        }
        undo.push(dst_prior);
        if let Err(e) = self.sync_kv_key_search(dst_target, dest_key, Some(&mut undo)) {
            return self.rollback_kv_error(task, did, tid, undo, e);
        }
        for (collection, key) in [(source_collection, item_key), (dest_collection, dest_key)] {
            if let Err(e) = self.note_kv_write(task, did, tid, collection, key) {
                return self.rollback_kv_error(task, did, tid, undo, e);
            }
        }

        if let Some(ref m) = self.metrics {
            m.record_kv_delete();
            m.record_kv_put();
        }

        // Emit CDC events.
        let item_str = String::from_utf8_lossy(item_key);
        let dest_str = String::from_utf8_lossy(dest_key);
        self.emit_kv_write_event(
            task,
            source_collection,
            crate::event::WriteOp::Delete,
            item_key,
            None,
            Some(&item_data),
        );
        self.emit_kv_write_event(
            task,
            dest_collection,
            crate::event::WriteOp::Insert,
            dest_key,
            Some(dest_data),
            None,
        );

        match response_codec::encode_json_as_msgpack(&serde_json::json!({
            "item_key": item_str,
            "dest_key": dest_str,
            "source_collection": source_collection,
            "dest_collection": dest_collection,
        })) {
            Ok(payload) => self.response_with_payload(task, payload),
            Err(e) => self.response_error(task, ErrorCode::from(e)),
        }
    }
}

#[cfg(test)]
#[path = "transfer_tests.rs"]
mod tests;
