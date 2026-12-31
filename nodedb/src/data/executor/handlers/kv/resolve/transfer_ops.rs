// SPDX-License-Identifier: BUSL-1.1

//! Resolvers for the two atomic transfers: `Transfer` (fungible balance move)
//! and `TransferItem` (non-fungible row move between two collections). Both
//! decide every governing policy before producing a single mutation — a
//! transfer is one write, so a rejection on either side resolves neither half.

use nodedb_physical::physical_plan::KvResolveOutcome;
use nodedb_types::DatabaseId;

use super::context::{ResolveResult, ResolvedPut, delete_mutation, put_mutation};
use crate::bridge::envelope::ErrorCode;
use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::handlers::kv::declared_body::fit_kv_image;
use crate::data::executor::handlers::kv::transfer::{TransferItemParams, TransferParams};
use crate::data::executor::handlers::kv::transfer_compute::{TransferError, compute_transfer};
use crate::data::executor::response_codec;

impl CoreLoop {
    /// Resolve an atomic fungible `Transfer`.
    ///
    /// The two puts are emitted in ascending key order, the lock ordering
    /// `execute_kv_transfer` documents and follows.
    pub(in crate::data::executor::handlers::kv) fn resolve_kv_transfer(
        &self,
        params: TransferParams<'_>,
    ) -> ResolveResult {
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
        if self.kv_engine.is_over_budget() {
            return Err(crate::data::executor::handlers::kv::over_budget_refusal());
        }

        let now_ms = self.kv_read_now_ms();
        let Some(source_bytes) = self.kv_resolve_read(did, tid, collection, source_key, now_ms)
        else {
            return Err(ErrorCode::NotFound);
        };
        let dest_bytes = self.kv_resolve_read(did, tid, collection, dest_key, now_ms);
        let dest_ref = dest_bytes.as_deref().filter(|b| !b.is_empty());

        // Check existing pre-images BEFORE `compute_transfer` so unauthorized
        // callers cannot distinguish TypeMismatch / InsufficientBalance from an
        // authorization refusal.
        self.admit_kv_image(
            rls_write_check,
            &source_bytes,
            source_key,
            did,
            tid,
            collection,
        )?;
        if let Some(existing_dest) = dest_ref {
            self.admit_kv_image(
                rls_write_check,
                existing_dest,
                dest_key,
                did,
                tid,
                collection,
            )?;
        }

        let computed = compute_transfer(&source_bytes, dest_ref, field, amount, declared).map_err(
            |e| match e {
                TransferError::Declared(error) => ErrorCode::from(error),
                TransferError::TypeMismatch(detail) => ErrorCode::TypeMismatch {
                    collection: collection.to_string(),
                    detail,
                },
                TransferError::InsufficientBalance { have, need } => {
                    ErrorCode::InsufficientBalance {
                        collection: collection.to_string(),
                        detail: format!("source has {have}, need {need}"),
                    }
                }
            },
        )?;

        self.admit_kv_image(
            rls_write_check,
            &computed.new_source,
            source_key,
            did,
            tid,
            collection,
        )?;
        self.admit_kv_image(
            rls_write_check,
            &computed.new_dest,
            dest_key,
            did,
            tid,
            collection,
        )?;
        self.check_kv_constraints(did, tid, collection, &computed.new_source, source_key)?;
        self.check_kv_constraints(did, tid, collection, &computed.new_dest, dest_key)?;

        // Each row keeps its own live expiry, and either one changing before
        // the apply is drift. A destination with no live row gets none.
        let source_expiry = self
            .kv_engine
            .stored_expiry_ms(did, tid, collection, source_key);
        let dest_expiry = dest_bytes.as_ref().map(|_| {
            self.kv_engine
                .stored_expiry_ms(did, tid, collection, dest_key)
        });
        let debit = put_mutation(
            DatabaseId::new(did),
            ResolvedPut {
                collection,
                key: source_key,
                value: computed.new_source,
                ttl_ms: u64::from(source_expiry > 0),
                expire_at_ms: source_expiry,
                surrogate: debit_surrogate,
                precondition: Some(source_bytes),
            },
        )?
        .expecting_expiry(Some(source_expiry));
        let credit_expiry = dest_expiry.unwrap_or(0);
        let credit = put_mutation(
            DatabaseId::new(did),
            ResolvedPut {
                collection,
                key: dest_key,
                value: computed.new_dest,
                ttl_ms: u64::from(credit_expiry > 0),
                expire_at_ms: credit_expiry,
                surrogate: credit_surrogate,
                precondition: dest_bytes,
            },
        )?
        .expecting_expiry(dest_expiry);
        let mutations = if source_key <= dest_key {
            vec![debit, credit]
        } else {
            vec![credit, debit]
        };

        let response_payload = response_codec::encode_json_as_msgpack(&serde_json::json!({
            "source_key": String::from_utf8_lossy(source_key),
            "dest_key": String::from_utf8_lossy(dest_key),
            "field": field,
            "amount": computed.amount.to_json(),
            "source_balance": computed.source_balance_after.to_json(),
            "dest_balance": computed.dest_balance_after.to_json(),
        }))?;
        Ok(KvResolveOutcome {
            mutations,
            response_payload,
        })
    }

    /// Resolve an atomic non-fungible `TransferItem`. The row leaving the
    /// source and the row arriving at the destination are two different
    /// images governed by two independent collections — both decided here.
    pub(super) fn resolve_kv_transfer_item(&self, params: TransferItemParams<'_>) -> ResolveResult {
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
        if self.kv_engine.is_over_budget() {
            return Err(crate::data::executor::handlers::kv::over_budget_refusal());
        }
        if let Err(e) = self
            .kv_engine
            .check_collection_identity(did, tid, dest_collection)
        {
            return Err(ErrorCode::from(e));
        }

        let now_ms = self.kv_read_now_ms();
        let Some(item_data) = self.kv_resolve_read(did, tid, source_collection, item_key, now_ms)
        else {
            return Err(ErrorCode::NotFound);
        };
        // The moved row keeps the source row's absolute expiry. The mutation
        // carries it, so no replica derives it.
        let expire_at_ms = self
            .kv_engine
            .stored_expiry_ms(did, tid, source_collection, item_key);
        // The row arriving at the destination meets the destination's
        // declared numeric columns.
        let dest_data = fit_kv_image(&item_data, declared)?.unwrap_or_else(|| item_data.clone());
        self.admit_kv_image(
            source_rls_write_check,
            &item_data,
            item_key,
            did,
            tid,
            source_collection,
        )?;
        self.admit_kv_image(
            dest_rls_write_check,
            &dest_data,
            dest_key,
            did,
            tid,
            dest_collection,
        )?;
        // The apply overwrites whatever the destination holds. That row is
        // decided against the destination's policy, and pinned as the drift
        // precondition of the put.
        let dest_existing = self.kv_resolve_read(did, tid, dest_collection, dest_key, now_ms);
        if let Some(prior) = dest_existing.as_deref() {
            self.admit_kv_image(
                dest_rls_write_check,
                prior,
                dest_key,
                did,
                tid,
                dest_collection,
            )?;
        }
        self.check_kv_constraints(did, tid, dest_collection, &dest_data, dest_key)?;

        let dest_expiry = dest_existing.as_ref().map(|_| {
            self.kv_engine
                .stored_expiry_ms(did, tid, dest_collection, dest_key)
        });
        let response_payload = response_codec::encode_json_as_msgpack(&serde_json::json!({
            "item_key": String::from_utf8_lossy(item_key),
            "dest_key": String::from_utf8_lossy(dest_key),
            "source_collection": source_collection,
            "dest_collection": dest_collection,
        }))?;

        Ok(KvResolveOutcome {
            mutations: vec![
                delete_mutation(
                    DatabaseId::new(did),
                    source_collection,
                    item_key,
                    Some(item_data),
                )?
                .expecting_expiry(Some(expire_at_ms)),
                put_mutation(
                    DatabaseId::new(did),
                    ResolvedPut {
                        collection: dest_collection,
                        key: dest_key,
                        value: dest_data,
                        ttl_ms: u64::from(expire_at_ms > 0),
                        expire_at_ms,
                        surrogate,
                        precondition: dest_existing,
                    },
                )?
                .expecting_expiry(dest_expiry),
            ],
            response_payload,
        })
    }
}

#[cfg(test)]
#[path = "transfer_ops_tests.rs"]
mod tests;
