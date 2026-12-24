// SPDX-License-Identifier: BUSL-1.1

//! Data Plane handler for `KvOp::ResolveWrite`. Reports what the wrapped
//! write would apply and reply, mutating nothing — run before proposing a
//! governed state-dependent KV write, since a follower has no writing
//! identity and re-deriving after commit risks a different answer per
//! replica. Read-only, so this takes `&self`.

use tracing::debug;

use crate::bridge::envelope::{ErrorCode, Response};
use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::handlers::kv::atomic::KvAtomicCtx;
use crate::data::executor::handlers::kv::crud::{KvDeleteParams, KvInsertOnConflictUpdateParams};
use crate::data::executor::handlers::kv::field::KvFieldSetArgs;
use crate::data::executor::handlers::kv::predicate::KvPredicateCtx;
use crate::data::executor::handlers::kv::transfer::{TransferItemParams, TransferParams};
use crate::data::executor::handlers::kv::ttl::KvTtlTarget;
use crate::data::executor::handlers::write_match_cut::autocommit_match_cut;
use crate::data::executor::response_codec;
use crate::data::executor::task::ExecutionTask;
use nodedb_physical::physical_plan::KvOp;

impl CoreLoop {
    /// Handle `KvOp::ResolveWrite`: resolve `inner` against current state,
    /// decide every policy that governs it, and report the mutation list plus
    /// the reply. Mutates nothing.
    pub(in crate::data::executor) fn execute_kv_resolve_write(
        &self,
        task: &ExecutionTask,
        did: u64,
        tid: u64,
        inner: &KvOp,
    ) -> Response {
        debug!(core = self.core_id, "kv resolve write");

        // Every image the resolve computes re-types under the declared
        // columns the wrapped op carries. An op that re-types nothing has none.
        let declared = match inner.declared_columns() {
            Some((collection, columns)) => match columns.columns(collection.as_str()) {
                Ok(declared) => declared,
                Err(pending) => return self.response_error(task, crate::Error::from(pending)),
            },
            None => &[],
        };

        let outcome = match inner {
            KvOp::InsertOnConflictUpdate {
                collection,
                declared_columns: _,
                key,
                value,
                ttl_ms,
                zero_ttl,
                updates,
                surrogate,
                rls_write_check,
                returning,
                rls_filters,
            } => self.resolve_kv_insert_on_conflict_update(
                KvInsertOnConflictUpdateParams {
                    did,
                    tid,
                    collection: collection.as_str(),
                    key,
                    value,
                    ttl_ms: *ttl_ms,
                    zero_ttl: *zero_ttl,
                    updates,
                    surrogate: *surrogate,
                    rls_write_check,
                    returning: returning.as_ref(),
                    rls_filters,
                    declared,
                },
                task,
            ),
            // A sync-gated delete never takes the resolve route: the resolved
            // write carries no provenance, so the gate would not run. It
            // falls to the refusal below.
            KvOp::Delete {
                collection,
                keys,
                rls_write_check,
                returning,
                rls_filters,
                provenance: None,
            } => self.resolve_kv_delete(KvDeleteParams {
                did,
                tid,
                collection: collection.as_str(),
                keys,
                rls_write_check,
                returning: returning.as_ref(),
                rls_filters,
            }),
            KvOp::Expire {
                collection,
                key,
                ttl_ms,
                rls_write_check,
            } => self.resolve_kv_expire(
                KvTtlTarget {
                    did,
                    tid,
                    collection: collection.as_str(),
                    key,
                    rls_write_check,
                },
                *ttl_ms,
                task,
            ),
            KvOp::Persist {
                collection,
                key,
                rls_write_check,
            } => self.resolve_kv_persist(KvTtlTarget {
                did,
                tid,
                collection: collection.as_str(),
                key,
                rls_write_check,
            }),
            KvOp::FieldSet {
                collection,
                declared_columns: _,
                key,
                updates,
                surrogate,
                if_present,
                rls_write_check,
                returning,
                rls_filters,
            } => self.resolve_kv_field_set(
                KvAtomicCtx {
                    task,
                    did,
                    tid,
                    collection: collection.as_str(),
                    key,
                    surrogate: *surrogate,
                    rls_write_check,
                    declared,
                },
                KvFieldSetArgs {
                    updates,
                    if_present: *if_present,
                    returning: returning.as_ref(),
                    rls_filters,
                },
            ),
            KvOp::Incr {
                collection,
                declared_columns: _,
                key,
                delta,
                ttl_ms,
                surrogate,
                rls_write_check,
                shape,
                ttl_mode,
            } => self.resolve_kv_incr(
                KvAtomicCtx {
                    task,
                    did,
                    tid,
                    collection: collection.as_str(),
                    key,
                    surrogate: *surrogate,
                    rls_write_check,
                    declared,
                },
                *delta,
                *ttl_ms,
                *ttl_mode,
                shape,
            ),
            KvOp::IncrFloat {
                collection,
                declared_columns: _,
                key,
                delta,
                surrogate,
                rls_write_check,
                shape,
            } => self.resolve_kv_incr_float(
                KvAtomicCtx {
                    task,
                    did,
                    tid,
                    collection: collection.as_str(),
                    key,
                    surrogate: *surrogate,
                    rls_write_check,
                    declared,
                },
                delta,
                shape,
            ),
            KvOp::Cas {
                collection,
                declared_columns: _,
                key,
                expected,
                new_value,
                surrogate,
                rls_write_check,
            } => self.resolve_kv_cas(
                KvAtomicCtx {
                    task,
                    did,
                    tid,
                    collection: collection.as_str(),
                    key,
                    surrogate: *surrogate,
                    rls_write_check,
                    declared,
                },
                expected,
                new_value,
            ),
            KvOp::GetSet {
                collection,
                declared_columns: _,
                key,
                new_value,
                surrogate,
                rls_filters,
                rls_write_check,
            } => self.resolve_kv_getset(
                KvAtomicCtx {
                    task,
                    did,
                    tid,
                    collection: collection.as_str(),
                    key,
                    surrogate: *surrogate,
                    rls_write_check,
                    declared,
                },
                new_value,
                rls_filters,
            ),
            KvOp::Transfer {
                collection,
                declared_columns: _,
                source_key,
                dest_key,
                field,
                amount,
                debit_surrogate,
                credit_surrogate,
                rls_write_check,
            } => self.resolve_kv_transfer(TransferParams {
                did,
                tid,
                collection: collection.as_str(),
                source_key,
                dest_key,
                field,
                amount: *amount,
                debit_surrogate: *debit_surrogate,
                credit_surrogate: *credit_surrogate,
                rls_write_check,
                declared,
            }),
            KvOp::TransferItem {
                source_collection,
                dest_collection,
                declared_columns: _,
                item_key,
                dest_key,
                surrogate,
                source_rls_write_check,
                dest_rls_write_check,
            } => self.resolve_kv_transfer_item(TransferItemParams {
                did,
                tid,
                source_collection: source_collection.as_str(),
                dest_collection: dest_collection.as_str(),
                item_key,
                dest_key,
                surrogate: *surrogate,
                source_rls_write_check,
                dest_rls_write_check,
                declared,
            }),
            // A resolve reads no transaction overlay: only a current-state
            // predicate resolves here. A block's predicate write stages.
            KvOp::PredicateUpdate {
                collection,
                declared_columns: _,
                filters,
                updates,
                rls_write_check,
                returning,
                rls_filters,
                system_time,
            } => autocommit_match_cut(system_time, "a KV predicate UPDATE").and_then(|()| {
                self.resolve_kv_predicate_update(
                    KvPredicateCtx {
                        did,
                        tid,
                        collection: collection.as_str(),
                        filters,
                        rls_write_check,
                        returning: returning.as_ref(),
                        rls_filters,
                    },
                    updates,
                    declared,
                )
            }),
            KvOp::PredicateDelete {
                collection,
                filters,
                rls_write_check,
                returning,
                rls_filters,
                system_time,
                limit,
            } => autocommit_match_cut(system_time, "a KV predicate DELETE").and_then(|()| {
                self.resolve_kv_predicate_delete(
                    KvPredicateCtx {
                        did,
                        tid,
                        collection: collection.as_str(),
                        filters,
                        rls_write_check,
                        returning: returning.as_ref(),
                        rls_filters,
                    },
                    *limit,
                )
            }),
            KvOp::InsertIfAbsent {
                collection,
                declared_columns: _,
                key,
                value,
                ttl_ms,
                surrogate,
                returning,
                rls_filters,
            } => self.resolve_kv_insert_if_absent(
                task,
                super::batch_ops::ResolveKvPoint {
                    did,
                    tid,
                    collection: collection.as_str(),
                    key,
                    value,
                    ttl_ms: *ttl_ms,
                    surrogate: *surrogate,
                    returning: returning.as_ref(),
                    rls_filters,
                    declared,
                },
            ),
            KvOp::BatchPut {
                collection,
                declared_columns: _,
                entries,
                entry_ttls_ms,
                intent,
                surrogates,
                rls_write_check,
                returning,
                rls_filters,
            } => self.resolve_kv_batch_put(
                task,
                super::batch_ops::ResolveKvBatch {
                    did,
                    tid,
                    collection: collection.as_str(),
                    entries,
                    entry_ttls_ms,
                    intent,
                    surrogates,
                    rls_write_check,
                    returning: returning.as_ref(),
                    rls_filters,
                    declared,
                },
            ),
            // Every other op is unwrapped by `resolver_for_plan` already.
            other => Err(ErrorCode::Internal {
                detail: format!(
                    "kv resolve-write wraps an op with no state-dependent image: {}",
                    kv_op_name(other)
                ),
            }),
        };

        match outcome {
            Ok(resolved) => match response_codec::encode(&resolved) {
                Ok(payload) => self.response_with_payload(task, payload),
                Err(e) => self.response_error(task, e),
            },
            Err(code) => self.response_error(task, code),
        }
    }
}

/// Variant name for the refusal above, so the message names the op without
/// putting a whole plan's bytes into an error string.
fn kv_op_name(op: &KvOp) -> &'static str {
    match op {
        KvOp::Get { .. } => "Get",
        KvOp::Put { .. } => "Put",
        KvOp::Insert { .. } => "Insert",
        KvOp::InsertIfAbsent { .. } => "InsertIfAbsent",
        KvOp::InsertOnConflictUpdate { .. } => "InsertOnConflictUpdate",
        KvOp::Delete { .. } => "Delete",
        KvOp::Scan { .. } => "Scan",
        KvOp::Expire { .. } => "Expire",
        KvOp::Persist { .. } => "Persist",
        KvOp::GetTtl { .. } => "GetTtl",
        KvOp::BatchGet { .. } => "BatchGet",
        KvOp::BatchPut { .. } => "BatchPut",
        KvOp::RegisterIndex { .. } => "RegisterIndex",
        KvOp::DropIndex { .. } => "DropIndex",
        KvOp::FieldGet { .. } => "FieldGet",
        KvOp::FieldSet { .. } => "FieldSet",
        KvOp::Truncate { .. } => "Truncate",
        KvOp::Incr { .. } => "Incr",
        KvOp::IncrFloat { .. } => "IncrFloat",
        KvOp::Cas { .. } => "Cas",
        KvOp::GetSet { .. } => "GetSet",
        KvOp::Transfer { .. } => "Transfer",
        KvOp::TransferItem { .. } => "TransferItem",
        KvOp::RegisterSortedIndex { .. } => "RegisterSortedIndex",
        KvOp::DropSortedIndex { .. } => "DropSortedIndex",
        KvOp::SortedIndexRank { .. } => "SortedIndexRank",
        KvOp::SortedIndexTopK { .. } => "SortedIndexTopK",
        KvOp::SortedIndexRange { .. } => "SortedIndexRange",
        KvOp::SortedIndexCount { .. } => "SortedIndexCount",
        KvOp::SortedIndexScore { .. } => "SortedIndexScore",
        KvOp::SortedIndexTxnRead { .. } => "SortedIndexTxnRead",
        KvOp::MaterializeScan { .. } => "MaterializeScan",
        KvOp::ResolveWrite(_) => "ResolveWrite",
        KvOp::ResolvedWrite { .. } => "ResolvedWrite",
        KvOp::PredicateUpdate { .. } => "PredicateUpdate",
        KvOp::PredicateDelete { .. } => "PredicateDelete",
    }
}

#[cfg(test)]
#[path = "dispatch_tests.rs"]
mod tests;
