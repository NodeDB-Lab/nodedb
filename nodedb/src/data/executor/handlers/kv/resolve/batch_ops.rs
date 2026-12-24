// SPDX-License-Identifier: BUSL-1.1

//! Resolvers for the conditional KV inserts: `INSERT ... ON CONFLICT DO
//! NOTHING` (point and batch) and a multi-row `INSERT ... ON CONFLICT (key)
//! DO UPDATE`. Each judges its rows through the same `plan_kv_batch` the live
//! handler and transaction staging call, and ships one mutation per key it
//! writes. A skipped row ships no mutation, so no replica and no WAL replay
//! stores it.

use std::collections::HashMap;

use nodedb_physical::physical_plan::{
    DeclaredColumn, KvBatchIntent, KvResolveOutcome, KvResolvedMutation, ReturningSpec,
};
use nodedb_types::{DatabaseId, Surrogate};

use super::context::{ResolveResult, ResolvedPut, put_mutation};
use crate::bridge::envelope::ErrorCode;
use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::handlers::kv::batch_plan::{merge_batch_verb, plan_kv_batch};
use crate::data::executor::handlers::kv::batch_put::stored_rows;
use crate::data::executor::handlers::kv::rls::admit_kv_batch_rows;
use crate::data::executor::response_codec;
use crate::data::executor::task::ExecutionTask;
use crate::engine::kv::{KvEngine, KvWriteExpiry, entry::NO_EXPIRY, hash_table::EntryMeta};

/// A `KvOp::BatchPut` to resolve.
pub(super) struct ResolveKvBatch<'a> {
    pub did: u64,
    pub tid: u64,
    pub collection: &'a str,
    pub entries: &'a [(Vec<u8>, Vec<u8>)],
    pub entry_ttls_ms: &'a [u64],
    pub intent: &'a KvBatchIntent,
    pub surrogates: &'a [Surrogate],
    pub rls_write_check: &'a nodedb_types::RlsWriteCheck,
    pub returning: Option<&'a ReturningSpec>,
    pub rls_filters: &'a [u8],
    /// The declared columns the wrapped op carries.
    pub declared: &'a [DeclaredColumn],
}

/// A `KvOp::InsertIfAbsent` to resolve.
pub(super) struct ResolveKvPoint<'a> {
    pub did: u64,
    pub tid: u64,
    pub collection: &'a str,
    pub key: &'a [u8],
    pub value: &'a [u8],
    pub ttl_ms: u64,
    pub surrogate: Surrogate,
    pub returning: Option<&'a ReturningSpec>,
    pub rls_filters: &'a [u8],
    /// The declared columns the wrapped op carries.
    pub declared: &'a [DeclaredColumn],
}

impl CoreLoop {
    /// Resolve a point `INSERT ... ON CONFLICT DO NOTHING`: one `Put`
    /// mutation that requires the key absent, or none when it is stored.
    pub(super) fn resolve_kv_insert_if_absent(
        &self,
        task: &ExecutionTask,
        point: ResolveKvPoint<'_>,
    ) -> ResolveResult {
        let ResolveKvPoint {
            did,
            tid,
            collection,
            key,
            value,
            ttl_ms,
            surrogate,
            returning,
            rls_filters,
            declared,
        } = point;
        let entries = [(key.to_vec(), value.to_vec())];
        let entry_ttls_ms = [ttl_ms];
        self.resolve_kv_batch_put(
            task,
            ResolveKvBatch {
                did,
                tid,
                collection,
                entries: &entries,
                entry_ttls_ms: &entry_ttls_ms,
                intent: &KvBatchIntent::InsertIfAbsent,
                surrogates: std::slice::from_ref(&surrogate),
                rls_write_check: &nodedb_types::RlsWriteCheck::decided_earlier_in_request(),
                returning,
                rls_filters,
                declared,
            },
        )
    }

    /// Resolve a conditional `KvOp::BatchPut`. Each key the batch writes
    /// ships one `Put`: the body the key's last row stores, with the stored
    /// body the batch read as its precondition. The reply is the one the
    /// live handler gives for the same rows.
    pub(super) fn resolve_kv_batch_put(
        &self,
        task: &ExecutionTask,
        batch: ResolveKvBatch<'_>,
    ) -> ResolveResult {
        let ResolveKvBatch {
            did,
            tid,
            collection,
            entries,
            entry_ttls_ms,
            intent,
            surrogates,
            rls_write_check,
            returning,
            rls_filters,
            declared,
        } = batch;

        if self.kv_engine.is_over_budget() {
            return Err(crate::data::executor::handlers::kv::over_budget_refusal());
        }

        let now_ms = self.kv_ttl_now_ms(task);
        // The stored body each key had before the batch: the precondition
        // its mutation carries.
        let mut stored_before: HashMap<Vec<u8>, Option<Vec<u8>>> = HashMap::new();
        let rows = plan_kv_batch(
            collection,
            entries,
            intent,
            declared,
            &self.crs_context(),
            |key| {
                let body = self.kv_resolve_read(did, tid, collection, key, now_ms);
                stored_before.insert(key.to_vec(), body.clone());
                Ok(body)
            },
        )?;
        admit_kv_batch_rows(
            rls_write_check,
            intent,
            &rows,
            &self.kv_raw_column(did, tid, collection),
            tid,
            collection,
            &self.crs_context(),
        )?;
        for row in &rows {
            self.check_kv_constraints(did, tid, collection, &row.stored, row.key)?;
        }

        let response_payload = match returning {
            Some(spec) => self.kv_stored_rows_payload(
                did,
                tid,
                collection,
                spec,
                rls_filters,
                &stored_rows(&rows),
            )?,
            None => match intent {
                KvBatchIntent::Merge { .. } => response_codec::encode_affected_with_op(
                    rows.len() as u64,
                    merge_batch_verb(&rows),
                ),
                KvBatchIntent::Put => response_codec::encode_count(
                    "inserted",
                    rows.iter().filter(|row| !row.updated()).count(),
                )?,
                KvBatchIntent::Upsert
                | KvBatchIntent::UpsertPreserve { .. }
                | KvBatchIntent::Insert
                | KvBatchIntent::InsertIfAbsent
                | KvBatchIntent::UpdateIfPresent
                | KvBatchIntent::CarryAbsoluteExpiry => {
                    response_codec::encode_affected(rows.len() as u64)
                }
            },
        };

        // One mutation per key. A key the batch writes twice stores its last
        // row's body (and composes its TTL sequentially across rows of the
        // same key), and its precondition is the body stored before the batch:
        // the apply checks every precondition before it applies any.
        let mut slot_of: HashMap<&[u8], usize> = HashMap::with_capacity(rows.len());
        let mut latest_expiry: HashMap<&[u8], u64> = HashMap::with_capacity(rows.len());
        let mut mutations: Vec<KvResolvedMutation> = Vec::with_capacity(rows.len());
        // The stored expiry a key must still hold at apply, decided by its
        // first row: only a preserved expiry depends on the stored one.
        let mut expected_of: HashMap<&[u8], Option<u64>> = HashMap::with_capacity(rows.len());
        for row in &rows {
            let entry_ttl_ms =
                nodedb_physical::physical_plan::KvOp::batch_entry_ttl_ms(entry_ttls_ms, row.index);
            // A carried entry TTL is the absolute instant itself.
            let rule = if matches!(intent, KvBatchIntent::CarryAbsoluteExpiry) {
                match entry_ttl_ms {
                    0 => KvWriteExpiry::Clear,
                    instant => KvWriteExpiry::Absolute(instant),
                }
            } else {
                KvWriteExpiry::from_op_ttl(entry_ttl_ms, intent.zero_ttl_at(row.index))
            };
            let prior_expiry = match latest_expiry.get(row.key).copied() {
                Some(prev) => prev,
                None => self.kv_resolve_preserved_expiry(did, tid, collection, row.key, now_ms),
            };
            let prior_meta = (prior_expiry != NO_EXPIRY).then_some(EntryMeta {
                has_ttl: true,
                expire_at_ms: prior_expiry,
            });
            let expire_at_ms = KvEngine::resolve_write_expiry(prior_meta.as_ref(), now_ms, rule);
            let expected_expiry = *expected_of.entry(row.key).or_insert_with(|| {
                let preserves = matches!(rule, KvWriteExpiry::Preserve)
                    && stored_before.get(row.key).is_some_and(Option::is_some);
                preserves.then_some(prior_expiry)
            });
            latest_expiry.insert(row.key, expire_at_ms);
            let ttl_ms = match intent {
                KvBatchIntent::CarryAbsoluteExpiry => u64::from(entry_ttl_ms > 0),
                _ => entry_ttl_ms,
            };
            let surrogate = surrogates.get(row.index).copied().ok_or_else(|| {
                ErrorCode::RejectedPrevalidation {
                    reason: format!(
                        "kv batch write into '{collection}' carries {} surrogates for {} \
                         entries; every row must be bound before it is stored",
                        surrogates.len(),
                        entries.len()
                    ),
                }
            })?;
            let precondition = stored_before.get(row.key).cloned().flatten();
            let mutation = put_mutation(
                DatabaseId::new(did),
                ResolvedPut {
                    collection,
                    key: row.key,
                    value: row.stored.to_vec(),
                    ttl_ms,
                    expire_at_ms,
                    surrogate,
                    precondition,
                },
            )?
            .expecting_expiry(expected_expiry);
            match slot_of.get(row.key) {
                Some(&slot) => {
                    if let Some(earlier) = mutations.get_mut(slot) {
                        *earlier = mutation;
                    }
                }
                None => {
                    slot_of.insert(row.key, mutations.len());
                    mutations.push(mutation);
                }
            }
        }
        Ok(KvResolveOutcome {
            mutations,
            response_payload,
        })
    }
}
