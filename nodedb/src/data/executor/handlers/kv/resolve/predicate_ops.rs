// SPDX-License-Identifier: BUSL-1.1

//! Resolvers for the KV predicate writes: `PredicateUpdate`,
//! `PredicateDelete`. Each reads via the same [`CoreLoop::kv_predicate_matches`]
//! scan the live handler uses, computes each post-image with the same merge,
//! and reports the mutations instead of applying them.

use super::context::{ResolveResult, ResolvedRewrite, delete_mutation, rewrite_mutation};
use crate::bridge::envelope::ErrorCode;
use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::handlers::kv::field_compute::merge_field_updates;
use crate::data::executor::handlers::kv::predicate::KvPredicateCtx;
use crate::data::executor::response_codec;
use nodedb_physical::physical_plan::{DeclaredColumn, KvResolveOutcome, UpdateValue};
use nodedb_types::DatabaseId;

/// One matched row of a predicate update: key, stored body, new body, and the
/// absolute expiry the row keeps.
type MatchedRewrite = (Vec<u8>, Vec<u8>, Vec<u8>, u64);

impl CoreLoop {
    /// Resolve a predicate `UPDATE`. Each matched row's stored body becomes
    /// its mutation's `precondition`, so a moved-past resolution applies nothing.
    /// A `RETURNING` projects the post-images the mutations carry.
    pub(super) fn resolve_kv_predicate_update(
        &self,
        ctx: KvPredicateCtx<'_>,
        updates: &[(String, UpdateValue)],
        declared: &[DeclaredColumn],
    ) -> ResolveResult {
        let KvPredicateCtx {
            did,
            tid,
            collection,
            filters,
            rls_write_check,
            returning,
            rls_filters,
        } = ctx;
        let now_ms = self.kv_read_now_ms();
        let crs = self.crs_context();
        let matched = self.kv_predicate_matches(did, tid, collection, filters, now_ms)?;

        let mut writes: Vec<MatchedRewrite> = Vec::with_capacity(matched.len());
        for (key, body) in matched {
            self.admit_kv_image(rls_write_check, &body, &key, did, tid, collection)?;
            let computed = merge_field_updates(
                collection,
                &key,
                Some(body.as_slice()),
                updates,
                declared,
                true,
                &crs,
            )?;
            self.admit_kv_image(
                rls_write_check,
                &computed.new_value,
                &key,
                did,
                tid,
                collection,
            )?;
            self.check_kv_constraints(did, tid, collection, &computed.new_value, &key)?;
            let expire_at_ms = self.kv_resolve_preserved_expiry(did, tid, collection, &key, now_ms);
            writes.push((key, body, computed.new_value, expire_at_ms));
        }

        let response_payload = match returning {
            Some(spec) => {
                let rows: Vec<(&[u8], &[u8])> = writes
                    .iter()
                    .map(|(key, _old_body, new_value, _)| (key.as_slice(), new_value.as_slice()))
                    .collect();
                self.kv_stored_rows_payload(did, tid, collection, spec, rls_filters, &rows)?
            }
            None => response_codec::encode_count("affected", writes.len())?,
        };
        let mutations = writes
            .into_iter()
            .map(|(key, body, new_value, expire_at_ms)| {
                // The row exists and keeps its bound surrogate and live TTL
                // through the merge.
                rewrite_mutation(
                    DatabaseId::new(did),
                    ResolvedRewrite {
                        collection,
                        key: &key,
                        value: new_value,
                        ttl_ms: 0,
                        expire_at_ms,
                        precondition: body,
                    },
                )
                .map(|mutation| mutation.expecting_expiry(Some(expire_at_ms)))
            })
            .collect::<Result<Vec<_>, ErrorCode>>()?;
        Ok(KvResolveOutcome {
            mutations,
            response_payload,
        })
    }

    /// Resolve a predicate `DELETE`. Counts and replies exactly as
    /// `resolve_kv_delete` does for a keyed one, pre-image `RETURNING` included.
    pub(super) fn resolve_kv_predicate_delete(
        &self,
        ctx: KvPredicateCtx<'_>,
        limit: Option<usize>,
    ) -> ResolveResult {
        let KvPredicateCtx {
            did,
            tid,
            collection,
            filters,
            rls_write_check,
            returning,
            rls_filters,
        } = ctx;
        let now_ms = self.kv_read_now_ms();
        let mut matched = self.kv_predicate_matches(did, tid, collection, filters, now_ms)?;
        if let Some(max) = limit {
            matched.truncate(max);
        }

        for (key, body) in &matched {
            self.admit_kv_image(rls_write_check, body, key, did, tid, collection)?;
        }

        let response_payload = match returning {
            Some(spec) => {
                let rows: Vec<(&[u8], &[u8])> = matched
                    .iter()
                    .map(|(key, body)| (key.as_slice(), body.as_slice()))
                    .collect();
                self.kv_stored_rows_payload(did, tid, collection, spec, rls_filters, &rows)?
            }
            None => response_codec::encode_count("deleted", matched.len())?,
        };
        let mutations = matched
            .into_iter()
            .map(|(key, body)| delete_mutation(DatabaseId::new(did), collection, &key, Some(body)))
            .collect::<Result<Vec<_>, ErrorCode>>()?;
        Ok(KvResolveOutcome {
            mutations,
            response_payload,
        })
    }
}
