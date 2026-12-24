// SPDX-License-Identifier: BUSL-1.1

//! Resolvers for the KV writes whose image comes from a merge or the stored
//! row itself: `InsertOnConflictUpdate`, `Delete`, `Expire`, `Persist`,
//! `FieldSet`. Each reads what its live handler reads and computes the
//! post-image via the same function — re-deriving it here is exactly the
//! drift this protocol exists to prevent.

use nodedb_physical::physical_plan::{KvResolveOutcome, KvResolvedMutation};
use nodedb_types::DatabaseId;

use super::context::{ResolveResult, ResolvedPut, delete_mutation, one, put_mutation, qualified};
use crate::bridge::envelope::ErrorCode;
use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::handlers::kv::atomic::KvAtomicCtx;
use crate::data::executor::handlers::kv::conflict_merge::merge_kv_conflict_body;
use crate::data::executor::handlers::kv::crud::{KvDeleteParams, KvInsertOnConflictUpdateParams};
use crate::data::executor::handlers::kv::field::KvFieldSetArgs;
use crate::data::executor::handlers::kv::ttl::KvTtlTarget;
use crate::data::executor::response_codec;
use crate::data::executor::task::ExecutionTask;

impl CoreLoop {
    /// Resolve `INSERT ... ON CONFLICT (key) DO UPDATE SET ...`. Mirrors
    /// `execute_kv_insert_on_conflict_update`: the gate decides whichever body
    /// would actually persist — incoming row if absent, merge if present.
    pub(super) fn resolve_kv_insert_on_conflict_update(
        &self,
        params: KvInsertOnConflictUpdateParams<'_>,
        task: &ExecutionTask,
    ) -> ResolveResult {
        let KvInsertOnConflictUpdateParams {
            did,
            tid,
            collection,
            key,
            value,
            ttl_ms,
            zero_ttl,
            updates,
            surrogate,
            rls_write_check,
            returning,
            rls_filters,
            declared,
        } = params;

        if self.kv_engine.is_over_budget() {
            return Err(crate::data::executor::handlers::kv::over_budget_refusal());
        }

        let now_ms = self.kv_ttl_now_ms(task);
        let existing_bytes = self.kv_resolve_read(did, tid, collection, key, now_ms);

        if let Some(existing) = existing_bytes.as_deref() {
            self.admit_kv_image(rls_write_check, existing, key, did, tid, collection)?;
        }

        let stored_bytes = merge_kv_conflict_body(
            existing_bytes.as_deref(),
            value,
            updates,
            declared,
            &self.crs_context(),
        )?;

        self.admit_kv_image(rls_write_check, &stored_bytes, key, did, tid, collection)?;
        self.check_kv_constraints(did, tid, collection, &stored_bytes, key)?;

        let response_payload = match returning {
            Some(spec) => self.kv_stored_rows_payload(
                did,
                tid,
                collection,
                spec,
                rls_filters,
                &[(key, &stored_bytes)],
            )?,
            // Same `{affected, op}` shape `execute_kv_insert_on_conflict_update`
            // reports, so the tag renders identically on both paths.
            None => response_codec::encode_affected_with_op(
                1,
                if existing_bytes.is_some() {
                    "update"
                } else {
                    "insert"
                },
            ),
        };

        let expiry_rule = crate::engine::kv::KvWriteExpiry::from_op_ttl(ttl_ms, zero_ttl);
        let expire_at_ms =
            self.kv_engine
                .resolve_key_write_expiry(did, tid, collection, key, now_ms, expiry_rule);
        // A preserved expiry must still be the stored one at apply.
        let expected_expiry = (existing_bytes.is_some()
            && matches!(expiry_rule, crate::engine::kv::KvWriteExpiry::Preserve))
        .then_some(expire_at_ms);
        Ok(one(
            put_mutation(
                DatabaseId::new(did),
                ResolvedPut {
                    collection,
                    key,
                    value: stored_bytes,
                    ttl_ms,
                    expire_at_ms,
                    surrogate,
                    precondition: existing_bytes,
                },
            )?
            .expecting_expiry(expected_expiry),
            response_payload,
        ))
    }

    /// Resolve a KV `DELETE`. An absent key contributes no mutation and is
    /// counted as not-deleted, same as `execute_kv_delete`. A `RETURNING`
    /// projects the pre-images the mutations carry, same as the live handler.
    pub(super) fn resolve_kv_delete(&self, params: KvDeleteParams<'_>) -> ResolveResult {
        let KvDeleteParams {
            did,
            tid,
            collection,
            keys,
            rls_write_check,
            returning,
            rls_filters,
        } = params;
        let now_ms = self.kv_read_now_ms();
        let mut pre_images: Vec<(&[u8], Vec<u8>)> = Vec::with_capacity(keys.len());
        for key in keys {
            let Some(body) = self.kv_resolve_read(did, tid, collection, key, now_ms) else {
                continue;
            };
            self.admit_kv_image(rls_write_check, &body, key, did, tid, collection)?;
            pre_images.push((key.as_slice(), body));
        }

        let response_payload = match returning {
            Some(spec) => {
                let rows: Vec<(&[u8], &[u8])> = pre_images
                    .iter()
                    .map(|(key, body)| (*key, body.as_slice()))
                    .collect();
                self.kv_stored_rows_payload(did, tid, collection, spec, rls_filters, &rows)?
            }
            None => response_codec::encode_count("deleted", pre_images.len())?,
        };
        let mutations = pre_images
            .into_iter()
            .map(|(key, body)| delete_mutation(DatabaseId::new(did), collection, key, Some(body)))
            .collect::<Result<Vec<_>, ErrorCode>>()?;
        Ok(KvResolveOutcome {
            mutations,
            response_payload,
        })
    }

    /// Resolve `EXPIRE`. The body doesn't change, so the stored row is both
    /// pre- and post-image; an absent key ships `precondition: None` and the
    /// apply reports `NotFound` if still absent.
    pub(super) fn resolve_kv_expire(
        &self,
        target: KvTtlTarget<'_>,
        ttl_ms: u64,
        task: &ExecutionTask,
    ) -> ResolveResult {
        let now_ms = self.kv_ttl_now_ms(task);
        let precondition = self.resolve_kv_ttl_precondition(&target, now_ms)?;
        Ok(one(
            KvResolvedMutation::Expire {
                collection: qualified(DatabaseId::new(target.did), target.collection)?,
                key: target.key.to_vec(),
                ttl_ms,
                resolved_now_ms: now_ms,
                precondition,
            },
            Vec::new(),
        ))
    }

    /// Resolve `PERSIST`. See [`CoreLoop::resolve_kv_expire`] — same image,
    /// and the same clock `execute_kv_persist` reads for its policy check.
    pub(in crate::data::executor) fn resolve_kv_persist(
        &self,
        target: KvTtlTarget<'_>,
    ) -> ResolveResult {
        let precondition = self.resolve_kv_ttl_precondition(&target, self.kv_read_now_ms())?;
        Ok(one(
            KvResolvedMutation::Persist {
                collection: qualified(DatabaseId::new(target.did), target.collection)?,
                key: target.key.to_vec(),
                precondition,
            },
            Vec::new(),
        ))
    }

    /// Read a TTL mutation's target row and decide it against the policy.
    /// Unlike `admit_kv_ttl_target`, the row is read even when the policy
    /// admits everything — it pins the drift precondition, not just the gate.
    fn resolve_kv_ttl_precondition(
        &self,
        target: &KvTtlTarget<'_>,
        now_ms: u64,
    ) -> Result<Option<Vec<u8>>, ErrorCode> {
        let KvTtlTarget {
            did,
            tid,
            collection,
            key,
            rls_write_check,
        } = *target;
        let body = self.kv_resolve_read(did, tid, collection, key, now_ms);
        if let Some(bytes) = &body {
            self.admit_kv_image(rls_write_check, bytes, key, did, tid, collection)?;
        }
        Ok(body)
    }

    /// Resolve `FieldSet` (HSET-style field merge), via the same
    /// `field_compute::merge_field_updates` `execute_kv_field_set` calls.
    pub(super) fn resolve_kv_field_set(
        &self,
        ctx: KvAtomicCtx<'_>,
        args: KvFieldSetArgs<'_>,
    ) -> ResolveResult {
        let KvAtomicCtx {
            task,
            did,
            tid,
            collection,
            key,
            surrogate,
            rls_write_check,
            declared,
        } = ctx;
        let KvFieldSetArgs {
            updates,
            if_present,
            returning,
            rls_filters,
        } = args;
        let now_ms = self.kv_ttl_now_ms(task);
        let current = self.kv_resolve_read(did, tid, collection, key, now_ms);

        // SQL UPDATE against an absent key is `UPDATE 0`, not a create —
        // mirrors `execute_kv_field_set`'s decision.
        if if_present && current.is_none() {
            let response_payload = match returning {
                Some(spec) => {
                    self.kv_stored_rows_payload(did, tid, collection, spec, rls_filters, &[])?
                }
                None => response_codec::encode_json_as_msgpack(
                    &serde_json::json!({ "affected": 0, "fields_added": 0 }),
                )?,
            };
            return Ok(KvResolveOutcome {
                mutations: Vec::new(),
                response_payload,
            });
        }

        if let Some(existing) = current.as_deref() {
            self.admit_kv_image(rls_write_check, existing, key, did, tid, collection)?;
        }

        let computed = crate::data::executor::handlers::kv::field_compute::merge_field_updates(
            collection,
            key,
            current.as_deref(),
            updates,
            declared,
            if_present,
            &self.crs_context(),
        )?;
        self.admit_kv_image(
            rls_write_check,
            &computed.new_value,
            key,
            did,
            tid,
            collection,
        )?;
        self.check_kv_constraints(did, tid, collection, &computed.new_value, key)?;

        let response_payload = match returning {
            Some(spec) => self.kv_stored_rows_payload(
                did,
                tid,
                collection,
                spec,
                rls_filters,
                &[(key, &computed.new_value)],
            )?,
            // Same shape `execute_kv_field_set` reports.
            None => response_codec::encode_json_as_msgpack(
                &serde_json::json!({ "affected": 1, "fields_added": computed.fields_added }),
            )?,
        };
        // A field update keeps the expiry, which must still be the stored one
        // at apply.
        let expire_at_ms = self.kv_resolve_preserved_expiry(did, tid, collection, key, now_ms);
        let expected_expiry = current.is_some().then_some(expire_at_ms);
        Ok(one(
            put_mutation(
                DatabaseId::new(did),
                ResolvedPut {
                    collection,
                    key,
                    value: computed.new_value,
                    ttl_ms: 0,
                    expire_at_ms,
                    surrogate,
                    precondition: current,
                },
            )?
            .expecting_expiry(expected_expiry),
            response_payload,
        ))
    }
}
