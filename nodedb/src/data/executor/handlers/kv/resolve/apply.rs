// SPDX-License-Identifier: BUSL-1.1

//! Data Plane handler for `KvOp::ResolvedWrite`. Runs on every replica; the
//! plan carries the decided verdict and mutations, nothing recomputed.
//!
//! Drift check: every mutation's `precondition` is checked before the first
//! mutation runs, all-or-nothing; a failure returns `OllpRetryRequired` —
//! same contract the columnar resolved-row apply uses. Every replica judges
//! expiry at the instant the proposer stamped on the entry, so every replica
//! reaches one verdict.
//!
//! A `Reap` mutation checks the stored expiry instead, blind to any clock,
//! inside its own apply: a mismatch is a no-op on every replica alike.

use nodedb_physical::physical_plan::KvResolvedMutation;
use tracing::debug;

use crate::bridge::envelope::{ErrorCode, Response};
use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::handlers::kv::search_index::{KvSearchTarget, kv_reap_ordinal};
use crate::data::executor::handlers::transaction::undo::UndoEntry;
use crate::data::executor::task::ExecutionTask;
use crate::event::WriteOp;

struct ResolvedWriteEvent<'a> {
    collection: &'a str,
    op: WriteOp,
    key: &'a [u8],
    new_value: Option<&'a [u8]>,
    old_value: Option<&'a [u8]>,
}

#[derive(Default)]
struct ResolvedPostEffects<'a> {
    puts: usize,
    deletes: usize,
    events: Vec<ResolvedWriteEvent<'a>>,
    notes: Vec<(&'a str, &'a [u8])>,
}

impl<'a> ResolvedPostEffects<'a> {
    fn push_event(
        &mut self,
        collection: &'a str,
        op: WriteOp,
        key: &'a [u8],
        new_value: Option<&'a [u8]>,
        old_value: Option<&'a [u8]>,
    ) {
        self.events.push(ResolvedWriteEvent {
            collection,
            op,
            key,
            new_value,
            old_value,
        });
    }
}

impl CoreLoop {
    /// Handle `KvOp::ResolvedWrite`: check every precondition, apply every
    /// mutation, and return the shipped payload verbatim.
    pub(in crate::data::executor) fn execute_kv_resolved_write(
        &mut self,
        task: &ExecutionTask,
        did: u64,
        tid: u64,
        mutations: &[KvResolvedMutation],
        response_payload: &[u8],
        rls_write_check: &nodedb_types::RlsWriteCheck,
    ) -> Response {
        debug!(
            core = self.core_id,
            count = mutations.len(),
            "kv resolved write"
        );
        let now_ms = self.kv_ttl_now_ms(task);

        for mutation in mutations {
            // A reap decides by the stored expiry at its apply.
            if matches!(mutation, KvResolvedMutation::Reap { .. }) {
                continue;
            }
            let current = self.kv_engine.get(
                did,
                tid,
                mutation.collection().as_str(),
                mutation.key(),
                now_ms,
            );
            // A changed expiry is drift too: the mutation carries the
            // instant the resolve read.
            let expiry_drifted = mutation.expected_expire_at_ms().is_some_and(|expected| {
                self.kv_engine.stored_expiry_ms(
                    did,
                    tid,
                    mutation.collection().as_str(),
                    mutation.key(),
                ) != expected
            });
            if current.as_deref() != mutation.precondition() || expiry_drifted {
                return self.response_error(task, ErrorCode::OllpRetryRequired);
            }
            // A still-absent key has nothing to expire/persist — same
            // `NotFound` the live handlers return, raised before any mutation.
            if current.is_none()
                && matches!(
                    mutation,
                    KvResolvedMutation::Expire { .. } | KvResolvedMutation::Persist { .. }
                )
            {
                return self.response_error(task, ErrorCode::NotFound);
            }
            // Gate stays on every write path even as a no-op here.
            if let KvResolvedMutation::Put {
                collection,
                key,
                value,
                ..
            }
            | KvResolvedMutation::Rewrite {
                collection,
                key,
                value,
                ..
            } = mutation
            {
                if let Err(error) =
                    self.admit_kv_image(rls_write_check, value, key, did, tid, collection.as_str())
                {
                    return self.response_error(task, error);
                }
                if let Err(error) =
                    self.check_kv_constraints(did, tid, collection.as_str(), value, key)
                {
                    return self.response_error(task, error);
                }
            }
            // A row over the row limit is refused here, before any mutation
            // applies.
            if let KvResolvedMutation::Put {
                collection,
                key,
                value,
                ..
            }
            | KvResolvedMutation::Rewrite {
                collection,
                key,
                value,
                ..
            } = mutation
                && let Err(refusal) =
                    crate::engine::kv::KvRowTooLarge::check(collection.as_str(), key, value)
            {
                return self.response_error(task, refusal);
            }
            // A put binds its row. One carrying `Surrogate::ZERO` is refused
            // here, before any mutation applies.
            if let KvResolvedMutation::Put {
                collection,
                surrogate,
                ..
            } = mutation
                && *surrogate == nodedb_types::Surrogate::ZERO
            {
                return self.response_error(
                    task,
                    crate::engine::kv::UnboundKvWrite {
                        collection: collection.as_str().to_owned(),
                    },
                );
            }
            // A put or rewrite must not write into a table key held by
            // another collection, tenant, or database.
            if let KvResolvedMutation::Put { collection, .. }
            | KvResolvedMutation::Rewrite { collection, .. } = mutation
                && let Err(e) =
                    self.kv_engine
                        .check_collection_identity(did, tid, collection.as_str())
            {
                return self.response_error(task, e);
            }
        }

        let mut undo = Vec::new();
        let mut effects = ResolvedPostEffects::default();
        for mutation in mutations {
            if let Err(e) =
                self.apply_kv_resolved_mutation(did, tid, mutation, now_ms, &mut undo, &mut effects)
            {
                return self.rollback_kv_error(task, did, tid, undo, e);
            }
        }
        for (collection, key) in effects.notes {
            if let Err(e) = self.note_kv_write(task, did, tid, collection, key) {
                return self.rollback_kv_error(task, did, tid, undo, e);
            }
        }
        if let Some(ref m) = self.metrics {
            for _ in 0..effects.puts {
                m.record_kv_put();
            }
            for _ in 0..effects.deletes {
                m.record_kv_delete();
            }
        }
        for event in effects.events {
            self.emit_kv_write_event(
                task,
                event.collection,
                event.op,
                event.key,
                event.new_value,
                event.old_value,
            );
        }

        self.response_with_payload(task, response_payload.to_vec())
    }

    /// Apply one already-checked mutation, recording undo entries and deferring
    /// metrics, events, and write notes until the whole batch succeeds.
    fn apply_kv_resolved_mutation<'a>(
        &mut self,
        did: u64,
        tid: u64,
        mutation: &'a KvResolvedMutation,
        now_ms: u64,
        undo: &mut Vec<UndoEntry>,
        effects: &mut ResolvedPostEffects<'a>,
    ) -> crate::Result<()> {
        match mutation {
            KvResolvedMutation::Put {
                collection,
                key,
                value,
                ttl_ms,
                expire_at_ms,
                surrogate,
                precondition,
                expected_expire_at_ms: _,
            } => {
                let target = KvSearchTarget::new(did, tid, collection.as_str());
                let prior_entry = self.kv_put_undo_entry(target, key);
                self.kv_engine.put_with_absolute_expiry(
                    crate::engine::kv::KvPutParams {
                        database_id: did,
                        tenant_id: tid,
                        collection: collection.as_str(),
                        key,
                        value,
                        ttl_ms: *ttl_ms,
                        now_ms,
                        surrogate: *surrogate,
                    },
                    *expire_at_ms,
                )?;
                undo.push(prior_entry);
                self.sync_kv_key_search(target, key, Some(undo))?;
                effects.puts += 1;
                let op = match precondition {
                    Some(_) => WriteOp::Update,
                    None => WriteOp::Insert,
                };
                effects.push_event(
                    collection.as_str(),
                    op,
                    key,
                    Some(value),
                    precondition.as_deref(),
                );
                effects.notes.push((collection.as_str(), key));
            }
            // The drift check confirmed the row holds `precondition`, so it is
            // present and keeps its bound identity.
            KvResolvedMutation::Rewrite {
                collection,
                key,
                value,
                ttl_ms,
                expire_at_ms,
                precondition,
                expected_expire_at_ms: _,
            } => {
                let target = KvSearchTarget::new(did, tid, collection.as_str());
                let prior_entry = self.kv_put_undo_entry(target, key);
                self.kv_engine.rewrite_with_absolute_expiry(
                    crate::engine::kv::KvRewriteParams {
                        database_id: did,
                        tenant_id: tid,
                        collection: collection.as_str(),
                        key,
                        value,
                        ttl_ms: *ttl_ms,
                        now_ms,
                    },
                    *expire_at_ms,
                )?;
                undo.push(prior_entry);
                self.sync_kv_key_search(target, key, Some(undo))?;
                effects.puts += 1;
                effects.push_event(
                    collection.as_str(),
                    WriteOp::Update,
                    key,
                    Some(value),
                    Some(precondition.as_slice()),
                );
                effects.notes.push((collection.as_str(), key));
            }
            KvResolvedMutation::Delete {
                collection,
                key,
                precondition,
                expected_expire_at_ms: _,
            } => {
                let target = KvSearchTarget::new(did, tid, collection.as_str());
                let prior_entry = self.kv_delete_search_undo(target, key);
                let surrogate = self.kv_key_surrogate_for_search(target, key);
                self.kv_engine
                    .delete(did, tid, collection.as_str(), &[key.to_vec()], now_ms);
                if let Some(entry) = prior_entry {
                    undo.push(entry);
                }
                if let Some(s) = surrogate {
                    let sys_to = self.bitemporal_ordinal();
                    self.remove_kv_row_search(target, s, sys_to, Some(undo))?;
                }
                effects.deletes += 1;
                effects.push_event(
                    collection.as_str(),
                    WriteOp::Delete,
                    key,
                    None,
                    precondition.as_deref(),
                );
                effects.notes.push((collection.as_str(), key));
            }
            // No body change, so no event — matches the live handlers.
            KvResolvedMutation::Expire {
                collection,
                key,
                ttl_ms,
                resolved_now_ms,
                precondition: _,
            } => {
                let target = KvSearchTarget::new(did, tid, collection.as_str());
                let prior_entry = self.kv_put_undo_entry(target, key);
                let immediate_surrogate = if *ttl_ms == 0 {
                    self.kv_key_surrogate_for_search(target, key)
                } else {
                    None
                };
                self.kv_engine.expire_with_absolute_expiry(
                    did,
                    tid,
                    collection.as_str(),
                    key,
                    resolved_now_ms.saturating_add(*ttl_ms),
                );
                undo.push(prior_entry);
                if let Some(s) = immediate_surrogate {
                    let sys_to = self.bitemporal_ordinal();
                    self.remove_kv_row_search(target, s, sys_to, Some(undo))?;
                }
                effects.notes.push((collection.as_str(), key));
            }
            KvResolvedMutation::Persist {
                collection,
                key,
                precondition: _,
            } => {
                let target = KvSearchTarget::new(did, tid, collection.as_str());
                let prior_entry = self.kv_put_undo_entry(target, key);
                self.kv_engine
                    .persist(did, tid, collection.as_str(), key, now_ms);
                undo.push(prior_entry);
                effects.notes.push((collection.as_str(), key));
            }
            // An expiry is no row change event, as the local reap never was.
            // The reaped version ends at its expiry instant on every replica.
            KvResolvedMutation::Reap {
                collection,
                key,
                expire_at_ms,
            } => {
                let target = KvSearchTarget::new(did, tid, collection.as_str());
                let prior_entry = self.kv_delete_search_undo(target, key);
                let surrogate = self.kv_key_surrogate_for_search(target, key);
                if self
                    .kv_engine
                    .reap_due(did, tid, collection.as_str(), key, *expire_at_ms)
                    .is_some()
                {
                    if let Some(entry) = prior_entry {
                        undo.push(entry);
                    }
                    if let Some(s) = surrogate {
                        self.remove_kv_row_search(
                            target,
                            s,
                            kv_reap_ordinal(*expire_at_ms),
                            Some(undo),
                        )?;
                    }
                    effects.notes.push((collection.as_str(), key));
                }
            }
        }
        Ok(())
    }
}

#[cfg(test)]
#[path = "apply_tests.rs"]
mod tests;
