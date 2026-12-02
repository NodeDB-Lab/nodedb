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
use crate::data::executor::handlers::kv::rls::admit_kv_row;
use crate::data::executor::handlers::kv::search_index::{KvSearchTarget, kv_reap_ordinal};
use crate::data::executor::task::ExecutionTask;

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
            if current.as_deref() != mutation.precondition() {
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
                && let Err(error) = admit_kv_row(
                    rls_write_check,
                    value,
                    key,
                    tid,
                    collection.as_str(),
                    &self.crs_context(),
                )
            {
                return self.response_error(task, error);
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
        }

        for mutation in mutations {
            if let Err(e) = self.apply_kv_resolved_mutation(task, did, tid, mutation, now_ms) {
                return self.response_error(task, e);
            }
        }

        self.response_with_payload(task, response_payload.to_vec())
    }

    /// Apply one already-checked mutation and emit its change event. `old` on
    /// the event is the precondition the drift check just confirmed.
    fn apply_kv_resolved_mutation(
        &mut self,
        task: &ExecutionTask,
        did: u64,
        tid: u64,
        mutation: &KvResolvedMutation,
        now_ms: u64,
    ) -> Result<(), ErrorCode> {
        match mutation {
            KvResolvedMutation::Put {
                collection,
                key,
                value,
                ttl_ms,
                expire_at_ms,
                surrogate,
                precondition,
            } => {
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
                self.sync_kv_key_search(
                    KvSearchTarget::new(did, tid, collection.as_str()),
                    key,
                    None,
                )
                .map_err(ErrorCode::from)?;
                if let Some(ref m) = self.metrics {
                    m.record_kv_put();
                }
                let op = match precondition {
                    Some(_) => crate::event::WriteOp::Update,
                    None => crate::event::WriteOp::Insert,
                };
                self.emit_kv_write_event(
                    task,
                    collection.as_str(),
                    op,
                    key,
                    Some(value),
                    precondition.as_deref(),
                );
                self.note_kv_write(task, did, tid, collection.as_str(), key)
                    .map_err(ErrorCode::from)?;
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
            } => {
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
                self.sync_kv_key_search(
                    KvSearchTarget::new(did, tid, collection.as_str()),
                    key,
                    None,
                )
                .map_err(ErrorCode::from)?;
                if let Some(ref m) = self.metrics {
                    m.record_kv_put();
                }
                self.emit_kv_write_event(
                    task,
                    collection.as_str(),
                    crate::event::WriteOp::Update,
                    key,
                    Some(value),
                    Some(precondition.as_slice()),
                );
                self.note_kv_write(task, did, tid, collection.as_str(), key)
                    .map_err(ErrorCode::from)?;
            }
            KvResolvedMutation::Delete {
                collection,
                key,
                precondition,
            } => {
                let search_target = KvSearchTarget::new(did, tid, collection.as_str());
                let surrogate = self.kv_key_surrogate_for_search(search_target, key);
                self.kv_engine
                    .delete(did, tid, collection.as_str(), &[key.to_vec()], now_ms);
                if let Some(s) = surrogate {
                    let sys_to = self.bitemporal_ordinal();
                    self.remove_kv_row_search(search_target, s, sys_to, None)
                        .map_err(ErrorCode::from)?;
                }
                if let Some(ref m) = self.metrics {
                    m.record_kv_delete();
                }
                self.emit_kv_write_event(
                    task,
                    collection.as_str(),
                    crate::event::WriteOp::Delete,
                    key,
                    None,
                    precondition.as_deref(),
                );
                self.note_kv_write(task, did, tid, collection.as_str(), key)
                    .map_err(ErrorCode::from)?;
            }
            // No body change, so no event — matches the live handlers.
            KvResolvedMutation::Expire {
                collection,
                key,
                ttl_ms,
                resolved_now_ms,
                precondition: _,
            } => {
                let search_target = KvSearchTarget::new(did, tid, collection.as_str());
                let immediate_surrogate = if *ttl_ms == 0 {
                    self.kv_key_surrogate_for_search(search_target, key)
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
                if let Some(s) = immediate_surrogate {
                    let sys_to = self.bitemporal_ordinal();
                    self.remove_kv_row_search(search_target, s, sys_to, None)
                        .map_err(ErrorCode::from)?;
                }
                self.note_kv_write(task, did, tid, collection.as_str(), key)
                    .map_err(ErrorCode::from)?;
            }
            KvResolvedMutation::Persist {
                collection,
                key,
                precondition: _,
            } => {
                self.kv_engine.persist(did, tid, collection.as_str(), key);
                self.note_kv_write(task, did, tid, collection.as_str(), key)
                    .map_err(ErrorCode::from)?;
            }
            // An expiry is no row change event, as the local reap never was.
            // The reaped version ends at its expiry instant on every replica.
            KvResolvedMutation::Reap {
                collection,
                key,
                expire_at_ms,
            } => {
                let search_target = KvSearchTarget::new(did, tid, collection.as_str());
                let surrogate = self.kv_key_surrogate_for_search(search_target, key);
                if self
                    .kv_engine
                    .reap_due(did, tid, collection.as_str(), key, *expire_at_ms)
                    .is_some()
                {
                    if let Some(s) = surrogate {
                        self.remove_kv_row_search(
                            search_target,
                            s,
                            kv_reap_ordinal(*expire_at_ms),
                            None,
                        )
                        .map_err(ErrorCode::from)?;
                    }
                    self.note_kv_write(task, did, tid, collection.as_str(), key)
                        .map_err(ErrorCode::from)?;
                }
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use crate::bridge::envelope::Response;
    use crate::data::executor::core_loop::CoreLoop;
    use crate::data::executor::task::ExecutionTask;
    use std::sync::Arc;

    use nodedb_physical::physical_plan::{KvOp, KvResolveOutcome, KvResolvedMutation};
    use nodedb_types::{QualifiedCollection, RlsWriteCheck, Surrogate};

    use crate::bridge::envelope::{ErrorCode, PhysicalPlan, Status};
    use crate::types::{DatabaseId, TenantId, VShardId};

    const TID: u64 = 1;
    const COLLECTION: &str = "kv_resolved";

    struct CoreHarness {
        core: CoreLoop,
        _req_tx: nodedb_bridge::buffer::Producer<crate::bridge::dispatch::BridgeRequest>,
        _resp_rx: nodedb_bridge::buffer::Consumer<crate::bridge::dispatch::BridgeResponse>,
        _dir: tempfile::TempDir,
    }

    fn make_core() -> CoreHarness {
        use crate::bridge::dispatch::{BridgeRequest, BridgeResponse};
        use nodedb_bridge::buffer::RingBuffer;

        let dir = tempfile::tempdir().expect("tempdir");
        let (req_tx, req_rx) = RingBuffer::channel::<BridgeRequest>(64);
        let (resp_tx, resp_rx) = RingBuffer::channel::<BridgeResponse>(64);
        let core = CoreLoop::open(
            crate::data::executor::core_loop::CoreOpenParams::unencrypted(
                0,
                req_rx,
                resp_tx,
                dir.path(),
                Arc::new(nodedb_types::OrdinalClock::new()),
                crate::data::executor::core_loop::test_governor(),
            ),
        )
        .expect("open core");
        CoreHarness {
            core,
            _req_tx: req_tx,
            _resp_rx: resp_rx,
            _dir: dir,
        }
    }

    fn did() -> u64 {
        DatabaseId::DEFAULT.as_u64()
    }

    fn task() -> ExecutionTask {
        CoreLoop::replay_task(
            TenantId::new(TID),
            DatabaseId::DEFAULT,
            VShardId::new(0),
            PhysicalPlan::Kv(KvOp::Get {
                collection: QualifiedCollection::new(DatabaseId::DEFAULT, COLLECTION),
                key: b"seed".to_vec(),
                rls_filters: Vec::new(),
                surrogate_ceiling: None,
                system_time: nodedb_types::SystemTimeScope::Current,
            }),
            None,
        )
    }

    fn seed(core: &mut CoreLoop, collection: &str, key: &[u8], value: &[u8]) {
        core.kv_engine
            .put(crate::engine::kv::KvPutParams {
                database_id: did(),
                tenant_id: TID,
                collection,
                key,
                value,
                ttl_ms: 0,
                now_ms: crate::engine::kv::current_ms(),
                surrogate: crate::engine::kv::test_support::row_surrogate(key),
            })
            .expect("a bound row writes");
    }

    fn stored(core: &CoreLoop, collection: &str, key: &[u8]) -> Option<Vec<u8>> {
        core.kv_engine
            .get(did(), TID, collection, key, crate::engine::kv::current_ms())
    }

    /// A raw counter body: the decimal text of `v`.
    fn i64_bytes(v: i64) -> Vec<u8> {
        v.to_string().into_bytes()
    }

    /// Run the resolve handler and decode its outcome.
    fn resolve(h: &CoreHarness, op: &KvOp) -> KvResolveOutcome {
        let t = task();
        let resp = h.core.execute_kv_resolve_write(&t, did(), TID, op);
        assert_eq!(
            resp.status,
            Status::Ok,
            "resolve failed: {:?}",
            resp.error_code
        );
        zerompk::from_msgpack(resp.payload.as_bytes()).expect("decode resolve outcome")
    }

    /// Apply an already-resolved outcome, as a replica does.
    fn apply(h: &mut CoreHarness, outcome: &KvResolveOutcome) -> Response {
        let t = task();
        h.core.execute_kv_resolved_write(
            &t,
            did(),
            TID,
            &outcome.mutations,
            &outcome.response_payload,
            &RlsWriteCheck::decided_earlier_in_request(),
        )
    }

    fn incr_op(key: &[u8], delta: i64) -> KvOp {
        KvOp::Incr {
            declared_columns: nodedb_physical::physical_plan::KvDeclaredColumns::none(),
            collection: QualifiedCollection::new(DatabaseId::DEFAULT, COLLECTION),
            key: key.to_vec(),
            delta,
            ttl_ms: 0,
            surrogate: Surrogate::new(1),
            rls_write_check: RlsWriteCheck::already_decided_elsewhere(),
            shape: nodedb_physical::physical_plan::KvCounterShape::Raw,
        }
    }

    #[test]
    fn drifted_precondition_retries_and_mutates_nothing() {
        let mut h = make_core();
        seed(&mut h.core, COLLECTION, b"counter", &i64_bytes(5));

        let outcome = resolve(&h, &incr_op(b"counter", 3));

        // A concurrent write lands between the resolve and the apply.
        seed(&mut h.core, COLLECTION, b"counter", &i64_bytes(99));

        let resp = apply(&mut h, &outcome);
        assert_eq!(
            resp.error_code.as_deref(),
            Some(&ErrorCode::OllpRetryRequired),
            "a drifted precondition must yield OllpRetryRequired"
        );
        assert_eq!(
            stored(&h.core, COLLECTION, b"counter"),
            Some(i64_bytes(99)),
            "a refused apply must not mutate anything"
        );
    }

    #[test]
    fn drift_scan_refuses_before_the_first_mutation_applies() {
        let mut h = make_core();
        seed(&mut h.core, COLLECTION, b"a", &i64_bytes(1));
        seed(&mut h.core, COLLECTION, b"b", &i64_bytes(2));

        // Hand-built two-mutation write whose SECOND precondition is stale: the
        // first must not land either.
        let outcome = KvResolveOutcome {
            mutations: vec![
                KvResolvedMutation::Put {
                    collection: QualifiedCollection::new(DatabaseId::DEFAULT, COLLECTION),
                    key: b"a".to_vec(),
                    value: i64_bytes(10),
                    ttl_ms: 0,
                    expire_at_ms: 0,
                    surrogate: Surrogate::new(1),
                    precondition: Some(i64_bytes(1)),
                },
                KvResolvedMutation::Put {
                    collection: QualifiedCollection::new(DatabaseId::DEFAULT, COLLECTION),
                    key: b"b".to_vec(),
                    value: i64_bytes(20),
                    ttl_ms: 0,
                    expire_at_ms: 0,
                    surrogate: Surrogate::new(2),
                    precondition: Some(i64_bytes(777)),
                },
            ],
            response_payload: Vec::new(),
        };

        let resp = apply(&mut h, &outcome);
        assert_eq!(
            resp.error_code.as_deref(),
            Some(&ErrorCode::OllpRetryRequired)
        );
        assert_eq!(stored(&h.core, COLLECTION, b"a"), Some(i64_bytes(1)));
        assert_eq!(stored(&h.core, COLLECTION, b"b"), Some(i64_bytes(2)));
    }

    #[test]
    fn absent_key_precondition_requires_the_key_to_stay_absent() {
        let mut h = make_core();

        let outcome = KvResolveOutcome {
            mutations: vec![KvResolvedMutation::Put {
                collection: QualifiedCollection::new(DatabaseId::DEFAULT, COLLECTION),
                key: b"fresh".to_vec(),
                value: i64_bytes(1),
                ttl_ms: 0,
                expire_at_ms: 0,
                surrogate: Surrogate::new(1),
                precondition: None,
            }],
            response_payload: Vec::new(),
        };

        // Someone created the key first: absent-means-absent, so this drifts.
        seed(&mut h.core, COLLECTION, b"fresh", &i64_bytes(42));
        let resp = apply(&mut h, &outcome);
        assert_eq!(
            resp.error_code.as_deref(),
            Some(&ErrorCode::OllpRetryRequired)
        );
        assert_eq!(stored(&h.core, COLLECTION, b"fresh"), Some(i64_bytes(42)));
    }

    #[test]
    fn persist_on_an_absent_key_reports_not_found_at_apply() {
        let mut h = make_core();
        let outcome = KvResolveOutcome {
            mutations: vec![KvResolvedMutation::Persist {
                collection: QualifiedCollection::new(DatabaseId::DEFAULT, COLLECTION),
                key: b"gone".to_vec(),
                precondition: None,
            }],
            response_payload: Vec::new(),
        };
        let resp = apply(&mut h, &outcome);
        assert_eq!(resp.error_code.as_deref(), Some(&ErrorCode::NotFound));
    }

    fn reap(key: &[u8], expire_at_ms: u64) -> KvResolveOutcome {
        KvResolveOutcome {
            mutations: vec![KvResolvedMutation::Reap {
                collection: QualifiedCollection::new(DatabaseId::DEFAULT, COLLECTION),
                key: key.to_vec(),
                expire_at_ms,
            }],
            response_payload: Vec::new(),
        }
    }

    /// Put `key` at ordinal 100, expiring at `expire_at_ms`.
    fn put_expiring(core: &mut CoreLoop, key: &[u8], expire_at_ms: u64) {
        let scope = core.kv_engine.open_write_scope(Some(100));
        core.kv_engine
            .put_with_absolute_expiry(
                crate::engine::kv::KvPutParams {
                    database_id: did(),
                    tenant_id: TID,
                    collection: COLLECTION,
                    key,
                    value: b"v",
                    ttl_ms: 1,
                    now_ms: 1,
                    surrogate: crate::engine::kv::test_support::row_surrogate(key),
                },
                expire_at_ms,
            )
            .expect("a bound row writes");
        core.kv_engine.close_write_scope(scope);
    }

    /// A reap ends the entry whose expiry it names, at that expiry's last
    /// ordinal, whatever clock the apply reads.
    #[test]
    fn a_reap_ends_the_entry_it_names_at_its_expiry_instant() {
        let mut h = make_core();
        put_expiring(&mut h.core, b"s", 1_500);
        let resp = apply(&mut h, &reap(b"s", 1_500));
        assert_eq!(resp.status, Status::Ok, "{:?}", resp.error_code);
        let versions = h.core.kv_engine.get_at(
            did(),
            TID,
            COLLECTION,
            b"s",
            nodedb_types::SystemTimeScope::AsOf(1_499),
            u64::MAX,
        );
        assert!(
            versions.is_some(),
            "a cut before the expiry reads the value"
        );
        assert!(stored(&h.core, COLLECTION, b"s").is_none());
    }

    /// A reap of an expiry the key no longer holds is a no-op, never an
    /// error: a write replaced the TTL before the reap applied.
    #[test]
    fn a_reap_of_a_replaced_expiry_changes_nothing() {
        let mut h = make_core();
        put_expiring(&mut h.core, b"s", u64::MAX - 1);
        let resp = apply(&mut h, &reap(b"s", 1_500));
        assert_eq!(resp.status, Status::Ok, "{:?}", resp.error_code);
        assert_eq!(stored(&h.core, COLLECTION, b"s"), Some(b"v".to_vec()));
    }

    /// The drift check judges expiry at the instant the entry carries, not
    /// at the replica's clock: a replica whose clock passed the expiry still
    /// sees the value the proposer saw, and reaches the proposer's verdict.
    #[test]
    fn the_drift_check_judges_expiry_at_the_carried_instant() {
        let mut h = make_core();
        put_expiring(&mut h.core, b"s", 5_000);
        let outcome = KvResolveOutcome {
            mutations: vec![KvResolvedMutation::Delete {
                collection: QualifiedCollection::new(DatabaseId::DEFAULT, COLLECTION),
                key: b"s".to_vec(),
                precondition: Some(b"v".to_vec()),
            }],
            response_payload: Vec::new(),
        };
        let mut t = task();
        t.resolved_now_ms = Some(4_000);
        let resp = h.core.execute_kv_resolved_write(
            &t,
            did(),
            TID,
            &outcome.mutations,
            &outcome.response_payload,
            &RlsWriteCheck::decided_earlier_in_request(),
        );
        assert_eq!(resp.status, Status::Ok, "{:?}", resp.error_code);
    }
}
