// SPDX-License-Identifier: BUSL-1.1

//! Vector and full-text index removal, truncate, expiry reap, and replay
//! cleanup helpers for KV collections.

use std::collections::HashSet;

use nodedb_types::{StorageKey, Surrogate};

use super::search_index::KvSearchTarget;
use crate::bridge::envelope::Response;
use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::handlers::point::apply_put::VectorIndexDelta;
use crate::data::executor::handlers::transaction::undo::UndoEntry;
use crate::data::executor::handlers::transaction::undo::memory::abort_error;
use crate::data::executor::task::ExecutionTask;
use crate::engine::sparse::inverted::IndexDocScope;
use crate::types::{DatabaseId, TenantId};

/// System-time ordinal at which a KV TTL reap ends its version.
pub(in crate::data::executor) fn kv_reap_ordinal(expire_at_ms: u64) -> i64 {
    nodedb_types::ms_to_ordinal_upper(i64::try_from(expire_at_ms).unwrap_or(i64::MAX))
}

impl CoreLoop {
    /// Capture a pre-mutation `KvPut` undo entry for `key`.
    pub(in crate::data::executor) fn kv_put_undo_entry(
        &self,
        target: KvSearchTarget<'_>,
        key: &[u8],
    ) -> UndoEntry {
        UndoEntry::KvPut {
            collection: target.collection.to_string(),
            key: key.to_vec(),
            prior: self.kv_engine.stored_image(
                target.database_id,
                target.tid,
                target.collection,
                key,
            ),
        }
    }

    /// Capture the pre-mutation image of `key` into an undo log when `target`
    /// maintains vector or FTS indexes.
    pub(in crate::data::executor) fn begin_kv_search_undo(
        &self,
        target: KvSearchTarget<'_>,
        key: &[u8],
    ) -> Vec<UndoEntry> {
        if !self.kv_needs_search_index(target.database_id, target.tid, target.collection) {
            return Vec::new();
        }
        vec![self.kv_put_undo_entry(target, key)]
    }

    /// Capture one pre-mutation `KvPut` undo entry per distinct key in
    /// `entries` when `target` maintains vector or FTS indexes.
    pub(in crate::data::executor) fn begin_kv_batch_search_undo(
        &self,
        target: KvSearchTarget<'_>,
        entries: &[(Vec<u8>, Vec<u8>)],
    ) -> Vec<UndoEntry> {
        if !self.kv_needs_search_index(target.database_id, target.tid, target.collection) {
            return Vec::new();
        }
        let mut seen: HashSet<&[u8]> = HashSet::with_capacity(entries.len());
        let mut undo = Vec::with_capacity(entries.len());
        for (key, _) in entries {
            if seen.insert(key.as_slice()) {
                undo.push(self.kv_put_undo_entry(target, key));
            }
        }
        undo
    }

    /// Capture a pre-delete undo entry for `key` when `key` has a live row.
    pub(in crate::data::executor) fn kv_delete_search_undo(
        &self,
        target: KvSearchTarget<'_>,
        key: &[u8],
    ) -> Option<UndoEntry> {
        self.kv_engine
            .stored_image(target.database_id, target.tid, target.collection, key)
            .map(|prior| UndoEntry::KvDelete {
                collection: target.collection.to_string(),
                key: key.to_vec(),
                prior,
            })
    }

    /// Reverse `undo` and return `error` (or a rollback failure if undo failed).
    pub(in crate::data::executor) fn rollback_kv_error(
        &mut self,
        task: &ExecutionTask,
        did: u64,
        tid: u64,
        undo: Vec<UndoEntry>,
        error: crate::Error,
    ) -> Response {
        let rollback = self.undo_memory_effects(did, tid, undo);
        self.response_error(task, abort_error(error, rollback))
    }

    /// Maintain `target`'s search indexes for `key`, rolling back `undo` (and
    /// returning the error response) if search indexing fails.
    pub(in crate::data::executor) fn sync_kv_key_search_or_rollback(
        &mut self,
        task: &ExecutionTask,
        target: KvSearchTarget<'_>,
        key: &[u8],
        mut undo: Vec<UndoEntry>,
    ) -> Result<(), Response> {
        if !self.kv_needs_search_index(target.database_id, target.tid, target.collection) {
            return Ok(());
        }
        if let Err(e) = self.sync_kv_key_search(target, key, Some(&mut undo)) {
            return Err(self.rollback_kv_error(task, target.database_id, target.tid, undo, e));
        }
        Ok(())
    }

    /// Capture the live surrogate of `key` before a delete or reap when
    /// `target` maintains vector or FTS indexes.
    pub(in crate::data::executor) fn kv_key_surrogate_for_search(
        &self,
        target: KvSearchTarget<'_>,
        key: &[u8],
    ) -> Option<Surrogate> {
        if !self.kv_needs_search_index(target.database_id, target.tid, target.collection) {
            return None;
        }
        self.kv_engine
            .stored_image(target.database_id, target.tid, target.collection, key)
            .map(|img| img.surrogate)
            .filter(|&s| s != Surrogate::ZERO)
    }

    /// Capture every non-zero live surrogate of `target` before a truncate
    /// when `target` maintains vector or FTS indexes.
    pub(in crate::data::executor) fn kv_collection_surrogates_for_search(
        &self,
        target: KvSearchTarget<'_>,
    ) -> Vec<Surrogate> {
        if !self.kv_needs_search_index(target.database_id, target.tid, target.collection) {
            return Vec::new();
        }
        let mut surrogates: Vec<Surrogate> = self
            .kv_engine
            .export_collection(target.database_id, target.tid, target.collection)
            .into_iter()
            .map(|entry| entry.surrogate)
            .filter(|&s| s != Surrogate::ZERO)
            .collect();
        surrogates.sort_unstable();
        surrogates.dedup();
        surrogates
    }

    /// Remove one KV row's surrogate from FTS and every vector index covering
    /// `target.collection`.
    pub(in crate::data::executor) fn remove_kv_row_search(
        &mut self,
        target: KvSearchTarget<'_>,
        surrogate: Surrogate,
        sys_to: i64,
        mut undo: Option<&mut Vec<UndoEntry>>,
    ) -> crate::Result<()> {
        let KvSearchTarget {
            database_id,
            tid,
            collection,
        } = target;
        if surrogate == Surrogate::ZERO {
            return Ok(());
        }

        if self.removal_touches_text(database_id, tid, collection) {
            if let Some(log) = undo.as_deref_mut() {
                log.extend(self.capture_fts_doc_undo(
                    DatabaseId::new(database_id),
                    tid,
                    collection,
                    surrogate,
                    None,
                    None,
                )?);
            }
            let txn = self.sparse.begin_write()?;
            self.inverted.remove_document_in_txn(
                &txn,
                IndexDocScope {
                    database_id,
                    tid: TenantId::new(tid),
                    collection,
                    surrogate,
                    ordinal: sys_to,
                },
            )?;
            txn.commit().map_err(|e| crate::Error::Storage {
                engine: "inverted".into(),
                detail: format!("kv fts remove commit ({collection}): {e}"),
            })?;
        }

        let db = DatabaseId::new(database_id);
        let tenant = TenantId::new(tid);
        let prefix = format!("{collection}:");
        let mut fields: Vec<String> = self
            .vector_collections
            .keys()
            .filter_map(|(d, t, key)| {
                if *d != db || *t != tenant {
                    return None;
                }
                if key == collection {
                    Some(String::new())
                } else {
                    key.strip_prefix(&prefix).map(str::to_string)
                }
            })
            .collect();
        fields.sort_unstable();
        fields.dedup();

        let storage_key = StorageKey::for_surrogate(surrogate);
        let mut removed: Vec<VectorIndexDelta> = Vec::new();
        for field in fields {
            if let Some(delta) = self.remove_document_vector_index_field(
                database_id,
                tid,
                collection,
                &field,
                storage_key,
                sys_to,
            ) {
                removed.push(delta);
            }
        }
        removed.extend(self.end_document_multi_vectors(
            database_id,
            tid,
            collection,
            storage_key,
            sys_to,
        ));
        if !removed.is_empty() {
            self.checkpoint_coordinator
                .mark_dirty("vector", removed.len());
            if let Some(log) = undo {
                log.extend(removed.into_iter().map(VectorIndexDelta::into_delete_undo));
            }
        }
        Ok(())
    }

    /// Remove a batch of surrogates from vector and FTS indexes for
    /// `target.collection`.
    pub(in crate::data::executor) fn truncate_kv_search(
        &mut self,
        target: KvSearchTarget<'_>,
        surrogates: &[Surrogate],
        sys_to: i64,
        mut undo: Option<&mut Vec<UndoEntry>>,
    ) -> crate::Result<()> {
        for &surrogate in surrogates {
            self.remove_kv_row_search(target, surrogate, sys_to, undo.as_deref_mut())?;
        }
        Ok(())
    }

    /// Replay / committed-redo wrapper around [`Self::remove_kv_row_search`].
    pub(in crate::data::executor) fn remove_kv_row_search_replay(
        &mut self,
        target: KvSearchTarget<'_>,
        surrogate: Surrogate,
        sys_to: i64,
        record_lsn: u64,
    ) {
        if surrogate == Surrogate::ZERO {
            return;
        }
        let recording = self.recording_redo_undo();
        let mut undo = Vec::new();
        let res =
            self.remove_kv_row_search(target, surrogate, sys_to, recording.then_some(&mut undo));
        if recording {
            self.record_redo_undo(undo);
        }
        if let Err(e) = res {
            self.handle_kv_search_replay_error(target.collection, "search_remove", record_lsn, e);
        }
    }

    /// Replay / committed-redo wrapper around [`Self::truncate_kv_search`].
    pub(in crate::data::executor) fn truncate_kv_search_replay(
        &mut self,
        target: KvSearchTarget<'_>,
        surrogates: &[Surrogate],
        sys_to: i64,
        record_lsn: u64,
    ) {
        if surrogates.is_empty() {
            return;
        }
        let recording = self.recording_redo_undo();
        let mut undo = Vec::new();
        let res =
            self.truncate_kv_search(target, surrogates, sys_to, recording.then_some(&mut undo));
        if recording {
            self.record_redo_undo(undo);
        }
        if let Err(e) = res {
            self.handle_kv_search_replay_error(target.collection, "search_truncate", record_lsn, e);
        }
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::sync::Arc;

    use nodedb_physical::physical_plan::{
        KvBatchIntent, KvCounterShape, KvOp, KvResolvedMutation, TransferAmount, UpdateValue,
    };
    use nodedb_types::{QualifiedCollection, RlsWriteCheck, Surrogate, Value};

    use crate::bridge::envelope::{PhysicalPlan, Status};
    use crate::data::executor::core_loop::CoreLoop;
    use crate::data::executor::handlers::kv::atomic::KvAtomicCtx;
    use crate::data::executor::handlers::kv::batch_put::KvBatchPutArgs;
    use crate::data::executor::handlers::kv::crud::{
        KvInsertOnConflictUpdateParams, KvWriteParams,
    };
    use crate::data::executor::handlers::kv::field::KvFieldSetArgs;
    use crate::data::executor::handlers::kv::transfer::{TransferItemParams, TransferParams};
    use crate::data::executor::task::ExecutionTask;
    use crate::engine::kv::current_ms;
    use crate::engine::vector::hnsw::HnswParams;
    use crate::event::bus::{EventConsumerRx, create_event_bus_with_capacity};
    use crate::types::{DatabaseId, TenantId, VShardId};

    const TID: u64 = 1;
    const COLL: &str = "kv_vec";
    const DEST_COLL: &str = "kv_vec_dest";

    struct Harness {
        core: CoreLoop,
        events: EventConsumerRx,
        _req_tx: nodedb_bridge::buffer::Producer<crate::bridge::dispatch::BridgeRequest>,
        _resp_rx: nodedb_bridge::buffer::Consumer<crate::bridge::dispatch::BridgeResponse>,
        _dir: tempfile::TempDir,
    }

    fn make_core() -> Harness {
        use crate::bridge::dispatch::{BridgeRequest, BridgeResponse};
        use nodedb_bridge::buffer::RingBuffer;

        let dir = tempfile::tempdir().expect("tempdir");
        let (req_tx, req_rx) = RingBuffer::channel::<BridgeRequest>(64);
        let (resp_tx, resp_rx) = RingBuffer::channel::<BridgeResponse>(64);
        let mut core = CoreLoop::open(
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
        let (mut producers, mut consumers) = create_event_bus_with_capacity(1, 64);
        core.set_event_producer(producers.pop().expect("producer"));
        Harness {
            core,
            events: consumers.pop().expect("consumer"),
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
                collection: QualifiedCollection::new(DatabaseId::DEFAULT, COLL),
                key: b"seed".to_vec(),
                rls_filters: Vec::new(),
                surrogate_ceiling: None,
                system_time: nodedb_types::SystemTimeScope::Current,
            }),
            None,
        )
    }

    fn doc_body(fields: &[(&str, Value)]) -> Vec<u8> {
        let map: HashMap<String, Value> = fields
            .iter()
            .map(|(k, v)| ((*k).to_string(), v.clone()))
            .collect();
        nodedb_types::value_to_msgpack(&Value::Object(map)).expect("encode body")
    }

    fn vec_val(floats: &[f32]) -> Value {
        Value::Array(floats.iter().map(|&f| Value::Float(f as f64)).collect())
    }

    fn register_vector_field(core: &mut CoreLoop, collection: &str, field: &str) {
        core.vector_params.insert(
            (
                DatabaseId::DEFAULT,
                TenantId::new(TID),
                format!("{collection}:{field}"),
            ),
            HnswParams::default(),
        );
    }

    fn vec_live_count(core: &CoreLoop, collection: &str, field: &str) -> usize {
        let key = CoreLoop::vector_index_key(did(), TID, collection, field);
        core.vector_collections
            .get(&key)
            .map(|c| c.live_count())
            .unwrap_or(0)
    }

    /// Initialize `collection`'s `emb` vector index at dim 3 using `seed`.
    fn init_dim3_index(h: &mut Harness, collection: &str, seed_key: &[u8]) {
        register_vector_field(&mut h.core, collection, "emb");
        let body = doc_body(&[
            ("n", Value::Integer(10)),
            ("bal", Value::Integer(100)),
            ("label", Value::String("seed".into())),
            ("emb", vec_val(&[1.0, 2.0, 3.0])),
        ]);
        let t = task();
        let resp = h.core.execute_kv_put(
            &t,
            KvWriteParams {
                did: did(),
                tid: TID,
                collection,
                key: seed_key,
                value: &body,
                ttl_ms: 0,
                surrogate: Surrogate::new(100),
                rls_write_check: &RlsWriteCheck::NoPolicyApplies,
                returning: None,
                rls_filters: &[],
            },
        );
        assert_eq!(resp.status, Status::Ok, "{:?}", resp.error_code);
        assert!(h.events.try_recv().is_some());
        assert_eq!(vec_live_count(&h.core, collection, "emb"), 1);
    }

    fn drain_events(events: &mut EventConsumerRx) -> usize {
        let mut count = 0;
        while events.try_recv().is_some() {
            count += 1;
        }
        count
    }

    #[test]
    fn failing_vector_search_sync_rolls_back_single_and_batch_kv_writes() {
        let mut h = make_core();
        init_dim3_index(&mut h, COLL, b"seed");
        let t = task();
        let check = RlsWriteCheck::already_decided_elsewhere();

        let good_k1 = doc_body(&[
            ("label", Value::String("v1".into())),
            ("emb", vec_val(&[0.5, 0.5, 0.5])),
        ]);
        let bad_2d = doc_body(&[
            ("label", Value::String("bad".into())),
            ("emb", vec_val(&[1.0, 2.0])),
        ]);

        // Seed k1 via put so overwrites and deletes can be checked against it.
        let r = h.core.execute_kv_put(
            &t,
            KvWriteParams {
                did: did(),
                tid: TID,
                collection: COLL,
                key: b"k1",
                value: &good_k1,
                ttl_ms: 0,
                surrogate: Surrogate::new(101),
                rls_write_check: &check,
                returning: None,
                rls_filters: &[],
            },
        );
        assert_eq!(r.status, Status::Ok);
        drain_events(&mut h.events);
        let k1_image_before = h.core.kv_engine.stored_image(did(), TID, COLL, b"k1");
        let k1_ord_before = h.core.kv_engine.key_newest_ordinal(did(), TID, COLL, b"k1");
        assert_eq!(vec_live_count(&h.core, COLL, "emb"), 2);

        // 1) execute_kv_put overwrite fails dim check -> k1 untouched, zero events.
        let r = h.core.execute_kv_put(
            &t,
            KvWriteParams {
                did: did(),
                tid: TID,
                collection: COLL,
                key: b"k1",
                value: &bad_2d,
                ttl_ms: 0,
                surrogate: Surrogate::new(101),
                rls_write_check: &check,
                returning: None,
                rls_filters: &[],
            },
        );
        assert_eq!(r.status, Status::Error);
        assert_eq!(
            h.core.kv_engine.stored_image(did(), TID, COLL, b"k1"),
            k1_image_before
        );
        assert_eq!(
            h.core.kv_engine.key_newest_ordinal(did(), TID, COLL, b"k1"),
            k1_ord_before
        );
        assert_eq!(vec_live_count(&h.core, COLL, "emb"), 2);
        assert_eq!(drain_events(&mut h.events), 0);

        // 2) execute_kv_insert and execute_kv_insert_if_absent on absent key -> stays absent.
        let r = h.core.execute_kv_insert(
            &t,
            KvWriteParams {
                did: did(),
                tid: TID,
                collection: COLL,
                key: b"k_ins",
                value: &bad_2d,
                ttl_ms: 0,
                surrogate: Surrogate::new(102),
                rls_write_check: &check,
                returning: None,
                rls_filters: &[],
            },
        );
        assert_eq!(r.status, Status::Error);
        assert!(
            h.core
                .kv_engine
                .stored_image(did(), TID, COLL, b"k_ins")
                .is_none()
        );
        assert_eq!(
            h.core
                .kv_engine
                .key_newest_ordinal(did(), TID, COLL, b"k_ins"),
            None
        );
        assert_eq!(drain_events(&mut h.events), 0);

        let r = h.core.execute_kv_insert_if_absent(
            &t,
            KvWriteParams {
                did: did(),
                tid: TID,
                collection: COLL,
                key: b"k_abs",
                value: &bad_2d,
                ttl_ms: 0,
                surrogate: Surrogate::new(103),
                rls_write_check: &check,
                returning: None,
                rls_filters: &[],
            },
        );
        assert_eq!(r.status, Status::Error);
        assert!(
            h.core
                .kv_engine
                .stored_image(did(), TID, COLL, b"k_abs")
                .is_none()
        );
        assert_eq!(drain_events(&mut h.events), 0);

        // 3) execute_kv_insert_on_conflict_update -> merges emb=[1,2] onto k1 -> fails -> k1 restored.
        let emb_2d_encoded = nodedb_types::value_to_msgpack(&vec_val(&[1.0, 2.0])).expect("enc");
        let r = h.core.execute_kv_insert_on_conflict_update(
            &t,
            KvInsertOnConflictUpdateParams {
                did: did(),
                tid: TID,
                collection: COLL,
                key: b"k1",
                value: &good_k1,
                ttl_ms: 0,
                updates: &[(
                    "emb".to_string(),
                    UpdateValue::Literal(emb_2d_encoded.clone()),
                )],
                surrogate: Surrogate::new(101),
                rls_write_check: &check,
                returning: None,
                rls_filters: &[],
                declared: &[],
            },
        );
        assert_eq!(r.status, Status::Error);
        assert_eq!(
            h.core.kv_engine.stored_image(did(), TID, COLL, b"k1"),
            k1_image_before
        );
        assert_eq!(drain_events(&mut h.events), 0);

        // 4) execute_kv_field_set -> updates k1's emb to 2D -> fails -> k1 restored.
        let r = h.core.execute_kv_field_set(
            KvAtomicCtx {
                task: &t,
                did: did(),
                tid: TID,
                collection: COLL,
                key: b"k1",
                surrogate: Surrogate::new(101),
                rls_write_check: &check,
                declared: &[],
            },
            KvFieldSetArgs {
                updates: &[(
                    "emb".to_string(),
                    nodedb_physical::physical_plan::UpdateValue::Literal(emb_2d_encoded),
                )],
                if_present: true,
                returning: None,
                rls_filters: &[],
            },
        );
        assert_eq!(r.status, Status::Error);
        assert_eq!(
            h.core.kv_engine.stored_image(did(), TID, COLL, b"k1"),
            k1_image_before
        );
        assert_eq!(vec_live_count(&h.core, COLL, "emb"), 2);
        assert_eq!(drain_events(&mut h.events), 0);

        // 5) execute_kv_batch_put -> 1st valid row + 2nd invalid 2D row -> BOTH rolled back.
        let good_k2 = doc_body(&[("emb", vec_val(&[0.1, 0.2, 0.3]))]);
        let r = h.core.execute_kv_batch_put(
            &t,
            KvBatchPutArgs {
                did: did(),
                tid: TID,
                collection: COLL,
                entries: &[
                    (b"k_batch_ok".to_vec(), good_k2),
                    (b"k_batch_bad".to_vec(), bad_2d),
                ],
                entry_ttls_ms: &[],
                intent: &KvBatchIntent::Put,
                surrogates: &[Surrogate::new(104), Surrogate::new(105)],
                rls_write_check: &check,
                returning: None,
                rls_filters: &[],
                declared: &[],
            },
        );
        assert_eq!(r.status, Status::Error);
        assert!(
            h.core
                .kv_engine
                .stored_image(did(), TID, COLL, b"k_batch_ok")
                .is_none()
        );
        assert!(
            h.core
                .kv_engine
                .stored_image(did(), TID, COLL, b"k_batch_bad")
                .is_none()
        );
        assert_eq!(vec_live_count(&h.core, COLL, "emb"), 2);
        assert_eq!(drain_events(&mut h.events), 0);
    }

    #[test]
    fn failing_vector_search_sync_rolls_back_atomic_transfer_and_resolved_write() {
        let mut h = make_core();
        let t = task();
        let check = RlsWriteCheck::already_decided_elsewhere();

        // Seed a typed row with a 2D vector BEFORE registering COLL's dim-3 index.
        let legacy_bad = doc_body(&[
            ("bal", Value::Integer(50)),
            ("score", Value::Float(1.5)),
            ("label", Value::String("old".into())),
            ("emb", vec_val(&[1.0, 2.0])),
        ]);
        h.core
            .kv_engine
            .put(crate::engine::kv::KvPutParams {
                database_id: did(),
                tenant_id: TID,
                collection: COLL,
                key: b"legacy",
                value: &legacy_bad,
                ttl_ms: 0,
                now_ms: current_ms(),
                surrogate: Surrogate::new(110),
            })
            .expect("seed legacy row");
        let legacy_before = h.core.kv_engine.stored_image(did(), TID, COLL, b"legacy");

        // Now initialize dim-3 index on COLL via a second key.
        init_dim3_index(&mut h, COLL, b"seed");
        let seed_before = h.core.kv_engine.stored_image(did(), TID, COLL, b"seed");

        // 1) execute_kv_incr on `legacy` bumps `bal` -> search sync fails on 2D `emb` -> rolled back.
        let r = h.core.execute_kv_incr(
            KvAtomicCtx {
                task: &t,
                did: did(),
                tid: TID,
                collection: COLL,
                key: b"legacy",
                surrogate: Surrogate::new(110),
                rls_write_check: &check,
                declared: &[],
            },
            5,
            0,
            nodedb_physical::physical_plan::KvTtlMode::Preserve,
            &KvCounterShape::Raw,
        );
        assert_eq!(r.status, Status::Error);
        assert_eq!(
            h.core.kv_engine.stored_image(did(), TID, COLL, b"legacy"),
            legacy_before
        );
        assert_eq!(drain_events(&mut h.events), 0);

        let r = h.core.execute_kv_incr_float(
            KvAtomicCtx {
                task: &t,
                did: did(),
                tid: TID,
                collection: COLL,
                key: b"legacy",
                surrogate: Surrogate::new(110),
                rls_write_check: &check,
                declared: &[],
            },
            "0.5",
            &KvCounterShape::Raw,
        );
        assert_eq!(r.status, Status::Error);
        assert_eq!(
            h.core.kv_engine.stored_image(did(), TID, COLL, b"legacy"),
            legacy_before
        );
        assert_eq!(drain_events(&mut h.events), 0);

        // 2) execute_kv_cas & execute_kv_getset on `legacy` fail dim check -> `legacy` untouched.
        let r = h.core.execute_kv_cas(
            KvAtomicCtx {
                task: &t,
                did: did(),
                tid: TID,
                collection: COLL,
                key: b"legacy",
                surrogate: Surrogate::new(110),
                rls_write_check: &check,
                declared: &[],
            },
            b"old",
            b"new",
        );
        assert_eq!(r.status, Status::Error);
        assert_eq!(
            h.core.kv_engine.stored_image(did(), TID, COLL, b"legacy"),
            legacy_before
        );
        assert_eq!(drain_events(&mut h.events), 0);

        let r = h.core.execute_kv_getset(
            KvAtomicCtx {
                task: &t,
                did: did(),
                tid: TID,
                collection: COLL,
                key: b"legacy",
                surrogate: Surrogate::new(110),
                rls_write_check: &check,
                declared: &[],
            },
            b"new2",
            &[],
        );
        assert_eq!(r.status, Status::Error);
        assert_eq!(
            h.core.kv_engine.stored_image(did(), TID, COLL, b"legacy"),
            legacy_before
        );
        assert_eq!(drain_events(&mut h.events), 0);

        // 3) execute_kv_transfer (`seed` 3D -> `legacy` 2D): leg 1 succeeds, leg 2 fails -> both rolled back.
        let r = h.core.execute_kv_transfer(
            &t,
            TransferParams {
                did: did(),
                tid: TID,
                collection: COLL,
                source_key: b"seed",
                dest_key: b"legacy",
                field: "bal",
                amount: TransferAmount::Float(10.0),
                debit_surrogate: Surrogate::new(100),
                credit_surrogate: Surrogate::new(110),
                rls_write_check: &check,
                declared: &[],
            },
        );
        assert_eq!(r.status, Status::Error);
        assert_eq!(
            h.core.kv_engine.stored_image(did(), TID, COLL, b"seed"),
            seed_before
        );
        assert_eq!(
            h.core.kv_engine.stored_image(did(), TID, COLL, b"legacy"),
            legacy_before
        );
        assert_eq!(vec_live_count(&h.core, COLL, "emb"), 1);
        assert_eq!(drain_events(&mut h.events), 0);

        // 4) execute_kv_transfer_item (`SRC_2D` -> `COLL` 3D): source delete+search-remove rolled back.
        const SRC_2D: &str = "kv_vec_src_2d";
        register_vector_field(&mut h.core, SRC_2D, "emb");
        let item_2d = doc_body(&[("emb", vec_val(&[1.0, 2.0]))]);
        let r = h.core.execute_kv_put(
            &t,
            KvWriteParams {
                did: did(),
                tid: TID,
                collection: SRC_2D,
                key: b"item",
                value: &item_2d,
                ttl_ms: 0,
                surrogate: Surrogate::new(120),
                rls_write_check: &check,
                returning: None,
                rls_filters: &[],
            },
        );
        assert_eq!(r.status, Status::Ok);
        drain_events(&mut h.events);
        let item_before = h.core.kv_engine.stored_image(did(), TID, SRC_2D, b"item");

        let r = h.core.execute_kv_transfer_item(
            &t,
            TransferItemParams {
                did: did(),
                tid: TID,
                source_collection: SRC_2D,
                dest_collection: COLL,
                item_key: b"item",
                dest_key: b"moved_item",
                surrogate: Surrogate::new(121),
                source_rls_write_check: &check,
                dest_rls_write_check: &check,
                declared: &[],
            },
        );
        assert_eq!(r.status, Status::Error);
        assert_eq!(
            h.core.kv_engine.stored_image(did(), TID, SRC_2D, b"item"),
            item_before
        );
        assert!(
            h.core
                .kv_engine
                .stored_image(did(), TID, COLL, b"moved_item")
                .is_none()
        );
        assert_eq!(vec_live_count(&h.core, SRC_2D, "emb"), 1);
        assert_eq!(vec_live_count(&h.core, COLL, "emb"), 1);
        assert_eq!(drain_events(&mut h.events), 0);

        // 5) execute_kv_resolved_write multi-mutation batch: 1st Put valid, 2nd Put bad 2D -> both rolled back.
        init_dim3_index(&mut h, DEST_COLL, b"dseed");
        let r = h.core.execute_kv_resolved_write(
            &t,
            did(),
            TID,
            &[
                KvResolvedMutation::Put {
                    collection: QualifiedCollection::new(DatabaseId::DEFAULT, COLL),
                    key: b"res_ok".to_vec(),
                    value: doc_body(&[("emb", vec_val(&[0.2, 0.3, 0.4]))]),
                    ttl_ms: 0,
                    expire_at_ms: 0,
                    surrogate: Surrogate::new(130),
                    precondition: None,
                },
                KvResolvedMutation::Put {
                    collection: QualifiedCollection::new(DatabaseId::DEFAULT, DEST_COLL),
                    key: b"res_bad".to_vec(),
                    value: item_2d,
                    ttl_ms: 0,
                    expire_at_ms: 0,
                    surrogate: Surrogate::new(131),
                    precondition: None,
                },
            ],
            &[],
            &check,
        );
        assert_eq!(r.status, Status::Error);
        assert!(
            h.core
                .kv_engine
                .stored_image(did(), TID, COLL, b"res_ok")
                .is_none()
        );
        assert!(
            h.core
                .kv_engine
                .stored_image(did(), TID, DEST_COLL, b"res_bad")
                .is_none()
        );
        assert_eq!(vec_live_count(&h.core, COLL, "emb"), 1);
        assert_eq!(vec_live_count(&h.core, DEST_COLL, "emb"), 1);
        assert_eq!(drain_events(&mut h.events), 0);
    }
}
