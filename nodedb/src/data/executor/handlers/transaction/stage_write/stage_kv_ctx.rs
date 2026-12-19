// SPDX-License-Identifier: BUSL-1.1

//! Collision-free slot and planner-surrogate resolution for KV staging.

use nodedb_types::Surrogate;

use super::context::StageCtx;
use super::stage_kv::kv_row_identity;
use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::handlers::transaction::overlay::Staged;
use crate::data::executor::task::ExecutionTask;
use crate::types::{DatabaseId, TenantId, TxnId};

impl CoreLoop {
    /// Build a [`StageCtx`] for a KV key using its existing overlay slot if
    /// already staged, else its non-zero planner or base surrogate when free,
    /// else a freshly allocated collision-free slot. Never discards a valid
    /// `planner_surrogate`: records it on `ctx.wal_surrogate` whenever non-zero
    /// so `resolve::kv` writes the exact planned surrogate into the WAL.
    pub(super) fn kv_stage_ctx_resolved<'a>(
        &mut self,
        task: &'a ExecutionTask,
        tid: u64,
        txn_id: TxnId,
        collection: &'a str,
        key: &[u8],
        planner_surrogate: Option<Surrogate>,
    ) -> crate::Result<StageCtx<'a>> {
        let doc_id = kv_row_identity(key);
        let coll_key = (
            task.request.database_id,
            TenantId::new(tid),
            collection.to_string(),
        );
        let valid_planner = planner_surrogate.filter(|s| s.as_u32() != 0);
        let bound = match self.txn_overlays.get(&txn_id) {
            Some(overlay) => overlay.surrogate_for_doc_id(&coll_key, &doc_id)?,
            None => None,
        };
        let slot = match bound {
            Some(existing) => existing,
            None => {
                let candidate = match valid_planner {
                    Some(ps) => Some(ps.0),
                    None => self
                        .kv_engine
                        .get_with_surrogate(
                            task.request.database_id.as_u64(),
                            tid,
                            collection,
                            key,
                            self.kv_read_now_ms(),
                        )
                        .map(|(_, s)| s.0)
                        .filter(|&s| s != 0),
                };
                let occupied = match candidate {
                    Some(c) => self
                        .txn_overlays
                        .get(&txn_id)
                        .map(|overlay| overlay.slot_occupied(&coll_key, c))
                        .transpose()?
                        .unwrap_or(false),
                    None => true,
                };
                match candidate {
                    Some(c) if !occupied => c,
                    _ => self.txn_overlay_mut(txn_id).allocate_slot(&coll_key)?,
                }
            }
        };
        let mut ctx = StageCtx::new(task, tid, txn_id, collection, doc_id, Surrogate::new(slot));
        if let Some(ps) = valid_planner {
            ctx = ctx.with_wal_surrogate(ps);
        }
        Ok(ctx)
    }

    /// Reallocate `dest`'s staging slot when staging two distinct keys from the
    /// same collection together and both initially resolved to one slot.
    pub(super) fn disambiguate_dest_kv_ctx(
        &mut self,
        source_ctx: &StageCtx<'_>,
        source_key: &[u8],
        dest_ctx: &mut StageCtx<'_>,
        dest_key: &[u8],
        planner_surrogate: Surrogate,
    ) -> crate::Result<()> {
        if source_ctx.coll_key == dest_ctx.coll_key
            && source_key != dest_key
            && dest_ctx.surrogate == source_ctx.surrogate
        {
            let slot = self
                .txn_overlay_mut(dest_ctx.txn_id)
                .allocate_slot(&dest_ctx.coll_key)?;
            dest_ctx.wal_surrogate = (planner_surrogate.as_u32() != 0)
                .then_some(planner_surrogate)
                .or(dest_ctx.wal_surrogate);
            dest_ctx.surrogate = Surrogate::new(slot);
        }
        Ok(())
    }

    /// Resolve the current KV body for `key` under BASE ∪ OVERLAY without
    /// allocating an overlay slot.
    pub(super) fn kv_resolve_current_by_id(
        &self,
        txn_id: TxnId,
        coll_key: &(DatabaseId, TenantId, String),
        key: &[u8],
    ) -> crate::Result<Option<Vec<u8>>> {
        let doc_id = kv_row_identity(key);
        let staged = match self.txn_overlays.get(&txn_id) {
            Some(o) => o
                .get_by_doc_id(coll_key, &doc_id)?
                .map(std::borrow::Cow::into_owned),
            None => None,
        };
        Ok(match staged {
            Some(Staged::Put(body)) => Some(body),
            Some(Staged::Tombstone) => None,
            None if !self.stage_base_visible(txn_id, coll_key) => None,
            None => {
                let now_ms = self.kv_read_now_ms();
                self.kv_engine.get(
                    coll_key.0.as_u64(),
                    coll_key.1.as_u64(),
                    coll_key.2.as_str(),
                    key,
                    now_ms,
                )
            }
        })
    }

    /// Resolve a collision-free overlay slot for a staged KV delete or
    /// predicate mutation of `key`, returning `None` when the key is absent
    /// under BASE ∪ OVERLAY. Also returns the base row's non-zero WAL surrogate
    /// when remapped onto a fresh synthetic slot.
    pub(super) fn resolve_kv_stage_slot(
        &mut self,
        txn_id: TxnId,
        coll_key: &(DatabaseId, TenantId, String),
        key: &[u8],
    ) -> crate::Result<Option<(Surrogate, Option<u32>)>> {
        let doc_id = kv_row_identity(key);
        let base_visible;
        let mut existing_slot = None;
        let staged = match self.txn_overlays.get(&txn_id) {
            Some(o) => {
                base_visible = o.base_visible(coll_key);
                match o.surrogate_for_doc_id(coll_key, &doc_id)? {
                    Some(slot) => {
                        existing_slot = Some(slot);
                        o.get(coll_key, slot)?
                            .map(|value| (slot, value.into_owned()))
                    }
                    None => None,
                }
            }
            None => {
                base_visible = true;
                None
            }
        };
        match staged {
            Some((slot, Staged::Put(_))) => Ok(Some((Surrogate::new(slot), None))),
            Some((_, Staged::Tombstone)) => Ok(None),
            None if !base_visible => Ok(None),
            None => {
                let Some((_, base_s)) = self.kv_engine.get_with_surrogate(
                    coll_key.0.as_u64(),
                    coll_key.1.as_u64(),
                    coll_key.2.as_str(),
                    key,
                    self.kv_read_now_ms(),
                ) else {
                    return Ok(None);
                };
                if let Some(slot) = existing_slot {
                    let wal_surrogate =
                        (base_s.as_u32() != 0 && base_s.0 != slot).then_some(base_s.0);
                    return Ok(Some((Surrogate::new(slot), wal_surrogate)));
                }
                let occupied = if base_s.as_u32() == 0 {
                    true
                } else {
                    self.txn_overlays
                        .get(&txn_id)
                        .map(|o| o.slot_occupied(coll_key, base_s.0))
                        .transpose()?
                        .unwrap_or(false)
                };
                if !occupied {
                    return Ok(Some((base_s, None)));
                }
                let slot = self.txn_overlay_mut(txn_id).allocate_slot(coll_key)?;
                let wal_surrogate = (base_s.as_u32() != 0).then_some(base_s.0);
                Ok(Some((Surrogate::new(slot), wal_surrogate)))
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::time::{Duration, Instant};

    use nodedb_physical::physical_plan::{
        DocumentOp, KvBatchIntent, KvCounterShape, KvDeclaredColumns, KvOp, PhysicalPlan,
        TransferAmount, UpdateValue,
    };
    use nodedb_types::{DatabaseId, QualifiedCollection, RlsWriteCheck, Surrogate, Value};

    use super::*;
    use crate::bridge::envelope::{Admission, ExemptReason, Priority, Request, Status};
    use crate::data::executor::core_loop::tests::make_core_with_dir;
    use crate::data::executor::wal_replay::kv_put::KvPutTuple;
    use crate::types::*;
    use crate::wal::RedoRecord;

    const TID: u64 = 1;

    fn make_task() -> ExecutionTask {
        let plan = PhysicalPlan::Document(DocumentOp::PointGet {
            collection: QualifiedCollection::new(DatabaseId::DEFAULT, "x"),
            document_id: "y".into(),
            surrogate: None,
            pk_bytes: Vec::new(),
            rls_filters: Vec::new(),
            system_time: nodedb_types::SystemTimeScope::Current,
            valid_at_ms: None,
        });
        ExecutionTask::new(Request {
            request_id: RequestId::new(1),
            tenant_id: TenantId::new(TID),
            database_id: DatabaseId::DEFAULT,
            vshard_id: VShardId::new(0),
            stream: crate::bridge::envelope::RequestStream::Internal,
            plan,
            deadline: Instant::now() + Duration::from_secs(5),
            priority: Priority::Normal,
            trace_id: TraceId::ZERO,
            consistency: ReadConsistency::Strong,
            idempotency_key: None,
            event_source: crate::event::EventSource::User,
            user_roles: Vec::new(),
            user_id: None,
            statement_digest: None,
            txn_id: None,
            wal_lsn: None,
            resolved_now_ms: None,
            commit_hlc: None,
            system_ordinal: None,
            config_pins: None,
            admission: Admission::Exempt(ExemptReason::Read),
        })
    }

    fn resolve_kv_puts(
        core: &mut CoreLoop,
        task: &ExecutionTask,
        txn_id: TxnId,
        coll: &str,
    ) -> Vec<(Vec<u8>, Vec<u8>, u32)> {
        let plan = PhysicalPlan::Kv(KvOp::Put {
            collection: QualifiedCollection::new(DatabaseId::DEFAULT, coll),
            declared_columns: KvDeclaredColumns::none(),
            key: Vec::new(),
            value: Vec::new(),
            ttl_ms: 0,
            surrogate: Surrogate::new(1),
            provenance: None,
            rls_write_check: RlsWriteCheck::NoPolicyApplies,
            returning: None,
            rls_filters: Vec::new(),
        });
        let resp = core.execute_resolve_txn(task, TID, txn_id, &[plan]);
        assert_eq!(resp.status, Status::Ok, "{:?}", resp.error_code);
        let redo = RedoRecord::from_bytes(resp.payload.as_bytes()).expect("decode redo");
        redo.ops
            .iter()
            .filter_map(|op| {
                zerompk::from_msgpack::<KvPutTuple>(&op.payload)
                    .ok()
                    .filter(|(disc, ..)| disc == "kv_put")
                    .map(|(_, _, key, value, _, _, surrogate, _)| (key, value, surrogate))
            })
            .collect()
    }

    #[test]
    fn fnv1a_colliding_keys_and_colliding_planner_surrogates_stay_distinct() {
        let dir = tempfile::tempdir().expect("tempdir");
        let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
        let task = make_task();
        let txn = TxnId::new(11);
        let coll = QualifiedCollection::new(DatabaseId::DEFAULT, "counters");

        // `liquid` and `costarring` collide to 0x5e4daa9d under 32-bit FNV-1a.
        // Keys resolved without pre-assigned surrogates must receive distinct
        // synthetic slots rather than collapsing onto an FNV-1a hash.
        let txn_no_surr = TxnId::new(10);
        let no_surr_coll = (
            DatabaseId::DEFAULT,
            TenantId::new(TID),
            "no_surr".to_string(),
        );
        let ctx_a = core
            .kv_stage_ctx_resolved(&task, TID, txn_no_surr, "no_surr", b"liquid", None)
            .expect("ctx liquid");
        core.stage_put(&ctx_a, b"v_a".to_vec()).expect("put liquid");
        let ctx_b = core
            .kv_stage_ctx_resolved(&task, TID, txn_no_surr, "no_surr", b"costarring", None)
            .expect("ctx costarring");
        core.stage_put(&ctx_b, b"v_b".to_vec())
            .expect("put costarring");
        assert_ne!(ctx_a.surrogate, ctx_b.surrogate);
        let no_surr_overlay = core
            .txn_overlays
            .get(&txn_no_surr)
            .expect("no_surr overlay");
        assert!(
            no_surr_overlay
                .get(&no_surr_coll, ctx_a.surrogate.0)
                .expect("read a")
                .is_some()
        );
        assert!(
            no_surr_overlay
                .get(&no_surr_coll, ctx_b.surrogate.0)
                .expect("read b")
                .is_some()
        );

        // Stage BatchPut with colliding planner surrogates so the second row
        // allocates a collision-free slot, then mutate both via Incr carrying
        // colliding planner surrogate 77.
        let batch = KvOp::BatchPut {
            collection: coll.clone(),
            declared_columns: KvDeclaredColumns::none(),
            entries: vec![
                (b"liquid".to_vec(), b"10".to_vec()),
                (b"costarring".to_vec(), b"20".to_vec()),
            ],
            entry_ttls_ms: vec![0, 0],
            intent: KvBatchIntent::Put,
            surrogates: vec![Surrogate::new(50), Surrogate::new(50)],
            returning: None,
            rls_filters: Vec::new(),
            rls_write_check: RlsWriteCheck::NoPolicyApplies,
        };
        let resp = core.execute_stage_kv(&task, TID, txn, &batch);
        assert_eq!(resp.status, Status::Ok, "{:?}", resp.error_code);

        for (key, delta, planner_s) in [
            (b"liquid".as_slice(), 5, 77u32),
            (b"costarring".as_slice(), 8, 77u32),
        ] {
            let incr = KvOp::Incr {
                collection: coll.clone(),
                declared_columns: KvDeclaredColumns::none(),
                key: key.to_vec(),
                delta,
                ttl_ms: 0,
                ttl_mode: nodedb_physical::physical_plan::KvTtlMode::Preserve,
                surrogate: Surrogate::new(planner_s),
                rls_write_check: RlsWriteCheck::NoPolicyApplies,
                shape: KvCounterShape::Raw,
            };
            let resp = core.execute_stage_kv(&task, TID, txn, &incr);
            assert_eq!(resp.status, Status::Ok, "{:?}", resp.error_code);
        }

        let resolved = resolve_kv_puts(&mut core, &task, txn, "counters");
        assert_eq!(
            resolved.len(),
            2,
            "neither colliding key may overwrite the other"
        );
        assert!(resolved.contains(&(b"costarring".to_vec(), b"28".to_vec(), 77)));
        assert!(resolved.contains(&(b"liquid".to_vec(), b"15".to_vec(), 77)));
    }

    #[test]
    fn planner_surrogates_propagate_to_kv_put_wal_across_atomic_and_transfer_ops() {
        let dir = tempfile::tempdir().expect("tempdir");
        let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
        let task = make_task();
        let txn = TxnId::new(12);
        let coll = QualifiedCollection::new(DatabaseId::DEFAULT, "kv_ops");
        let dest_coll = QualifiedCollection::new(DatabaseId::DEFAULT, "kv_dest");

        let obj = |n: i64| {
            let mut m = std::collections::HashMap::new();
            m.insert("bal".to_string(), Value::Integer(n));
            nodedb_types::value_to_msgpack(&Value::Object(m)).expect("encode map")
        };

        let now = crate::engine::kv::current_ms();
        for (c, k, v, s) in [
            (
                "kv_ops",
                b"k_expire_then_incr".as_slice(),
                b"1".as_slice(),
                200u32,
            ),
            (
                "kv_ops",
                b"k_item_src".as_slice(),
                b"item_body".as_slice(),
                201u32,
            ),
            ("kv_ops", b"k_src".as_slice(), &obj(100), 202u32),
            (
                "kv_ops",
                b"k_base_del".as_slice(),
                b"keep_victim".as_slice(),
                105u32,
            ),
        ] {
            core.kv_engine
                .put(crate::engine::kv::KvPutParams {
                    database_id: DatabaseId::DEFAULT.as_u64(),
                    tenant_id: TID,
                    collection: c,
                    key: k,
                    value: v,
                    ttl_ms: 0,
                    now_ms: now,
                    surrogate: Surrogate::new(s),
                })
                .expect("seed kv");
        }

        let ops = vec![
            KvOp::Expire {
                collection: coll.clone(),
                key: b"k_expire_then_incr".to_vec(),
                ttl_ms: 60_000,
                rls_write_check: RlsWriteCheck::NoPolicyApplies,
            },
            KvOp::Incr {
                collection: coll.clone(),
                declared_columns: KvDeclaredColumns::none(),
                key: b"k_expire_then_incr".to_vec(),
                delta: 4,
                ttl_ms: 0,
                ttl_mode: nodedb_physical::physical_plan::KvTtlMode::Preserve,
                surrogate: Surrogate::new(101),
                rls_write_check: RlsWriteCheck::NoPolicyApplies,
                shape: KvCounterShape::Raw,
            },
            KvOp::IncrFloat {
                collection: coll.clone(),
                declared_columns: KvDeclaredColumns::none(),
                key: b"k_incr_float".to_vec(),
                delta: "1.5".to_string(),
                surrogate: Surrogate::new(102),
                rls_write_check: RlsWriteCheck::NoPolicyApplies,
                shape: KvCounterShape::Raw,
            },
            KvOp::Cas {
                collection: coll.clone(),
                declared_columns: KvDeclaredColumns::none(),
                key: b"k_cas".to_vec(),
                expected: Vec::new(),
                new_value: b"cas_v".to_vec(),
                surrogate: Surrogate::new(103),
                rls_write_check: RlsWriteCheck::NoPolicyApplies,
            },
            KvOp::GetSet {
                collection: coll.clone(),
                declared_columns: KvDeclaredColumns::none(),
                key: b"k_getset".to_vec(),
                new_value: b"gs_v".to_vec(),
                surrogate: Surrogate::new(104),
                rls_filters: Vec::new(),
                rls_write_check: RlsWriteCheck::NoPolicyApplies,
            },
            KvOp::BatchPut {
                collection: coll.clone(),
                declared_columns: KvDeclaredColumns::none(),
                entries: vec![(b"k_batch_a".to_vec(), b"ba".to_vec())],
                entry_ttls_ms: vec![0],
                intent: KvBatchIntent::Put,
                surrogates: vec![Surrogate::new(105)],
                returning: None,
                rls_filters: Vec::new(),
                rls_write_check: RlsWriteCheck::NoPolicyApplies,
            },
            // Deleting a base row whose base surrogate matches 105 must not clobber k_batch_a.
            KvOp::Delete {
                collection: coll.clone(),
                keys: vec![b"k_base_del".to_vec()],
                returning: None,
                rls_filters: Vec::new(),
                rls_write_check: RlsWriteCheck::NoPolicyApplies,
                provenance: None,
            },
            KvOp::FieldSet {
                collection: coll.clone(),
                declared_columns: KvDeclaredColumns::none(),
                key: b"k_fieldset".to_vec(),
                updates: vec![(
                    "bal".to_string(),
                    UpdateValue::Literal(
                        nodedb_types::value_to_msgpack(&Value::Integer(9)).expect("val"),
                    ),
                )],
                surrogate: Surrogate::new(106),
                if_present: false,
                rls_write_check: RlsWriteCheck::NoPolicyApplies,
                returning: None,
                rls_filters: Vec::new(),
            },
            KvOp::Transfer {
                collection: coll.clone(),
                declared_columns: KvDeclaredColumns::none(),
                source_key: b"k_src".to_vec(),
                dest_key: b"k_dst".to_vec(),
                field: "bal".to_string(),
                amount: TransferAmount::Float(25.0),
                debit_surrogate: Surrogate::new(107),
                credit_surrogate: Surrogate::new(108),
                rls_write_check: RlsWriteCheck::NoPolicyApplies,
            },
            KvOp::TransferItem {
                source_collection: coll.clone(),
                dest_collection: dest_coll,
                declared_columns: KvDeclaredColumns::none(),
                item_key: b"k_item_src".to_vec(),
                dest_key: b"k_item_dst".to_vec(),
                surrogate: Surrogate::new(109),
                source_rls_write_check: RlsWriteCheck::NoPolicyApplies,
                dest_rls_write_check: RlsWriteCheck::NoPolicyApplies,
            },
        ];

        for op in &ops {
            let resp = core.execute_stage_kv(&task, TID, txn, op);
            assert_eq!(
                resp.status,
                Status::Ok,
                "op {op:?} failed: {:?}",
                resp.error_code
            );
        }

        let by_key: std::collections::HashMap<Vec<u8>, u32> =
            resolve_kv_puts(&mut core, &task, txn, "kv_ops")
                .into_iter()
                .map(|(k, _, s)| (k, s))
                .collect();
        assert_eq!(by_key.get(b"k_expire_then_incr".as_slice()), Some(&101));
        assert_eq!(by_key.get(b"k_incr_float".as_slice()), Some(&102));
        assert_eq!(by_key.get(b"k_cas".as_slice()), Some(&103));
        assert_eq!(by_key.get(b"k_getset".as_slice()), Some(&104));
        assert_eq!(by_key.get(b"k_batch_a".as_slice()), Some(&105));
        assert_eq!(by_key.get(b"k_fieldset".as_slice()), Some(&106));
        assert_eq!(by_key.get(b"k_src".as_slice()), Some(&107));
        assert_eq!(by_key.get(b"k_dst".as_slice()), Some(&108));

        let dest_by_key: std::collections::HashMap<Vec<u8>, u32> =
            resolve_kv_puts(&mut core, &task, txn, "kv_dest")
                .into_iter()
                .map(|(k, _, s)| (k, s))
                .collect();
        assert_eq!(dest_by_key.get(b"k_item_dst".as_slice()), Some(&109));
    }
}
