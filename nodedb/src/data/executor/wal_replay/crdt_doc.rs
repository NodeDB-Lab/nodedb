// SPDX-License-Identifier: BUSL-1.1

//! CRDT document-op WAL replay: re-executes logged document-row mutation intent
//! (`CrdtOp::DocUpsert` / `DocDelete` / `DocTruncate`) after a crash.
//!
//! `RecordType::CrdtDocOp` carries the **intent** — collection, document,
//! surrogate, fields, and (for upsert) the partial flag — rather than a Loro
//! delta, because the Data Plane never appends to the WAL and the Control Plane
//! has no `LoroDoc` to compute a delta from. Replay re-executes the exact same
//! live handler (`execute_crdt_doc_upsert` / `_delete`) that ran when the write
//! was first accepted, so replay and live semantics cannot diverge. See
//! `wal::CrdtDocOpWalRecord`'s doc comment for the full rationale and why this
//! is deliberately NOT `RecordType::CrdtDelta`.

use crate::bridge::envelope::{PhysicalPlan, Status};
use crate::data::executor::core_loop::CoreLoop;
use crate::types::{DatabaseId, Lsn, TenantId, VShardId};
use crate::wal::CrdtDocOpWalRecord;
use nodedb_physical::physical_plan::{CrdtDeleteTarget, CrdtOp, CrdtWriteVerb};
use nodedb_types::{RowIdentity, Surrogate};

impl CoreLoop {
    /// Try to decode `record` as a `RecordType::CrdtDocOp` record and, if it is
    /// one, replay it.
    ///
    /// Returns `None` when `record` is not a `CrdtDocOp` record (caller falls
    /// through to the next replay pass), `Some(0)` when it decoded but was
    /// tombstoned, routed to another core, or the live re-execution reported a
    /// typed error (logged, never panics), `Some(1)` on successful replay.
    pub(in crate::data::executor) fn try_replay_crdt_doc(
        &mut self,
        record: &nodedb_wal::WalRecord,
        num_cores: usize,
        tombstones: &nodedb_wal::TombstoneSet,
    ) -> Option<usize> {
        use nodedb_wal::record::RecordType;

        if RecordType::from_raw(record.logical_record_type()) != Some(RecordType::CrdtDocOp) {
            return None;
        }

        // Route to the correct core by vShard — same scheme every other
        // per-core replay pass uses (see `replay_crdt_wal`).
        let vshard_id = record.header.vshard_id as usize;
        let target_core = if num_cores > 0 {
            vshard_id % num_cores
        } else {
            0
        };
        if target_core != self.core_id {
            return Some(0);
        }

        let Ok(payload) = zerompk::from_msgpack::<CrdtDocOpWalRecord>(&record.payload) else {
            self.replay_record_rejected(
                "crdt",
                record.header.lsn,
                None,
                "malformed CrdtDocOp WAL record",
            );
            return Some(0);
        };

        let tenant_id = record.header.tenant_id;
        let record_lsn = record.header.lsn;
        let collection = match &payload {
            CrdtDocOpWalRecord::Upsert { collection, .. }
            | CrdtDocOpWalRecord::Delete { collection, .. }
            | CrdtDocOpWalRecord::Truncate { collection, .. }
            | CrdtDocOpWalRecord::DeleteMany { collection, .. } => collection,
        };
        if tombstones.is_tombstoned(record.header.database_id, tenant_id, collection, record_lsn) {
            return Some(0);
        }

        let tid = TenantId::new(tenant_id);
        let database_id = DatabaseId::new(record.header.database_id);
        let vshard = VShardId::new(record.header.vshard_id);

        // The task carries the real intent so a handler that starts reading the
        // plan cannot silently degrade to a no-op (mirrors `try_replay_crdt_list`).
        //
        // The record's `document_id` is the CRDT document's client key and its
        // `surrogate` a raw `u32`; both become typed here, at the decode
        // boundary. `CrdtOp` and the handler params still carry the key as
        // text, so the identity is rendered at each dispatch call.
        let (collection, document_id, response) = match payload {
            CrdtDocOpWalRecord::Upsert {
                collection,
                document_id,
                surrogate,
                fields,
                partial,
                valid_time,
            } => {
                let document_id = RowIdentity::from_user_key(document_id);
                let surrogate = Surrogate::new(surrogate);
                let Some(qualified) =
                    self.replay_qualified("crdt", record_lsn, database_id, collection.clone())
                else {
                    return Some(0);
                };
                let plan = PhysicalPlan::Crdt(CrdtOp::DocUpsert {
                    collection: qualified,
                    document_id: document_id.clone().into_string(),
                    fields: fields.clone(),
                    surrogate,
                    partial,
                    // Replay answers no client, so the verb only has to match
                    // the write shape: a partial write is an UPDATE, a full
                    // replace an INSERT.
                    verb: if partial {
                        CrdtWriteVerb::Update
                    } else {
                        CrdtWriteVerb::Insert
                    },
                    valid_time,
                    returning: None,
                    rls_filters: Vec::new(),
                });
                let task =
                    Self::replay_task(tid, database_id, vshard, plan, Some(Lsn::new(record_lsn)));
                // The upsert runs under the record's ordinal, so its version
                // rewrites the key its live apply wrote.
                let outer = self.apply_scope.replicated_ordinal;
                self.apply_scope.replicated_ordinal = record.system_ordinal().or(outer);
                let response = self.execute_crdt_doc_upsert(
                    &task,
                    crate::data::executor::handlers::control::crdt_doc::CrdtDocUpsert {
                        collection: &collection,
                        document_id: document_id.as_str(),
                        fields: &fields,
                        surrogate,
                        partial,
                        valid_time,
                        returning: None,
                        rls_filters: &[],
                        // The write's commit already judged its typeguards.
                        judge_guards: false,
                    },
                );
                self.apply_scope.replicated_ordinal = outer;
                (collection, document_id, response)
            }
            CrdtDocOpWalRecord::Delete {
                collection,
                document_id,
                surrogate,
            } => {
                let document_id = RowIdentity::from_user_key(document_id);
                let surrogate = Surrogate::new(surrogate);
                let Some(qualified) =
                    self.replay_qualified("crdt", record_lsn, database_id, collection.clone())
                else {
                    return Some(0);
                };
                let plan = PhysicalPlan::Crdt(CrdtOp::DocDelete {
                    collection: qualified,
                    document_id: document_id.clone().into_string(),
                    surrogate: Some(surrogate),
                    returning: None,
                    rls_filters: Vec::new(),
                });
                let task =
                    Self::replay_task(tid, database_id, vshard, plan, Some(Lsn::new(record_lsn)));
                // Replay never tombstones the node's edges: the WAL names
                // every tombstone its own write stamped.
                let response = self.execute_crdt_doc_delete(
                    &task,
                    crate::data::executor::handlers::control::crdt_doc::CrdtDocDelete {
                        collection: &collection,
                        document_id: document_id.as_str(),
                        surrogate: Some(surrogate),
                        returning: None,
                        rls_filters: &[],
                    },
                );
                (collection, document_id, response)
            }
            CrdtDocOpWalRecord::Truncate {
                collection,
                declared_primary_key,
            } => {
                let Some(qualified) =
                    self.replay_qualified("crdt", record_lsn, database_id, collection.clone())
                else {
                    return Some(0);
                };
                let plan = PhysicalPlan::Crdt(CrdtOp::DocTruncate {
                    collection: qualified,
                    // Sequences restart on the Control Plane, never on replay.
                    restart_identity: false,
                    declared_primary_key: declared_primary_key.clone(),
                });
                let task =
                    Self::replay_task(tid, database_id, vshard, plan, Some(Lsn::new(record_lsn)));
                // Replay never cuts the collection's edges: the WAL names
                // every edge cut its own write stamped.
                let response = self.execute_crdt_doc_truncate(
                    &task,
                    &collection,
                    declared_primary_key.as_deref(),
                );
                // The record names every row of the collection.
                (collection, RowIdentity::from_user_key("*"), response)
            }
            CrdtDocOpWalRecord::DeleteMany {
                collection,
                targets,
            } => {
                let Some(qualified) =
                    self.replay_qualified("crdt", record_lsn, database_id, collection.clone())
                else {
                    return Some(0);
                };
                let physical_targets: Vec<CrdtDeleteTarget> = targets
                    .into_iter()
                    .map(|(document_id, surrogate)| CrdtDeleteTarget {
                        document_id: RowIdentity::from_user_key(document_id).into_string(),
                        surrogate: Some(Surrogate::new(surrogate)),
                    })
                    .collect();
                let plan = PhysicalPlan::Crdt(CrdtOp::DocDeleteMany {
                    collection: qualified,
                    targets: physical_targets.clone(),
                    returning: None,
                    rls_filters: Vec::new(),
                });
                let task =
                    Self::replay_task(tid, database_id, vshard, plan, Some(Lsn::new(record_lsn)));
                // Replay never tombstones node edges: the WAL names every
                // edge tombstone its own write stamped.
                let response = self.execute_crdt_doc_delete_many(
                    &task,
                    crate::data::executor::handlers::control::crdt_doc_delete_many::CrdtDocDeleteMany {
                        collection: &collection,
                        targets: &physical_targets,
                        returning: None,
                        rls_filters: &[],
                    },
                );
                let label = format!("{} target(s)", physical_targets.len());
                (collection, RowIdentity::from_user_key(label), response)
            }
        };

        if response.status != Status::Ok {
            self.replay_record_rejected(
                "crdt",
                record_lsn,
                response.error_code,
                &format!("CRDT doc op on '{collection}' / '{document_id}' failed"),
            );
            return Some(0);
        }
        Some(1)
    }

    /// Replay every `RecordType::CrdtDocOp` record in `records` to reconstruct
    /// document-row content after a crash.
    ///
    /// Called once during startup, after `open()` but before the event loop, as
    /// part of the per-engine replay chain (see `wal_replay_all`).
    pub fn replay_crdt_doc_wal(
        &mut self,
        records: &[nodedb_wal::WalRecord],
        num_cores: usize,
        tombstones: &nodedb_wal::TombstoneSet,
    ) {
        let mut replayed = 0usize;
        for record in records {
            if self.replay_halted() {
                break;
            }
            if let Some(applied) = self.try_replay_crdt_doc(record, num_cores, tombstones) {
                replayed += applied;
            }
        }
        if replayed > 0 {
            tracing::info!(
                core = self.core_id,
                replayed,
                "WAL CRDT doc-op replay complete"
            );
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use nodedb_wal::TombstoneSet;

    use super::CoreLoop;
    use crate::bridge::envelope::PhysicalPlan;
    use crate::control::server::wal_dispatch::wal_append_if_write;
    use crate::types::{DatabaseId, TenantId, VShardId};
    use crate::wal::manager::WalManager;
    use nodedb_physical::physical_plan::{CrdtDeleteTarget, CrdtOp, CrdtWriteVerb};
    use nodedb_types::{QualifiedCollection, Surrogate};

    const TID: u64 = 1;
    const COLLECTION: &str = "users";
    const DOCUMENT_ID: &str = "u1";
    const SURROGATE: u32 = 7;

    /// Holds the bridge endpoints + tempdir alive for the core's lifetime.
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

    /// A row write of the JSON object `fields_json`, as a typed fields body.
    fn upsert_plan(fields_json: &str, partial: bool) -> PhysicalPlan {
        let json: serde_json::Value = sonic_rs::from_str(fields_json).expect("fields JSON");
        let nodedb_types::Value::Object(fields) = nodedb_types::conversion::json_to_value(json)
        else {
            panic!("fields JSON is an object");
        };
        PhysicalPlan::Crdt(CrdtOp::DocUpsert {
            collection: QualifiedCollection::new(DatabaseId::DEFAULT, COLLECTION),
            document_id: DOCUMENT_ID.to_string(),
            fields: nodedb_physical::physical_plan::encode_fields_body(&fields)
                .expect("fields body encodes"),
            surrogate: Surrogate::new(SURROGATE),
            partial,
            verb: if partial {
                CrdtWriteVerb::Update
            } else {
                CrdtWriteVerb::Insert
            },
            valid_time: Default::default(),
            returning: None,
            rls_filters: Vec::new(),
        })
    }

    fn delete_plan() -> PhysicalPlan {
        PhysicalPlan::Crdt(CrdtOp::DocDelete {
            collection: QualifiedCollection::new(DatabaseId::DEFAULT, COLLECTION),
            document_id: DOCUMENT_ID.to_string(),
            surrogate: Some(Surrogate::new(SURROGATE)),
            returning: None,
            rls_filters: Vec::new(),
        })
    }

    fn i64_field(map: &loro::LoroValue, key: &str) -> Option<i64> {
        let loro::LoroValue::Map(m) = map else {
            return None;
        };
        match m.get(key) {
            Some(loro::LoroValue::I64(n)) => Some(*n),
            _ => None,
        }
    }

    fn string_field<'a>(map: &'a loro::LoroValue, key: &str) -> Option<&'a str> {
        let loro::LoroValue::Map(m) = map else {
            return None;
        };
        match m.get(key) {
            Some(loro::LoroValue::String(value)) => Some(value),
            _ => None,
        }
    }

    #[test]
    fn earlier_doc_intent_replays_before_later_snapshot_across_record_classes() {
        let dir = tempfile::tempdir().expect("wal tempdir");
        let wal = WalManager::open_for_testing(&dir.path().join("wal")).expect("open wal");
        let tid = TenantId::new(TID);
        let vs = VShardId::new(0);
        let db = DatabaseId::DEFAULT;

        wal_append_if_write(
            &wal,
            tid,
            vs,
            db,
            &upsert_plan(r#"{"body":"intent"}"#, false),
        )
        .expect("append earlier doc intent");

        // The intent and this snapshot are causally CONCURRENT — the source doc
        // never saw the intent — so Loro breaks the tie by peer id, not by WAL
        // order. Pin the source to the highest legal peer id so the tie-break
        // is deterministic and this test measures what it is about (replay
        // ordering across record classes) rather than incidental peer-id
        // ordering against whatever id the engine derives for the collection.
        const HIGHEST_PEER_ID: u64 = (1 << 63) - 1;
        let source = nodedb_crdt::CrdtState::new(HIGHEST_PEER_ID).expect("snapshot source");
        for index in 0..16 {
            source
                .upsert(
                    COLLECTION,
                    DOCUMENT_ID,
                    &[(
                        "body",
                        loro::LoroValue::String(format!("snapshot-{index}").into()),
                    )],
                )
                .expect("advance snapshot source");
        }
        let snapshot = source.export_snapshot().expect("snapshot bytes");
        wal_append_if_write(
            &wal,
            tid,
            vs,
            db,
            &PhysicalPlan::Crdt(CrdtOp::ImportSnapshot {
                tenant_id: TID,
                collection: QualifiedCollection::new(DatabaseId::DEFAULT, COLLECTION),
                bytes: snapshot,
            }),
        )
        .expect("append later snapshot");
        wal.sync().expect("wal sync");

        let mut records = wal.replay().expect("wal replay read");
        records.reverse();
        let mut h = make_core();
        h.core
            .replay_crdt_wal_ordered(&records, 1, &TombstoneSet::new());

        let row = h
            .core
            .get_crdt_engine(db, tid)
            .expect("engine")
            .read_row(COLLECTION, DOCUMENT_ID)
            .expect("row present");
        assert_eq!(
            string_field(&row, "body"),
            Some("snapshot-15"),
            "the later snapshot must win; replaying record classes in bulk would re-execute the older intent last"
        );
    }

    #[test]
    fn doc_upsert_replace_then_partial_set_then_delete_reconstructs_after_replay_from_empty() {
        let dir = tempfile::tempdir().expect("wal tempdir");
        let wal = WalManager::open_for_testing(&dir.path().join("wal")).expect("open wal");
        let tid = TenantId::new(TID);
        let vs = VShardId::new(0);
        let db = DatabaseId::DEFAULT;

        // {a:1,b:2} full replace, then partial-set {b:9}. Untouched key `a`
        // must survive the partial set.
        let plans = [
            upsert_plan(r#"{"a":1,"b":2}"#, false),
            upsert_plan(r#"{"b":9}"#, true),
        ];
        for plan in &plans {
            let outcome = wal_append_if_write(&wal, tid, vs, db, plan).expect("wal append");
            assert!(
                outcome.lsn.is_some(),
                "every doc op must be durably WAL-appended"
            );
        }
        wal.sync().expect("wal sync");
        let mut records = wal.replay().expect("wal replay read");
        // Startup input order is not trusted; ordered replay must restore WAL
        // LSN order and apply each document intent exactly once.
        records.reverse();

        let mut h = make_core();
        let tombstones = TombstoneSet::new();
        h.core.replay_crdt_wal_ordered(&records, 1, &tombstones);

        let engine = h.core.get_crdt_engine(db, tid).expect("engine");
        let row = engine
            .read_row(COLLECTION, DOCUMENT_ID)
            .expect("row present");
        assert_eq!(
            i64_field(&row, "a"),
            Some(1),
            "untouched key `a` must survive partial set"
        );
        assert_eq!(
            i64_field(&row, "b"),
            Some(9),
            "partial set must overwrite `b` to 9"
        );
    }

    #[test]
    fn doc_upsert_full_replace_prunes_absent_key_after_replay() {
        let dir = tempfile::tempdir().expect("wal tempdir");
        let wal = WalManager::open_for_testing(&dir.path().join("wal")).expect("open wal");
        let tid = TenantId::new(TID);
        let vs = VShardId::new(0);
        let db = DatabaseId::DEFAULT;

        // {a:1,b:2} then full replace {a:5}: `b` must be pruned.
        let plans = [
            upsert_plan(r#"{"a":1,"b":2}"#, false),
            upsert_plan(r#"{"a":5}"#, false),
        ];
        for plan in &plans {
            wal_append_if_write(&wal, tid, vs, db, plan).expect("wal append");
        }
        wal.sync().expect("wal sync");
        let records = wal.replay().expect("wal replay read");

        let mut h = make_core();
        let tombstones = TombstoneSet::new();
        h.core.replay_crdt_wal(&records, 1, &tombstones);
        h.core.replay_crdt_doc_wal(&records, 1, &tombstones);

        let engine = h.core.get_crdt_engine(db, tid).expect("engine");
        let row = engine
            .read_row(COLLECTION, DOCUMENT_ID)
            .expect("row present");
        assert_eq!(
            i64_field(&row, "a"),
            Some(5),
            "full replace must set `a` to 5"
        );
        assert_eq!(
            i64_field(&row, "b"),
            None,
            "full replace must prune key `b` absent from the projection"
        );
    }

    #[test]
    fn doc_delete_tombstones_after_replay() {
        let dir = tempfile::tempdir().expect("wal tempdir");
        let wal = WalManager::open_for_testing(&dir.path().join("wal")).expect("open wal");
        let tid = TenantId::new(TID);
        let vs = VShardId::new(0);
        let db = DatabaseId::DEFAULT;

        let plans = [upsert_plan(r#"{"a":1}"#, false), delete_plan()];
        for plan in &plans {
            wal_append_if_write(&wal, tid, vs, db, plan).expect("wal append");
        }
        wal.sync().expect("wal sync");
        let records = wal.replay().expect("wal replay read");

        let mut h = make_core();
        let tombstones = TombstoneSet::new();
        h.core.replay_crdt_wal(&records, 1, &tombstones);
        h.core.replay_crdt_doc_wal(&records, 1, &tombstones);

        let engine = h.core.get_crdt_engine(db, tid).expect("engine");
        assert!(
            engine.read_row(COLLECTION, DOCUMENT_ID).is_none(),
            "row must be gone after the delete is replayed"
        );
    }

    #[test]
    fn doc_delete_many_tombstones_all_targets_after_replay() {
        let dir = tempfile::tempdir().expect("wal tempdir");
        let wal = WalManager::open_for_testing(&dir.path().join("wal")).expect("open wal");
        let tid = TenantId::new(TID);
        let vs = VShardId::new(0);
        let db = DatabaseId::DEFAULT;

        let mk_upsert = |id: &str, surrogate: u32| {
            let fields = nodedb_physical::physical_plan::encode_fields_body(
                &std::collections::HashMap::from([(
                    "a".to_string(),
                    nodedb_types::Value::Integer(1),
                )]),
            )
            .expect("fields encode");
            PhysicalPlan::Crdt(CrdtOp::DocUpsert {
                collection: QualifiedCollection::new(DatabaseId::DEFAULT, COLLECTION),
                document_id: id.to_string(),
                fields,
                surrogate: Surrogate::new(surrogate),
                partial: false,
                verb: CrdtWriteVerb::Insert,
                valid_time: Default::default(),
                returning: None,
                rls_filters: Vec::new(),
            })
        };
        let delete_many = PhysicalPlan::Crdt(CrdtOp::DocDeleteMany {
            collection: QualifiedCollection::new(DatabaseId::DEFAULT, COLLECTION),
            targets: vec![
                CrdtDeleteTarget {
                    document_id: "u1".to_string(),
                    surrogate: Some(Surrogate::new(7)),
                },
                CrdtDeleteTarget {
                    document_id: "u2".to_string(),
                    surrogate: Some(Surrogate::new(8)),
                },
                CrdtDeleteTarget {
                    document_id: "ghost".to_string(),
                    surrogate: None,
                },
            ],
            returning: None,
            rls_filters: Vec::new(),
        });

        for plan in [
            &mk_upsert("u1", 7),
            &mk_upsert("u2", 8),
            &mk_upsert("u3", 9),
            &delete_many,
        ] {
            wal_append_if_write(&wal, tid, vs, db, plan).expect("wal append");
        }
        wal.sync().expect("wal sync");
        let records = wal.replay().expect("wal replay read");

        let mut h = make_core();
        let tombstones = TombstoneSet::new();
        h.core.replay_crdt_wal_ordered(&records, 1, &tombstones);

        let engine = h.core.get_crdt_engine(db, tid).expect("engine");
        assert!(engine.read_row(COLLECTION, "u1").is_none());
        assert!(engine.read_row(COLLECTION, "u2").is_none());
        assert!(engine.read_row(COLLECTION, "u3").is_some());

        for s in [7u32, 8u32] {
            assert!(
                h.core
                    .sparse
                    .get(
                        db.as_u64(),
                        TID,
                        COLLECTION,
                        &nodedb_types::StorageKey::for_surrogate(Surrogate::new(s)),
                    )
                    .expect("sparse get")
                    .is_none(),
                "deleted target surrogate {s} must leave the sparse store"
            );
        }
        assert!(
            h.core
                .sparse
                .get(
                    db.as_u64(),
                    TID,
                    COLLECTION,
                    &nodedb_types::StorageKey::for_surrogate(Surrogate::new(9)),
                )
                .expect("sparse get")
                .is_some(),
            "untouched u3 must remain in the sparse store"
        );
    }
}
