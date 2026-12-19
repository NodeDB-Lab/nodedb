use nodedb_physical::physical_plan::{KvCounterShape, KvDeclaredColumns, PhysicalPlan};
use nodedb_types::{DatabaseId, QualifiedCollection, RlsWriteCheck, Surrogate};

use super::*;
use crate::bridge::envelope::Status;
use crate::data::executor::core_loop::tests::{make_core_with_dir, make_default_task};
use crate::data::executor::handlers::transaction::overlay::StagedTtl;
use crate::data::executor::handlers::transaction::stage_write::kv_row_identity;
use crate::data::executor::wal_replay::kv_put::KvReplayRecord;
use crate::engine::kv::{KvPutParams, current_ms};
use crate::types::{TenantId, TxnId};
use crate::wal::RedoRecord;

const TID: u64 = 1;

fn get_ttl_ms(core: &CoreLoop, txn_id: Option<TxnId>, collection: &str, key: &[u8]) -> i64 {
    let mut req = make_default_task().request;
    req.txn_id = txn_id;
    let task = ExecutionTask::new(req);
    let resp = core.execute_kv_get_ttl(&task, DatabaseId::DEFAULT.as_u64(), TID, collection, key);
    assert_eq!(resp.status, Status::Ok, "{:?}", resp.error_code);
    let v: serde_json::Value = nodedb_types::json_from_msgpack(resp.payload.as_bytes()).unwrap();
    v["ttl_ms"].as_i64().unwrap()
}

#[test]
fn atomic_ops_preserve_base_ttl_in_txn_and_across_commit_and_replay() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
    let did = DatabaseId::DEFAULT.as_u64();
    let now = current_ms();
    let coll = QualifiedCollection::new(DatabaseId::DEFAULT, "cache");

    for (i, (k, v)) in [
        (b"k_incr".as_slice(), b"10".as_slice()),
        (b"k_float".as_slice(), b"1.5".as_slice()),
        (b"k_cas".as_slice(), b"old".as_slice()),
        (b"k_getset".as_slice(), b"before".as_slice()),
    ]
    .into_iter()
    .enumerate()
    {
        core.kv_engine
            .put(KvPutParams {
                database_id: did,
                tenant_id: TID,
                collection: "cache",
                key: k,
                value: v,
                ttl_ms: 120_000,
                now_ms: now,
                surrogate: Surrogate::new(10 + i as u32),
            })
            .expect("seed kv");
    }
    let expected_expire = now + 120_000;

    let ops = vec![
        PhysicalPlan::Kv(KvOp::Incr {
            collection: coll.clone(),
            declared_columns: KvDeclaredColumns::none(),
            key: b"k_incr".to_vec(),
            delta: 5,
            ttl_ms: 0,
            ttl_mode: nodedb_physical::physical_plan::KvTtlMode::Reset,
            surrogate: Surrogate::new(20),
            rls_write_check: RlsWriteCheck::NoPolicyApplies,
            shape: KvCounterShape::Raw,
        }),
        PhysicalPlan::Kv(KvOp::IncrFloat {
            collection: coll.clone(),
            declared_columns: KvDeclaredColumns::none(),
            key: b"k_float".to_vec(),
            delta: "2.25".to_string(),
            surrogate: Surrogate::new(21),
            rls_write_check: RlsWriteCheck::NoPolicyApplies,
            shape: KvCounterShape::Raw,
        }),
        PhysicalPlan::Kv(KvOp::Cas {
            collection: coll.clone(),
            declared_columns: KvDeclaredColumns::none(),
            key: b"k_cas".to_vec(),
            expected: b"old".to_vec(),
            new_value: b"new".to_vec(),
            surrogate: Surrogate::new(22),
            rls_write_check: RlsWriteCheck::NoPolicyApplies,
        }),
        PhysicalPlan::Kv(KvOp::GetSet {
            collection: coll.clone(),
            declared_columns: KvDeclaredColumns::none(),
            key: b"k_getset".to_vec(),
            new_value: b"after".to_vec(),
            surrogate: Surrogate::new(23),
            rls_filters: Vec::new(),
            rls_write_check: RlsWriteCheck::NoPolicyApplies,
        }),
    ];

    let txn_id = TxnId::new(1);
    let stage_task = make_default_task();
    for plan in &ops {
        let PhysicalPlan::Kv(ref kv_op) = *plan else {
            unreachable!();
        };
        let r = core.execute_stage_kv(&stage_task, TID, txn_id, kv_op);
        assert_eq!(r.status, Status::Ok, "{:?}", r.error_code);
    }

    let coll_key = (DatabaseId::DEFAULT, TenantId::new(TID), "cache".to_string());
    for k in [b"k_incr".as_slice(), b"k_float", b"k_cas", b"k_getset"] {
        assert_eq!(
            core.txn_overlays
                .get(&txn_id)
                .unwrap()
                .get_ttl_by_doc_id(&coll_key, &kv_row_identity(k))
                .unwrap(),
            Some(StagedTtl::ExpireAt(expected_expire)),
            "overlay must preserve base expire_at_ms for {k:?}"
        );
        assert!(
            get_ttl_ms(&core, Some(txn_id), "cache", k) > 0,
            "same-txn GetTtl must see preserved TTL for {k:?}"
        );
    }

    let redo_resp = core.execute_resolve_txn(&stage_task, TID, txn_id, &ops);
    assert_eq!(redo_resp.status, Status::Ok, "{:?}", redo_resp.error_code);
    let redo_bytes = redo_resp.payload.as_bytes().to_vec();

    // Replay the resolved redo into a fresh CoreLoop and verify preserved expiry survives.
    let replay_dir = tempfile::tempdir().expect("replay tempdir");
    let (mut replay_core, _tx2, _rx2) = make_core_with_dir(replay_dir.path());
    let redo = RedoRecord::from_bytes(&redo_bytes).expect("decode redo");
    let tombstone_set = nodedb_wal::TombstoneSet::new();
    let tombstones = tombstone_set.for_database(did);
    for sub in &redo.ops {
        let applied = replay_core.try_replay_kv_put(
            &KvReplayRecord {
                payload: &sub.payload,
                tenant_id: TID,
                database_id: did,
                now_ms: now + 10_000,
                record_lsn: 1,
            },
            &tombstones,
        );
        assert_eq!(applied, Some(1));
    }
    for k in [b"k_incr".as_slice(), b"k_float", b"k_cas", b"k_getset"] {
        let meta = replay_core
            .kv_engine
            .get_ttl_meta(did, TID, "cache", k)
            .expect("replayed key");
        assert!(meta.has_ttl, "replayed key {k:?} must retain TTL");
        assert_eq!(meta.expire_at_ms, expected_expire);
    }

    // Also verify full commit_plans_for_test path preserves expire_at_ms in place.
    let commit_resp = core.commit_plans_for_test(&stage_task, TID, &ops, 50);
    assert_eq!(
        commit_resp.status,
        Status::Ok,
        "{:?}",
        commit_resp.error_code
    );
    for k in [b"k_incr".as_slice(), b"k_float", b"k_cas", b"k_getset"] {
        let meta = core
            .kv_engine
            .get_ttl_meta(did, TID, "cache", k)
            .expect("committed key");
        assert!(meta.has_ttl, "committed key {k:?} must retain TTL");
        assert_eq!(meta.expire_at_ms, expected_expire);
    }
}

#[test]
fn atomic_ops_do_not_resurrect_cleared_or_expired_ttls() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
    let did = DatabaseId::DEFAULT.as_u64();
    let now = 1_000_000u64;
    core.epoch_system_ms = Some(now as i64);
    let coll = QualifiedCollection::new(DatabaseId::DEFAULT, "cache");

    // Live key with base TTL, later deleted in txn before Incr recreates it.
    core.kv_engine
        .put(KvPutParams {
            database_id: did,
            tenant_id: TID,
            collection: "cache",
            key: b"k_del_incr",
            value: b"5",
            ttl_ms: 50_000,
            now_ms: now,
            surrogate: Surrogate::new(1),
        })
        .unwrap();
    // Already-expired base key recreated via Cas(expected=b"").
    core.kv_engine
        .put(KvPutParams {
            database_id: did,
            tenant_id: TID,
            collection: "cache",
            key: b"k_expired_cas",
            value: b"stale",
            ttl_ms: 500,
            now_ms: now - 1_000,
            surrogate: Surrogate::new(2),
        })
        .unwrap();
    // Live key persisted in txn before GetSet.
    core.kv_engine
        .put(KvPutParams {
            database_id: did,
            tenant_id: TID,
            collection: "cache",
            key: b"k_persist_getset",
            value: b"v1",
            ttl_ms: 50_000,
            now_ms: now,
            surrogate: Surrogate::new(3),
        })
        .unwrap();

    let txn_id = TxnId::new(2);
    let task = make_default_task();
    let ops = [
        KvOp::Delete {
            collection: coll.clone(),
            keys: vec![b"k_del_incr".to_vec()],
            returning: None,
            rls_filters: Vec::new(),
            rls_write_check: RlsWriteCheck::NoPolicyApplies,
            provenance: None,
        },
        KvOp::Incr {
            collection: coll.clone(),
            declared_columns: KvDeclaredColumns::none(),
            key: b"k_del_incr".to_vec(),
            delta: 1,
            ttl_ms: 0,
            ttl_mode: nodedb_physical::physical_plan::KvTtlMode::Reset,
            surrogate: Surrogate::new(4),
            rls_write_check: RlsWriteCheck::NoPolicyApplies,
            shape: KvCounterShape::Raw,
        },
        KvOp::Cas {
            collection: coll.clone(),
            declared_columns: KvDeclaredColumns::none(),
            key: b"k_expired_cas".to_vec(),
            expected: Vec::new(),
            new_value: b"fresh".to_vec(),
            surrogate: Surrogate::new(5),
            rls_write_check: RlsWriteCheck::NoPolicyApplies,
        },
        KvOp::Persist {
            collection: coll.clone(),
            key: b"k_persist_getset".to_vec(),
            rls_write_check: RlsWriteCheck::NoPolicyApplies,
        },
        KvOp::GetSet {
            collection: coll.clone(),
            declared_columns: KvDeclaredColumns::none(),
            key: b"k_persist_getset".to_vec(),
            new_value: b"v2".to_vec(),
            surrogate: Surrogate::new(6),
            rls_filters: Vec::new(),
            rls_write_check: RlsWriteCheck::NoPolicyApplies,
        },
    ];
    for op in &ops {
        let r = core.execute_stage_kv(&task, TID, txn_id, op);
        assert_eq!(r.status, Status::Ok, "{:?}", r.error_code);
    }

    let coll_key = (DatabaseId::DEFAULT, TenantId::new(TID), "cache".to_string());
    let overlay = core.txn_overlays.get(&txn_id).unwrap();
    assert_eq!(
        overlay
            .get_ttl_by_doc_id(&coll_key, &kv_row_identity(b"k_del_incr"))
            .unwrap(),
        None
    );
    assert_eq!(
        overlay
            .get_ttl_by_doc_id(&coll_key, &kv_row_identity(b"k_expired_cas"))
            .unwrap(),
        None
    );
    assert_eq!(
        overlay
            .get_ttl_by_doc_id(&coll_key, &kv_row_identity(b"k_persist_getset"))
            .unwrap(),
        Some(StagedTtl::Persist)
    );
}
