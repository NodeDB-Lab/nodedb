use std::time::{Duration, Instant};

use nodedb_physical::physical_plan::DocumentOp;
use nodedb_types::Surrogate;

use super::*;
use crate::bridge::envelope::{Admission, ExemptReason, PhysicalPlan, Priority, Request, Status};
use crate::data::executor::core_loop::tests::make_core_with_dir;
use crate::data::executor::handlers::kv::crud::KvGetParams;
use crate::data::executor::handlers::transaction::overlay::StagedTtl;
use crate::data::executor::task::ExecutionTask;
use crate::types::*;

fn test_ctx<'a>(
    core: &mut CoreLoop,
    task: &'a ExecutionTask,
    tid: u64,
    txn_id: TxnId,
    collection: &'a str,
    key: &[u8],
    surrogate: Surrogate,
) -> StageCtx<'a> {
    core.kv_stage_ctx_resolved(task, tid, txn_id, collection, key, Some(surrogate))
        .expect("kv stage ctx")
}

/// A minimal read-only `ExecutionTask`; KV staging routes entirely on
/// the explicit `tid`/`txn_id`/`collection`/`key` args, not `task.plan`.
fn make_task(txn_id: Option<TxnId>) -> ExecutionTask {
    let plan = PhysicalPlan::Document(DocumentOp::PointGet {
        collection: nodedb_types::QualifiedCollection::new(DatabaseId::DEFAULT, "x"),
        document_id: "y".into(),
        surrogate: None,
        pk_bytes: Vec::new(),
        rls_filters: Vec::new(),
        system_time: nodedb_types::SystemTimeScope::Current,
        valid_at_ms: None,
        include_version: false,
    });

    let request = Request {
        request_id: RequestId::new(1),
        tenant_id: TenantId::new(1),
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
        txn_id,
        wal_lsn: None,
        resolved_now_ms: None,
        commit_hlc: None,
        system_ordinal: None,
        config_pins: None,
        admission: Admission::Exempt(ExemptReason::Read),
    };
    ExecutionTask::new(request)
}

fn cache_coll_key(tid: u64) -> (DatabaseId, TenantId, String) {
    (DatabaseId::DEFAULT, TenantId::new(tid), "cache".to_string())
}

#[test]
fn stage_put_with_ttl_stages_absolute_expiry() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
    // Fixed deterministic clock -- the same one `stage_kv_ttl_side_effect`
    // reads (`epoch_system_ms`), never a fresh wall-clock read.
    core.epoch_system_ms = Some(1_000_000);

    let task = make_task(None);
    let txn_id = TxnId::new(1);
    let ctx = test_ctx(
        &mut core,
        &task,
        1,
        txn_id,
        "cache",
        b"k1",
        Surrogate::new(5),
    );

    let resp = core.stage_kv_put(
        &ctx,
        b"k1",
        b"v1",
        30_000,
        &nodedb_types::RlsWriteCheck::NoPolicyApplies,
    );
    assert_eq!(resp.status, Status::Ok);

    assert_eq!(
        core.txn_overlays
            .get(&txn_id)
            .and_then(|o| o.get_ttl(&cache_coll_key(1), 5).unwrap()),
        Some(StagedTtl::ExpireAt(1_030_000)),
        "a Put with ttl_ms > 0 must stage an absolute expiry instant"
    );
}

#[test]
fn stage_put_without_ttl_stages_no_expiry() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
    core.epoch_system_ms = Some(1_000_000);

    let task = make_task(None);
    let txn_id = TxnId::new(1);
    let ctx = test_ctx(
        &mut core,
        &task,
        1,
        txn_id,
        "cache",
        b"k1",
        Surrogate::new(5),
    );

    let resp = core.stage_kv_put(
        &ctx,
        b"k1",
        b"v1",
        0,
        &nodedb_types::RlsWriteCheck::NoPolicyApplies,
    );
    assert_eq!(resp.status, Status::Ok);

    assert_eq!(
        core.txn_overlays
            .get(&txn_id)
            .and_then(|o| o.get_ttl(&cache_coll_key(1), 5).unwrap()),
        None,
        "ttl_ms == 0 means persistent -- no StagedTtl entry at all"
    );
}

#[test]
fn staged_put_ttl_is_visible_to_a_same_transaction_read() {
    // Read-your-own-writes: a `Put ... WITH ttl` staged this transaction
    // must be visible to a `Get` later in the same transaction, via
    // `execute_kv_get`, not a hand-rolled predicate.
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
    // The epoch instant stands in for the clock, so no sleep passes a real TTL.
    core.epoch_system_ms = Some(1_000);

    let txn_id = TxnId::new(1);
    let stage_task = make_task(None);
    let ctx = test_ctx(
        &mut core,
        &stage_task,
        1,
        txn_id,
        "cache",
        b"k1",
        Surrogate::new(5),
    );
    let put_resp = core.stage_kv_put(
        &ctx,
        b"k1",
        b"v1",
        5_000,
        &nodedb_types::RlsWriteCheck::NoPolicyApplies,
    );
    assert_eq!(put_resp.status, Status::Ok);

    // `txn_id` set so `execute_kv_get` consults the overlay first.
    let read_task = make_task(Some(txn_id));
    let resp = core.execute_kv_get(
        &read_task,
        KvGetParams {
            did: DatabaseId::DEFAULT.as_u64(),
            tid: 1,
            collection: "cache",
            key: b"k1",
            rls_filters: &[],
            surrogate_ceiling: None,
            system_time: nodedb_types::SystemTimeScope::Current,
        },
    );
    assert_eq!(resp.status, Status::Ok, "the staged row is live at 1000");

    core.epoch_system_ms = Some(10_000);
    let resp = core.execute_kv_get(
        &read_task,
        KvGetParams {
            did: DatabaseId::DEFAULT.as_u64(),
            tid: 1,
            collection: "cache",
            key: b"k1",
            rls_filters: &[],
            surrogate_ceiling: None,
            system_time: nodedb_types::SystemTimeScope::Current,
        },
    );
    assert_eq!(resp.status, Status::NotFound);
    assert!(
        resp.payload.is_empty(),
        "a staged TTL past the read instant makes the row read as absent"
    );
}

#[test]
fn staged_put_with_no_ttl_remains_readable_same_transaction() {
    // ttl_ms == 0 must still round-trip the staged value (no StagedTtl
    // entry means "persistent", not "invisible").
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
    core.epoch_system_ms = Some(1_000_000);

    let txn_id = TxnId::new(1);
    let stage_task = make_task(None);
    let ctx = test_ctx(
        &mut core,
        &stage_task,
        1,
        txn_id,
        "cache",
        b"k1",
        Surrogate::new(5),
    );
    let put_resp = core.stage_kv_put(
        &ctx,
        b"k1",
        b"v1",
        0,
        &nodedb_types::RlsWriteCheck::NoPolicyApplies,
    );
    assert_eq!(put_resp.status, Status::Ok);

    let read_task = make_task(Some(txn_id));
    let resp = core.execute_kv_get(
        &read_task,
        KvGetParams {
            did: DatabaseId::DEFAULT.as_u64(),
            tid: 1,
            collection: "cache",
            key: b"k1",
            rls_filters: &[],
            surrogate_ceiling: None,
            system_time: nodedb_types::SystemTimeScope::Current,
        },
    );
    assert_eq!(resp.status, Status::Ok);
    assert_eq!(resp.payload.as_bytes(), b"v1");
}

#[test]
fn staged_put_blocks_owner_takeover_over_base_and_staged_rows() {
    use crate::bridge::scan_filter::{FilterOp, ScanFilter};
    use nodedb_types::{RlsWriteCheck, Value};

    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
    let bob_check = RlsWriteCheck::Predicate(
        zerompk::to_msgpack_vec(&vec![ScanFilter {
            field: "owner".into(),
            op: FilterOp::Eq,
            value: Value::String("bob".into()),
            clauses: Vec::new(),
            expr: None,
        }])
        .expect("predicate"),
    );
    let row = |owner: &str, note: &str| {
        nodedb_types::value_to_msgpack(&Value::Object(std::collections::HashMap::from([
            ("owner".to_string(), Value::String(owner.into())),
            ("note".to_string(), Value::String(note.into())),
        ])))
        .expect("msgpack")
    };
    let alice_body = row("alice", "orig");
    core.kv_engine
        .put(crate::engine::kv::KvPutParams {
            database_id: DatabaseId::DEFAULT.as_u64(),
            tenant_id: 1,
            collection: "cache",
            key: b"k_alice",
            value: &alice_body,
            ttl_ms: 0,
            now_ms: crate::engine::kv::current_ms(),
            surrogate: Surrogate::new(1),
        })
        .expect("seed alice");

    let txn_id = TxnId::new(9);
    let stage_task = make_task(None);
    let hijack_body = row("bob", "hijacked");
    let ctx_alice = test_ctx(
        &mut core,
        &stage_task,
        1,
        txn_id,
        "cache",
        b"k_alice",
        Surrogate::new(1),
    );
    let refused = core.stage_kv_put(&ctx_alice, b"k_alice", &hijack_body, 0, &bob_check);
    assert_eq!(refused.status, Status::Error);
    assert!(matches!(
        refused.error_code.as_deref(),
        Some(crate::bridge::envelope::ErrorCode::RejectedAuthz { .. })
    ));

    // Own key stages and updates cleanly under the same write policy.
    let ctx_bob = test_ctx(
        &mut core,
        &stage_task,
        1,
        txn_id,
        "cache",
        b"k_bob",
        Surrogate::new(2),
    );
    let ok = core.stage_kv_put(&ctx_bob, b"k_bob", &hijack_body, 0, &bob_check);
    assert_eq!(ok.status, Status::Ok);

    // A staged row owned by alice also refuses takeover in the same transaction.
    let ctx_staged_alice = test_ctx(
        &mut core,
        &stage_task,
        1,
        txn_id,
        "cache",
        b"k_staged_alice",
        Surrogate::new(3),
    );
    let seed_staged = core.stage_kv_put(
        &ctx_staged_alice,
        b"k_staged_alice",
        &alice_body,
        0,
        &RlsWriteCheck::NoPolicyApplies,
    );
    assert_eq!(seed_staged.status, Status::Ok);
    let refused_staged = core.stage_kv_put(
        &ctx_staged_alice,
        b"k_staged_alice",
        &hijack_body,
        0,
        &bob_check,
    );
    assert_eq!(refused_staged.status, Status::Error);
    assert!(matches!(
        refused_staged.error_code.as_deref(),
        Some(crate::bridge::envelope::ErrorCode::RejectedAuthz { .. })
    ));
}

fn kv_ttl_ms(core: &CoreLoop, txn_id: Option<TxnId>, collection: &str, key: &[u8]) -> i64 {
    let task = make_task(txn_id);
    let resp = core.execute_kv_get_ttl(&task, DatabaseId::DEFAULT.as_u64(), 1, collection, key);
    assert_eq!(resp.status, Status::Ok, "{:?}", resp.error_code);
    let v: serde_json::Value = nodedb_types::json_from_msgpack(resp.payload.as_bytes()).unwrap();
    v["ttl_ms"].as_i64().unwrap()
}

#[test]
fn put_with_zero_ttl_and_delete_insert_clear_prior_staged_ttl_and_rollback() {
    use nodedb_physical::physical_plan::{KvBatchIntent, KvDeclaredColumns, PhysicalPlan};
    use nodedb_types::{QualifiedCollection, RlsWriteCheck};

    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
    let did = DatabaseId::DEFAULT.as_u64();
    core.epoch_system_ms = Some(1_000_000);
    let coll = QualifiedCollection::new(DatabaseId::DEFAULT, "cache");
    let stage_task = make_task(None);
    let txn_id = TxnId::new(15);

    // 1) Put with TTL -> Put without TTL -> GetTtl == -1, Commit is persistent.
    let put_ttl = PhysicalPlan::Kv(KvOp::Put {
        collection: coll.clone(),
        declared_columns: KvDeclaredColumns::none(),
        key: b"k1".to_vec(),
        value: b"v1".to_vec(),
        ttl_ms: 60_000,
        surrogate: Surrogate::new(1),
        provenance: None,
        rls_write_check: RlsWriteCheck::NoPolicyApplies,
        returning: None,
        rls_filters: Vec::new(),
    });
    let put_clear = PhysicalPlan::Kv(KvOp::Put {
        collection: coll.clone(),
        declared_columns: KvDeclaredColumns::none(),
        key: b"k1".to_vec(),
        value: b"v2".to_vec(),
        ttl_ms: 0,
        surrogate: Surrogate::new(1),
        provenance: None,
        rls_write_check: RlsWriteCheck::NoPolicyApplies,
        returning: None,
        rls_filters: Vec::new(),
    });
    assert_eq!(
        core.execute_stage_kv(
            &stage_task,
            1,
            txn_id,
            match &put_ttl {
                PhysicalPlan::Kv(op) => op,
                _ => unreachable!(),
            }
        )
        .status,
        Status::Ok
    );
    let sp = core.txn_overlays.get(&txn_id).unwrap().journal_len();
    assert_eq!(
        core.execute_stage_kv(
            &stage_task,
            1,
            txn_id,
            match &put_clear {
                PhysicalPlan::Kv(op) => op,
                _ => unreachable!(),
            }
        )
        .status,
        Status::Ok
    );
    assert_eq!(
        core.txn_overlays
            .get(&txn_id)
            .unwrap()
            .get_ttl(&cache_coll_key(1), 1)
            .unwrap(),
        Some(StagedTtl::Persist)
    );
    assert_eq!(kv_ttl_ms(&core, Some(txn_id), "cache", b"k1"), -1);

    // Rollback to savepoint restores the prior staged ExpireAt.
    core.txn_overlay_mut(txn_id).rollback_to(sp).unwrap();
    assert_eq!(
        core.txn_overlays
            .get(&txn_id)
            .unwrap()
            .get_ttl(&cache_coll_key(1), 1)
            .unwrap(),
        Some(StagedTtl::ExpireAt(1_060_000))
    );

    // 2) Put with TTL -> Delete -> Insert(ttl_ms=0) -> Get returns new body, GetTtl == -1.
    let del_k1 = PhysicalPlan::Kv(KvOp::Delete {
        collection: coll.clone(),
        keys: vec![b"k1".to_vec()],
        returning: None,
        rls_filters: Vec::new(),
        rls_write_check: RlsWriteCheck::NoPolicyApplies,
        provenance: None,
    });
    let ins_k1 = PhysicalPlan::Kv(KvOp::Insert {
        collection: coll.clone(),
        declared_columns: KvDeclaredColumns::none(),
        key: b"k1".to_vec(),
        value: b"v3".to_vec(),
        ttl_ms: 0,
        surrogate: Surrogate::new(1),
        returning: None,
        rls_filters: Vec::new(),
        rls_write_check: RlsWriteCheck::NoPolicyApplies,
    });
    for plan in [&del_k1, &ins_k1] {
        let PhysicalPlan::Kv(op) = plan else {
            unreachable!();
        };
        assert_eq!(
            core.execute_stage_kv(&stage_task, 1, txn_id, op).status,
            Status::Ok
        );
    }
    assert_eq!(kv_ttl_ms(&core, Some(txn_id), "cache", b"k1"), -1);

    // 3) BatchPut with TTL -> BatchPut(ttl_ms=0) -> InsertOnConflictUpdate(ttl_ms=0).
    let batch_ttl = PhysicalPlan::Kv(KvOp::BatchPut {
        collection: coll.clone(),
        declared_columns: KvDeclaredColumns::none(),
        entries: vec![(b"k2".to_vec(), b"b1".to_vec())],
        entry_ttls_ms: vec![45_000],
        intent: KvBatchIntent::Put,
        surrogates: vec![Surrogate::new(2)],
        returning: None,
        rls_filters: Vec::new(),
        rls_write_check: RlsWriteCheck::NoPolicyApplies,
    });
    let batch_clear = PhysicalPlan::Kv(KvOp::BatchPut {
        collection: coll.clone(),
        declared_columns: KvDeclaredColumns::none(),
        entries: vec![(b"k2".to_vec(), b"b2".to_vec())],
        entry_ttls_ms: vec![0],
        intent: KvBatchIntent::Put,
        surrogates: vec![Surrogate::new(2)],
        returning: None,
        rls_filters: Vec::new(),
        rls_write_check: RlsWriteCheck::NoPolicyApplies,
    });
    let upsert_ttl = PhysicalPlan::Kv(KvOp::InsertOnConflictUpdate {
        collection: coll.clone(),
        declared_columns: KvDeclaredColumns::none(),
        key: b"k3".to_vec(),
        value: b"u1".to_vec(),
        ttl_ms: 30_000,
        zero_ttl: nodedb_physical::physical_plan::KvZeroTtl::Clear,
        updates: Vec::new(),
        surrogate: Surrogate::new(3),
        rls_write_check: RlsWriteCheck::NoPolicyApplies,
        returning: None,
        rls_filters: Vec::new(),
    });
    let upsert_clear = PhysicalPlan::Kv(KvOp::InsertOnConflictUpdate {
        collection: coll.clone(),
        declared_columns: KvDeclaredColumns::none(),
        key: b"k3".to_vec(),
        value: b"u2".to_vec(),
        ttl_ms: 0,
        zero_ttl: nodedb_physical::physical_plan::KvZeroTtl::Clear,
        updates: Vec::new(),
        surrogate: Surrogate::new(3),
        rls_write_check: RlsWriteCheck::NoPolicyApplies,
        returning: None,
        rls_filters: Vec::new(),
    });
    let upsert_keep_seed = PhysicalPlan::Kv(KvOp::InsertOnConflictUpdate {
        collection: coll.clone(),
        declared_columns: KvDeclaredColumns::none(),
        key: b"k4".to_vec(),
        value: b"u1".to_vec(),
        ttl_ms: 30_000,
        zero_ttl: nodedb_physical::physical_plan::KvZeroTtl::Preserve,
        updates: Vec::new(),
        surrogate: Surrogate::new(4),
        rls_write_check: RlsWriteCheck::NoPolicyApplies,
        returning: None,
        rls_filters: Vec::new(),
    });
    let upsert_keep = PhysicalPlan::Kv(KvOp::InsertOnConflictUpdate {
        collection: coll,
        declared_columns: KvDeclaredColumns::none(),
        key: b"k4".to_vec(),
        value: b"u2".to_vec(),
        ttl_ms: 0,
        zero_ttl: nodedb_physical::physical_plan::KvZeroTtl::Preserve,
        updates: Vec::new(),
        surrogate: Surrogate::new(4),
        rls_write_check: RlsWriteCheck::NoPolicyApplies,
        returning: None,
        rls_filters: Vec::new(),
    });
    for plan in [
        &batch_ttl,
        &batch_clear,
        &upsert_ttl,
        &upsert_clear,
        &upsert_keep_seed,
        &upsert_keep,
    ] {
        let PhysicalPlan::Kv(op) = plan else {
            unreachable!();
        };
        assert_eq!(
            core.execute_stage_kv(&stage_task, 1, txn_id, op).status,
            Status::Ok
        );
    }
    assert_eq!(kv_ttl_ms(&core, Some(txn_id), "cache", b"k2"), -1);
    assert_eq!(kv_ttl_ms(&core, Some(txn_id), "cache", b"k3"), -1);
    assert!(kv_ttl_ms(&core, Some(txn_id), "cache", b"k4") > 0);

    // Commit end-to-end and verify k1..k3 are persistent while k4 keeps TTL.
    let commit_plans = vec![
        put_ttl,
        put_clear,
        del_k1,
        ins_k1,
        batch_ttl,
        batch_clear,
        upsert_ttl,
        upsert_clear,
        upsert_keep_seed,
        upsert_keep,
    ];
    let resp = core.commit_plans_for_test(&stage_task, 1, &commit_plans, 77);
    assert_eq!(resp.status, Status::Ok, "{:?}", resp.error_code);
    for k in [b"k1".as_slice(), b"k2", b"k3"] {
        let meta = core.kv_engine.get_ttl_meta(did, 1, "cache", k).unwrap();
        assert!(!meta.has_ttl, "committed key {k:?} must be persistent");
    }
    let k4_meta = core.kv_engine.get_ttl_meta(did, 1, "cache", b"k4").unwrap();
    assert!(
        k4_meta.has_ttl,
        "committed k4 with Preserve zero_ttl must keep its TTL"
    );
}

#[test]
fn stage_kv_pk_present_uses_doc_id_not_surrogate_slot() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
    let txn_id = TxnId::new(91);
    let stage_task = make_task(None);

    // Stage key_a at surrogate slot 5.
    let ctx_a = test_ctx(
        &mut core,
        &stage_task,
        1,
        txn_id,
        "cache",
        b"key_a",
        Surrogate::new(5),
    );
    let resp = core.stage_kv_put(
        &ctx_a,
        b"key_a",
        b"val_a",
        0,
        &nodedb_types::RlsWriteCheck::NoPolicyApplies,
    );
    assert_eq!(resp.status, Status::Ok);

    // Probe key_b with a StageCtx carrying the SAME surrogate 5: must be absent,
    // and probing key_a with a different surrogate 99 must still be present.
    let ctx_b_same_slot = StageCtx::new(
        &stage_task,
        1,
        txn_id,
        "cache",
        kv_row_identity(b"key_b"),
        Surrogate::new(5),
    );
    assert!(
        !core
            .stage_kv_pk_present(&ctx_b_same_slot, b"key_b")
            .unwrap()
    );

    let ctx_a_other_slot = StageCtx::new(
        &stage_task,
        1,
        txn_id,
        "cache",
        kv_row_identity(b"key_a"),
        Surrogate::new(99),
    );
    assert!(
        core.stage_kv_pk_present(&ctx_a_other_slot, b"key_a")
            .unwrap()
    );
}
