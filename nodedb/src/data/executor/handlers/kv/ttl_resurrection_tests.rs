// SPDX-License-Identifier: BUSL-1.1

//! Tests verifying that `EXPIRE` and `PERSIST` reject expired-but-unreaped keys
//! and staged-expired keys without resurrecting them or bypassing RLS.

use nodedb_types::{RlsWriteCheck, Surrogate, Value};
use serde_json::json;

use crate::bridge::envelope::{ErrorCode, Status};
use crate::bridge::scan_filter::{FilterOp, ScanFilter};
use crate::data::executor::core_loop::tests::{make_core_with_dir, make_default_task};
use crate::data::executor::handlers::kv::ttl::KvTtlTarget;
use crate::data::executor::handlers::transaction::overlay::StagedTtl;
use crate::data::executor::handlers::transaction::stage_write::{
    StageKvTtlTarget, kv_row_identity,
};
use crate::engine::kv::KvPutParams;
use crate::types::{DatabaseId, TenantId, TxnId};

const T0: u64 = 1_000_000;

fn bob_write_check() -> RlsWriteCheck {
    RlsWriteCheck::Predicate(
        zerompk::to_msgpack_vec(&vec![ScanFilter {
            field: "owner".into(),
            op: FilterOp::Eq,
            value: Value::String("bob".into()),
            clauses: Vec::new(),
            expr: None,
        }])
        .expect("encode rls filter"),
    )
}

#[test]
fn expire_and_persist_on_expired_unreaped_rls_denied_row_return_not_found_without_resurrection() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
    let task = make_default_task();
    let did = task.request.database_id.as_u64();
    let tid = 1u64;

    let alice_row = nodedb_types::json_to_msgpack(&json!({ "owner": "alice", "secret": "x" }))
        .expect("encode row");
    core.kv_engine
        .put(KvPutParams {
            database_id: did,
            tenant_id: tid,
            collection: "secrets",
            key: b"k1",
            value: &alice_row,
            ttl_ms: 500,
            now_ms: T0,
            surrogate: Surrogate::new(1),
        })
        .expect("seed alice row");

    let bob_rls = bob_write_check();
    let target = KvTtlTarget {
        did,
        tid,
        collection: "secrets",
        key: b"k1",
        rls_write_check: &bob_rls,
    };

    // While live (T0 + 100), bob is refused by RLS (not NotFound, not Ok).
    core.epoch_system_ms = Some((T0 + 100) as i64);
    let live_exp = core.execute_kv_expire(&task, target, 60_000);
    assert_eq!(live_exp.status, Status::Error);
    assert!(
        !matches!(live_exp.error_code.as_deref(), Some(ErrorCode::NotFound)),
        "live RLS-denied EXPIRE must fail with RLS denial, got {:?}",
        live_exp.error_code
    );
    let live_per = core.execute_kv_persist(&task, target);
    assert_eq!(live_per.status, Status::Error);
    assert!(
        !matches!(live_per.error_code.as_deref(), Some(ErrorCode::NotFound)),
        "live RLS-denied PERSIST must fail with RLS denial, got {:?}",
        live_per.error_code
    );

    // After TTL elapses (T0 + 500, NOT reaped): EXPIRE and PERSIST must return
    // NotFound and leave the row absent (never resurrecting alice's row).
    core.epoch_system_ms = Some((T0 + 500) as i64);
    let exp_after = core.execute_kv_expire(&task, target, 60_000);
    assert_eq!(exp_after.status, Status::Error);
    assert!(matches!(
        exp_after.error_code.as_deref(),
        Some(ErrorCode::NotFound)
    ));
    let per_after = core.execute_kv_persist(&task, target);
    assert_eq!(per_after.status, Status::Error);
    assert!(matches!(
        per_after.error_code.as_deref(),
        Some(ErrorCode::NotFound)
    ));
    assert!(
        core.kv_engine
            .get(did, tid, "secrets", b"k1", T0 + 500)
            .is_none(),
        "expired row must never be resurrected"
    );
    assert_eq!(
        core.kv_engine.stats().expiry_queue_depth,
        1,
        "expiry wheel entry must remain armed for replicated reap"
    );
}

#[test]
fn staged_expire_zero_cannot_be_resurrected_by_later_staged_expire_or_persist() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
    let task = make_default_task();
    let did = DatabaseId::DEFAULT.as_u64();
    let tid = 1u64;
    let txn_id = TxnId::new(77);
    let coll_key = (DatabaseId::DEFAULT, TenantId::new(tid), "cache".to_string());

    core.epoch_system_ms = Some(T0 as i64);
    core.kv_engine
        .put(KvPutParams {
            database_id: did,
            tenant_id: tid,
            collection: "cache",
            key: b"k1",
            value: b"v1",
            ttl_ms: 0,
            now_ms: T0,
            surrogate: Surrogate::new(1),
        })
        .expect("seed base row");

    let no_rls = RlsWriteCheck::NoPolicyApplies;
    let target = StageKvTtlTarget {
        tid,
        txn_id,
        collection: "cache",
        key: b"k1",
        rls_write_check: &no_rls,
    };

    // Stage EXPIRE k1 0 -> immediately elapsed at T0.
    let first = core.execute_stage_kv_expire(&task, target, 0);
    assert_eq!(first.status, Status::Ok, "{:?}", first.error_code);

    // Subsequent EXPIRE k1 60000 and PERSIST k1 in the same transaction must
    // see k1 as absent and refuse with NotFound (no resurrection).
    let res_exp = core.execute_stage_kv_expire(&task, target, 60_000);
    assert_eq!(res_exp.status, Status::Error);
    assert!(matches!(
        res_exp.error_code.as_deref(),
        Some(ErrorCode::NotFound)
    ));
    let res_per = core.execute_stage_kv_persist(&task, target);
    assert_eq!(res_per.status, Status::Error);
    assert!(matches!(
        res_per.error_code.as_deref(),
        Some(ErrorCode::NotFound)
    ));

    // Confirm overlay still holds the elapsed ExpireAt(T0).
    let overlay = core.txn_overlays.get(&txn_id).expect("overlay");
    assert_eq!(
        overlay
            .get_ttl_by_doc_id(&coll_key, &kv_row_identity(b"k1"))
            .expect("ttl"),
        Some(StagedTtl::ExpireAt(T0))
    );
}
