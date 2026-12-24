// SPDX-License-Identifier: BUSL-1.1

//! Deterministic clock tests verifying KV read, sorted-index, resolve, and
//! Calvin passive-read handlers evaluate expiry at `CoreLoop::kv_read_now_ms()`
//! (`epoch_system_ms`) rather than local wall clock `current_ms()`.

use nodedb_types::{RlsWriteCheck, Surrogate, SystemTimeScope, Value, json_from_msgpack};
use serde_json::json;

use crate::bridge::envelope::Status;
use crate::data::executor::core_loop::tests::{make_core_with_dir, make_default_task};
use crate::data::executor::handlers::kv::crud::KvGetParams;
use crate::data::executor::handlers::kv::sorted::{
    KvRegisterSortedIndexParams, KvSortedIndexRangeParams,
};
use crate::data::executor::handlers::kv::ttl::KvTtlTarget;
use crate::engine::kv::KvPutParams;
use crate::types::TenantId;

const EPOCH_MS: u64 = 1_000_000;
const TTL_MS: u64 = 5_000;

fn mp(doc: serde_json::Value) -> Vec<u8> {
    nodedb_types::json_to_msgpack(&doc).expect("encode json")
}

#[test]
fn kv_reads_and_sorted_index_follow_epoch_system_ms_not_wall_clock() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
    let task = make_default_task();
    let did = task.request.database_id.as_u64();
    let tid = 1u64;

    // Seed a row that expires at 1_005_000 — far in the past vs wall clock,
    // but live at pinned epoch 1_000_000.
    let body = mp(json!({ "id": "p1", "score": 100 }));
    core.kv_engine
        .put(KvPutParams {
            database_id: did,
            tenant_id: tid,
            collection: "scores",
            key: b"p1",
            value: &body,
            ttl_ms: TTL_MS,
            now_ms: EPOCH_MS,
            surrogate: Surrogate::new(1),
        })
        .expect("seed put");

    core.epoch_system_ms = Some(EPOCH_MS as i64);

    // 1. Register sorted index at pinned epoch backfills the live row.
    let sort_cols = vec![("score".to_string(), "DESC".to_string())];
    let reg = core.execute_kv_register_sorted_index(
        &task,
        KvRegisterSortedIndexParams {
            did,
            tid,
            collection: "scores",
            index_name: "lb",
            sort_columns: &sort_cols,
            key_column: "id",
            window_type: "none",
            window_timestamp_column: "",
            window_start_ms: 0,
            window_end_ms: 0,
        },
    );
    assert_eq!(reg.status, Status::Ok);
    let reg_json = json_from_msgpack(&reg.payload).expect("decode reg");
    assert_eq!(reg_json["backfilled"], 1);

    // 2. GetTtl reports +5000ms (not -2 from wall clock).
    let ttl_resp = core.execute_kv_get_ttl(&task, did, tid, "scores", b"p1");
    assert_eq!(ttl_resp.status, Status::Ok);
    let ttl_json = json_from_msgpack(&ttl_resp.payload).expect("decode ttl");
    assert_eq!(ttl_json["ttl_ms"], TTL_MS as i64);

    // 3. Point GET sees the row at pinned epoch.
    let get_resp = core.execute_kv_get(
        &task,
        KvGetParams {
            did,
            tid,
            collection: "scores",
            key: b"p1",
            rls_filters: &[],
            surrogate_ceiling: None,
            system_time: SystemTimeScope::Current,
        },
    );
    assert_eq!(get_resp.status, Status::Ok);

    // 4. Sorted-index rank/top_k/range/count/score all see p1 at pinned epoch.
    let rank_resp = core.execute_kv_sorted_index_rank(&task, did, tid, "lb", b"p1");
    assert_eq!(
        json_from_msgpack(&rank_resp.payload).expect("rank")["rank"],
        1
    );
    let count_resp = core.execute_kv_sorted_index_count(&task, did, tid, "lb");
    assert_eq!(
        json_from_msgpack(&count_resp.payload).expect("count")["count"],
        1
    );
    let topk_resp = core.execute_kv_sorted_index_top_k(&task, did, tid, "lb", 5);
    assert_eq!(
        json_from_msgpack(&topk_resp.payload)
            .expect("topk")
            .as_array()
            .expect("array")
            .len(),
        1
    );
    let range_resp = core.execute_kv_sorted_index_range(
        &task,
        KvSortedIndexRangeParams {
            did,
            tid,
            index_name: "lb",
            score_min: None,
            score_max: None,
        },
    );
    assert_eq!(
        json_from_msgpack(&range_resp.payload)
            .expect("range")
            .as_array()
            .expect("array")
            .len(),
        1
    );
    let score_resp = core.execute_kv_sorted_index_score(&task, did, tid, "lb", b"p1");
    assert!(
        !json_from_msgpack(&score_resp.payload).expect("score")["score"].is_null(),
        "score must be visible at pinned epoch"
    );

    // 5. resolve_kv_persist sees the live precondition at pinned epoch.
    let no_rls = RlsWriteCheck::NoPolicyApplies;
    let resolved = core
        .resolve_kv_persist(KvTtlTarget {
            did,
            tid,
            collection: "scores",
            key: b"p1",
            rls_write_check: &no_rls,
        })
        .expect("resolve persist");
    assert_eq!(resolved.mutations.len(), 1);
    assert!(matches!(
        &resolved.mutations[0],
        nodedb_physical::physical_plan::KvResolvedMutation::Persist {
            precondition: Some(_),
            ..
        }
    ));

    // 6. Calvin passive read evaluates KV expiry at pinned epoch.
    let qualified = nodedb_types::QualifiedCollection::new(task.request.database_id, "scores");
    let passive = core
        .read_passive_key(
            did,
            &TenantId::new(tid),
            &nodedb_cluster::calvin::types::EngineKeySet::Kv {
                collection: qualified.as_str().to_string(),
                keys: nodedb_cluster::calvin::types::SortedVec::new(vec![b"p1".to_vec()]),
            },
        )
        .expect("passive read");
    assert!(matches!(passive[0].1, Value::Bytes(_)));

    // 7. Advance pinned epoch past expiry (1_005_000): all reads now see absent.
    core.epoch_system_ms = Some((EPOCH_MS + TTL_MS) as i64);
    let expired_ttl = core.execute_kv_get_ttl(&task, did, tid, "scores", b"p1");
    assert_eq!(
        json_from_msgpack(&expired_ttl.payload).expect("exp ttl")["ttl_ms"],
        -2
    );
    let expired_rank = core.execute_kv_sorted_index_rank(&task, did, tid, "lb", b"p1");
    assert!(json_from_msgpack(&expired_rank.payload).expect("exp rank")["rank"].is_null());
    let expired_count = core.execute_kv_sorted_index_count(&task, did, tid, "lb");
    assert_eq!(
        json_from_msgpack(&expired_count.payload).expect("exp count")["count"],
        0
    );
    let expired_score = core.execute_kv_sorted_index_score(&task, did, tid, "lb", b"p1");
    assert!(json_from_msgpack(&expired_score.payload).expect("exp score")["score"].is_null());
    let expired_passive = core
        .read_passive_key(
            did,
            &TenantId::new(tid),
            &nodedb_cluster::calvin::types::EngineKeySet::Kv {
                collection: qualified.as_str().to_string(),
                keys: nodedb_cluster::calvin::types::SortedVec::new(vec![b"p1".to_vec()]),
            },
        )
        .expect("expired passive read");
    assert!(matches!(expired_passive[0].1, Value::Null));
}

#[test]
fn delta_kv_writes_follow_task_resolved_now_ms_instead_of_wall_clock() {
    use crate::bridge::envelope::PhysicalPlan;
    use crate::data::executor::core_loop::CoreLoop;
    use crate::data::executor::handlers::kv::atomic::KvAtomicCtx;
    use crate::types::{DatabaseId, VShardId};
    use nodedb_physical::physical_plan::{KvCounterShape, KvOp};

    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
    let did = DatabaseId::DEFAULT.as_u64();
    let tid = 1u64;

    // Seed numeric counter expiring at EPOCH_MS + TTL_MS (far in past vs wall clock).
    core.kv_engine
        .put(KvPutParams {
            database_id: did,
            tenant_id: tid,
            collection: "counters",
            key: b"f1",
            value: b"10.0",
            ttl_ms: TTL_MS,
            now_ms: EPOCH_MS,
            surrogate: Surrogate::new(1),
        })
        .expect("seed float");

    let dummy_plan = PhysicalPlan::Kv(KvOp::Persist {
        collection: nodedb_types::QualifiedCollection::new(DatabaseId::DEFAULT, "counters"),
        key: b"f1".to_vec(),
        rls_write_check: RlsWriteCheck::NoPolicyApplies,
    });
    let mut live_task = CoreLoop::replay_task(
        TenantId::new(tid),
        DatabaseId::DEFAULT,
        VShardId::new(0),
        dummy_plan,
        None,
    );
    live_task.resolved_now_ms = Some(EPOCH_MS + TTL_MS - 1);
    let no_rls = RlsWriteCheck::NoPolicyApplies;
    let res = core.execute_kv_incr_float(
        KvAtomicCtx {
            task: &live_task,
            did,
            tid,
            collection: "counters",
            key: b"f1",
            surrogate: Surrogate::new(1),
            rls_write_check: &no_rls,
            declared: &[],
        },
        "2.5",
        &KvCounterShape::Raw,
    );
    assert_eq!(res.status, Status::Ok);
    let body = json_from_msgpack(&res.payload).expect("decode incr_float");
    assert_eq!(
        body["value"].as_f64(),
        Some(12.5),
        "replica applying at resolved_now_ms before expiry must increment 10.0 -> 12.5, not reset to 2.5"
    );
}

/// Index registration is a replicated write: it backfills at the instant the
/// task carries, so every replica indexes the same rows.
#[test]
fn index_registration_backfills_at_the_task_instant() {
    use crate::data::executor::handlers::kv::index::KvRegisterIndexParams;

    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
    let mut task = make_default_task();
    task.resolved_now_ms = Some(EPOCH_MS);
    let did = task.request.database_id.as_u64();
    let tid = 1u64;
    let body = mp(json!({ "id": "p1", "score": 100 }));
    core.kv_engine
        .put(KvPutParams {
            database_id: did,
            tenant_id: tid,
            collection: "scores",
            key: b"p1",
            value: &body,
            ttl_ms: TTL_MS,
            now_ms: EPOCH_MS,
            surrogate: Surrogate::new(1),
        })
        .expect("seed put");

    let sort_cols = vec![("score".to_string(), "DESC".to_string())];
    let sorted = core.execute_kv_register_sorted_index(
        &task,
        KvRegisterSortedIndexParams {
            did,
            tid,
            collection: "scores",
            index_name: "lb",
            sort_columns: &sort_cols,
            key_column: "id",
            window_type: "none",
            window_timestamp_column: "",
            window_start_ms: 0,
            window_end_ms: 0,
        },
    );
    assert_eq!(
        json_from_msgpack(&sorted.payload).expect("sorted")["backfilled"],
        1
    );
    let secondary = core.execute_kv_register_index(
        &task,
        KvRegisterIndexParams {
            did,
            tid,
            collection: "scores",
            field: "score",
            field_position: 1,
            backfill: true,
        },
    );
    assert_eq!(
        json_from_msgpack(&secondary.payload).expect("secondary")["backfilled"],
        1
    );
}
