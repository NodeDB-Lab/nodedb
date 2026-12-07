// SPDX-License-Identifier: BUSL-1.1

//! Tests for streamed Calvin staging (`CalvinStagePart` + `CalvinStageFinish`).

use nodedb_physical::physical_plan::{
    DocumentOp, KvOp, PhysicalPlan, ReturningColumns, ReturningSpec,
};
use nodedb_types::calvin::{EngineTag, ReadKeyIdent, VersionedReadEntry};
use nodedb_types::{DatabaseId, KeyRepr, QualifiedCollection, Surrogate, TenantId};

use super::shared::CalvinExecCtx;
use super::shared::test_support::{bulk_delete_plan, doc_value, make_task, seed_row};
use super::snapshot_vote::CalvinSnapshot;
use crate::bridge::envelope::{ErrorCode, StageVote, Status};
use crate::data::executor::core_loop::newest_ordinals::collection_vshard;
use crate::data::executor::core_loop::tests::{make_core_with_dir, task_with_vshard};
use crate::data::executor::handlers::control::calvin_txn_id::calvin_synthetic_txn_id;
use crate::data::executor::handlers::transaction::overlay_gauge::txn_spill_dir;

fn returning_insert(doc_id: &str, surrogate: u32, val: &str) -> PhysicalPlan {
    PhysicalPlan::Document(DocumentOp::PointInsert {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "orders"),
        document_id: doc_id.to_string(),
        value: doc_value("a", val),
        if_absent: false,
        surrogate: Surrogate::new(surrogate),
        returning: Some(ReturningSpec {
            columns: ReturningColumns::Star,
            precommit: None,
        }),
        rls_filters: Vec::new(),
        resolved_sum_targets: Vec::new(),
        deferred_sum_targets: Vec::new(),
        rls_write_check: nodedb_types::RlsWriteCheck::NoPolicyApplies,
        valid_time: Default::default(),
    })
}

fn kv_put(key: &[u8], val: &[u8], surrogate: u32) -> PhysicalPlan {
    PhysicalPlan::Kv(KvOp::Put {
        declared_columns: nodedb_physical::physical_plan::KvDeclaredColumns::none(),
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "cache"),
        key: key.to_vec(),
        value: val.to_vec(),
        ttl_ms: 0,
        surrogate: Surrogate::new(surrogate),
        rls_write_check: nodedb_types::RlsWriteCheck::NoPolicyApplies,
        returning: None,
        rls_filters: Vec::new(),
        provenance: None,
    })
}

#[test]
fn streamed_stage_and_resolve_matches_static_redo_and_vote() {
    let dir_static = tempfile::tempdir().unwrap();
    let (mut core_static, _tx1, _rx1) = make_core_with_dir(dir_static.path());
    let dir_stream = tempfile::tempdir().unwrap();
    let (mut core_stream, _tx2, _rx2) = make_core_with_dir(dir_stream.path());

    let part1 = vec![returning_insert("d1", 10, "one"), kv_put(b"k1", b"v1", 11)];
    let part2 = vec![returning_insert("d2", 12, "two")];
    let all_plans = [part1.clone(), part2.clone()].concat();

    let orders_vshard = collection_vshard(DatabaseId::DEFAULT, "orders").unwrap();
    let task = task_with_vshard(orders_vshard);
    let tenant = TenantId::new(1);
    let epoch = 9;
    let position = 3;
    let epoch_system_ms = 1_700_000_000_000;
    let snap_ordinal = epoch_system_ms * nodedb_types::NANOS_PER_MS;
    let reads = vec![VersionedReadEntry {
        engine: EngineTag::Document,
        collection: "orders".into(),
        key: ReadKeyIdent::Point(KeyRepr::Surrogate(10)),
        home_vshard: None,
    }];

    let static_resp = core_static.execute_calvin_execute_static(
        &task,
        CalvinExecCtx {
            epoch,
            position,
            epoch_system_ms,
        },
        &tenant,
        &all_plans,
        CalvinSnapshot {
            reads: &reads,
            ordinal: Some(snap_ordinal),
        },
        &[],
    );

    let p1_resp = core_stream.execute_calvin_stage_part(
        &task,
        CalvinExecCtx {
            epoch,
            position,
            epoch_system_ms,
        },
        &tenant,
        &part1,
        &[],
    );
    assert_eq!(p1_resp.status, Status::Ok);
    let p2_resp = core_stream.execute_calvin_stage_part(
        &task,
        CalvinExecCtx {
            epoch,
            position,
            epoch_system_ms,
        },
        &tenant,
        &part2,
        &[],
    );
    assert_eq!(p2_resp.status, Status::Ok);

    let synth = calvin_synthetic_txn_id(epoch, position, orders_vshard.as_u32()).unwrap();
    let plans_bin =
        txn_spill_dir(&core_stream.data_dir, core_stream.core_id, synth).join("plans.bin");
    assert!(plans_bin.exists(), "streamed part must spill plans.bin");

    let stream_resp = core_stream.execute_calvin_stage_finish(
        &task,
        CalvinExecCtx {
            epoch,
            position,
            epoch_system_ms,
        },
        &tenant,
        CalvinSnapshot {
            reads: &reads,
            ordinal: Some(snap_ordinal),
        },
    );

    assert_eq!(static_resp.status, Status::Ok);
    assert_eq!(stream_resp.status, Status::Ok);
    assert_eq!(static_resp.stage_vote, Some(StageVote::Commit));
    assert_eq!(stream_resp.stage_vote, static_resp.stage_vote);
    assert_eq!(
        stream_resp.payload.as_bytes(),
        static_resp.payload.as_bytes()
    );

    let static_resolved = core_static
        .calvin_resolve_whole(&task, epoch, position)
        .expect("static resolve");
    let stream_resolved = core_stream
        .calvin_resolve_whole(&task, epoch, position)
        .expect("stream resolve");
    assert_eq!(stream_resolved.redo, static_resolved.redo);
    assert_eq!(stream_resolved.reply, static_resolved.reply);

    let drop_resp = core_stream.execute_calvin_drop(&task, epoch, position);
    assert_eq!(drop_resp.status, Status::Ok);
    assert!(!plans_bin.exists(), "drop removes spilled plans.bin");
}

#[test]
fn streamed_stage_mid_stream_error_cleans_session_overlay_and_spill() {
    let dir = tempfile::tempdir().unwrap();
    let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
    seed_row(&mut core, "orders", 10);
    seed_row(&mut core, "orders", 11);

    let task = make_task();
    let tenant = TenantId::new(1);
    let epoch = 12;
    let position = 1;
    let epoch_system_ms = 100;
    let vshard = task.request.vshard_id.as_u32();
    let synth = calvin_synthetic_txn_id(epoch, position, vshard).unwrap();
    let spill_dir = txn_spill_dir(&core.data_dir, core.core_id, synth);

    let p1 = core.execute_calvin_stage_part(
        &task,
        CalvinExecCtx {
            epoch,
            position,
            epoch_system_ms,
        },
        &tenant,
        &[returning_insert("d1", 20, "one")],
        &[],
    );
    assert_eq!(p1.status, Status::Ok);
    assert!(
        core.calvin
            .stage_sessions
            .contains_key(&(epoch, position, vshard))
    );
    assert!(spill_dir.join("plans.bin").exists());

    // Part 1 fails due to OLLP predicted surrogate drift.
    let p2 = core.execute_calvin_stage_part(
        &task,
        CalvinExecCtx {
            epoch,
            position,
            epoch_system_ms,
        },
        &tenant,
        &[bulk_delete_plan("orders", Some(vec![10]))],
        &[],
    );
    assert_eq!(p2.status, Status::Error);
    assert_eq!(p2.stage_vote, Some(StageVote::PredictionDrift));
    assert!(
        !core
            .calvin
            .stage_sessions
            .contains_key(&(epoch, position, vshard))
    );
    assert!(
        !core
            .calvin
            .commit_pending
            .contains_key(&(epoch, position, vshard))
    );
    assert!(!core.txn_overlays.contains_key(&synth));
    assert!(
        !spill_dir.exists(),
        "mid-stream error must remove spill dir"
    );
}

#[test]
fn calvin_drop_cleans_partial_stage_session_and_spill() {
    let dir = tempfile::tempdir().unwrap();
    let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
    let task = make_task();
    let tenant = TenantId::new(1);
    let epoch = 13;
    let position = 4;
    let epoch_system_ms = 200;
    let vshard = task.request.vshard_id.as_u32();
    let synth = calvin_synthetic_txn_id(epoch, position, vshard).unwrap();
    let spill_dir = txn_spill_dir(&core.data_dir, core.core_id, synth);

    let p1 = core.execute_calvin_stage_part(
        &task,
        CalvinExecCtx {
            epoch,
            position,
            epoch_system_ms,
        },
        &tenant,
        &[kv_put(b"k1", b"v1", 7)],
        &[],
    );
    assert_eq!(p1.status, Status::Ok);
    assert!(spill_dir.join("plans.bin").exists());

    let drop_resp = core.execute_calvin_drop(&task, epoch, position);
    assert_eq!(drop_resp.status, Status::Ok);
    assert!(
        !core
            .calvin
            .stage_sessions
            .contains_key(&(epoch, position, vshard))
    );
    assert!(
        !core
            .calvin
            .commit_pending
            .contains_key(&(epoch, position, vshard))
    );
    assert!(!core.txn_overlays.contains_key(&synth));
    assert!(
        !spill_dir.exists(),
        "CalvinDrop must remove partial spill dir"
    );
}

#[test]
fn streamed_stage_vote_matches_static_on_serialization_conflict() {
    let dir_static = tempfile::tempdir().unwrap();
    let (mut core_static, _tx1, _rx1) = make_core_with_dir(dir_static.path());
    let dir_stream = tempfile::tempdir().unwrap();
    let (mut core_stream, _tx2, _rx2) = make_core_with_dir(dir_stream.path());

    // Store row 10 at a newer ordinal than snapshot 50 on both cores.
    for core in [&mut core_static, &mut core_stream] {
        core.sparse
            .put(
                DatabaseId::DEFAULT.as_u64(),
                1,
                "orders",
                &nodedb_types::StorageKey::for_surrogate(Surrogate::new(10)),
                &doc_value("a", "newer"),
                100,
            )
            .expect("store newer version");
    }

    let part1 = vec![returning_insert("d1", 11, "one")];
    let orders_vshard = collection_vshard(DatabaseId::DEFAULT, "orders").unwrap();
    let task = task_with_vshard(orders_vshard);
    let tenant = TenantId::new(1);
    let reads = vec![VersionedReadEntry {
        engine: EngineTag::Document,
        collection: "orders".into(),
        key: ReadKeyIdent::Point(KeyRepr::Surrogate(10)),
        home_vshard: None,
    }];
    let ctx = || CalvinExecCtx {
        epoch: 14,
        position: 2,
        epoch_system_ms: 1_700_000_000_000,
    };

    let static_resp = core_static.execute_calvin_execute_static(
        &task,
        ctx(),
        &tenant,
        &part1,
        CalvinSnapshot {
            reads: &reads,
            ordinal: Some(50),
        },
        &[],
    );
    let p1 = core_stream.execute_calvin_stage_part(&task, ctx(), &tenant, &part1, &[]);
    assert_eq!(p1.status, Status::Ok);
    let stream_resp = core_stream.execute_calvin_stage_finish(
        &task,
        ctx(),
        &tenant,
        CalvinSnapshot {
            reads: &reads,
            ordinal: Some(50),
        },
    );

    assert_eq!(static_resp.status, Status::Ok);
    assert_eq!(stream_resp.status, Status::Ok);
    assert_eq!(
        static_resp.stage_vote,
        Some(StageVote::SerializationConflict)
    );
    assert_eq!(stream_resp.stage_vote, static_resp.stage_vote);
    assert_eq!(
        stream_resp.payload.as_bytes(),
        static_resp.payload.as_bytes()
    );
}

#[test]
fn streamed_stage_spill_enforces_quota_and_releases_on_error_and_drop() {
    let dir = tempfile::tempdir().unwrap();
    let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
    let task = make_task();
    let tenant = TenantId::new(77);
    let epoch = 15;
    let position = 1;
    let epoch_system_ms = 300;
    let vshard = task.request.vshard_id.as_u32();
    let synth = calvin_synthetic_txn_id(epoch, position, vshard).unwrap();
    let spill_dir = txn_spill_dir(&core.data_dir, core.core_id, synth);

    let big_val = vec![b'z'; 512];
    core.spill_quota.set_tenant_limit(tenant, 900);

    let p1 = core.execute_calvin_stage_part(
        &task,
        CalvinExecCtx {
            epoch,
            position,
            epoch_system_ms,
        },
        &tenant,
        &[kv_put(b"k1", &big_val, 1)],
        &[],
    );
    assert_eq!(p1.status, Status::Ok, "{:?}", p1.error_code);
    let after_p1 = core.spill_quota.active_bytes(tenant);
    assert!(after_p1 > 512 && after_p1 <= 900);

    let p2 = core.execute_calvin_stage_part(
        &task,
        CalvinExecCtx {
            epoch,
            position,
            epoch_system_ms,
        },
        &tenant,
        &[kv_put(b"k2", &big_val, 2)],
        &[],
    );
    assert_eq!(p2.status, Status::Error);
    assert!(matches!(
        p2.error_code.as_deref(),
        Some(ErrorCode::ExecutionLimitExceeded { .. })
    ));
    assert_eq!(p2.stage_vote, Some(StageVote::ParticipantError));
    assert!(!spill_dir.exists());
    assert_eq!(core.spill_quota.active_bytes(tenant), 0);

    // Verify full lifecycle release through CalvinStageFinish -> CalvinDrop.
    core.spill_quota.set_tenant_limit(tenant, 4096);
    let ok_p1 = core.execute_calvin_stage_part(
        &task,
        CalvinExecCtx {
            epoch: epoch + 1,
            position,
            epoch_system_ms,
        },
        &tenant,
        &[kv_put(b"k1", &big_val, 3)],
        &[],
    );
    assert_eq!(ok_p1.status, Status::Ok);
    let fin = core.execute_calvin_stage_finish(
        &task,
        CalvinExecCtx {
            epoch: epoch + 1,
            position,
            epoch_system_ms,
        },
        &tenant,
        CalvinSnapshot::NONE,
    );
    assert_eq!(fin.status, Status::Ok);
    assert!(core.spill_quota.active_bytes(tenant) > 0);

    let drop_resp = core.execute_calvin_drop(&task, epoch + 1, position);
    assert_eq!(drop_resp.status, Status::Ok);
    assert_eq!(core.spill_quota.active_bytes(tenant), 0);
}
