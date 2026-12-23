//! `MetaOp::DropTxnOverlay` must reap a columnar engine that a transaction
//! auto-created purely via statement-time staging (its rows never left the
//! per-txn overlay for the engine's memtable) — but ONLY while that engine
//! is still empty. On ROLLBACK the memtable is empty, so the phantom engine
//! is dropped; on COMMIT the memtable has already been populated by the
//! redo install, so the engine (and its rows) survive.
//!
//! Observed directly on `CoreLoop::columnar_engines` membership — the field
//! the fix mutates — because a leaked empty engine is invisible to ordinary
//! SELECTs (`execute_columnar_scan` returns an empty result identically for
//! an absent key and a present-but-empty engine).

use std::collections::HashMap;
use std::time::{Duration, Instant};

use nodedb_bridge::buffer::RingBuffer;
use nodedb_physical::physical_plan::MetaOp;
use nodedb_types::StorageKey;
use nodedb_types::Surrogate;
use nodedb_types::columnar::{ColumnDef, ColumnType, ColumnarSchema};
use nodedb_types::value::Value;

use crate::bridge::dispatch::{BridgeRequest, BridgeResponse};
use crate::bridge::envelope::{PhysicalPlan, Priority, Request, Status};
use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::handlers::transaction::stage_write::StageColumnarInsertParams;
use crate::data::executor::task::ExecutionTask;
use crate::types::{DatabaseId, ReadConsistency, RequestId, TenantId, TraceId, TxnId, VShardId};

const TID: u64 = 1;

fn make_core() -> (CoreLoop, tempfile::TempDir) {
    let dir = tempfile::tempdir().expect("tempdir");
    let (_req_tx, req_rx) = RingBuffer::channel::<BridgeRequest>(64);
    let (resp_tx, _resp_rx) = RingBuffer::channel::<BridgeResponse>(64);
    let core = CoreLoop::open(
        crate::data::executor::core_loop::CoreOpenParams::unencrypted(
            0,
            req_rx,
            resp_tx,
            dir.path(),
            std::sync::Arc::new(nodedb_types::OrdinalClock::new()),
            crate::data::executor::core_loop::test_governor(),
        ),
    )
    .expect("CoreLoop::open");
    (core, dir)
}

fn make_task() -> ExecutionTask {
    ExecutionTask::new(Request {
        request_id: RequestId::new(1),
        tenant_id: TenantId::new(TID),
        database_id: DatabaseId::DEFAULT,
        vshard_id: VShardId::new(0),
        stream: crate::bridge::envelope::RequestStream::Internal,
        plan: PhysicalPlan::Meta(MetaOp::Compact),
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
        admission: crate::bridge::envelope::Admission::Exempt(
            crate::bridge::envelope::ExemptReason::Read,
        ),
    })
}

/// Deterministic 2-column schema (`id` Int64 PK, `v` Float64) so the
/// engine's column order is fixed regardless of row `HashMap` iteration.
fn schema_bytes() -> Vec<u8> {
    let schema = ColumnarSchema::new(vec![
        ColumnDef::required("id", ColumnType::Int64).with_primary_key(),
        ColumnDef::nullable("v", ColumnType::Float64),
    ])
    .expect("valid schema");
    zerompk::to_msgpack_vec(&schema).expect("encode schema")
}

/// One-row payload `[{"id": id, "v": val}]` in the staging wire shape
/// `stage_columnar_insert` decodes.
fn payload(id: i64, val: f64) -> Vec<u8> {
    let mut obj = HashMap::new();
    obj.insert("id".to_string(), Value::Integer(id));
    obj.insert("v".to_string(), Value::Float(val));
    nodedb_types::value_to_msgpack(&Value::Array(vec![Value::Object(obj)])).expect("encode row")
}

/// Drive the real staging path: stage one columnar INSERT into a NEW
/// collection under `txn_id`. Returns the engine key it auto-registers.
fn stage_new_collection(
    core: &mut CoreLoop,
    task: &ExecutionTask,
    txn_id: TxnId,
    collection: &str,
) -> (DatabaseId, TenantId, String) {
    let sb = schema_bytes();
    let pl = payload(1, 1.0);
    let surrogates = [Surrogate::new(1)];
    let no_policy = nodedb_types::RlsWriteCheck::NoPolicyApplies;
    let resp = core.stage_columnar_insert(StageColumnarInsertParams {
        task,
        tid: TID,
        txn_id,
        collection,
        payload: &pl,
        surrogates: &surrogates,
        schema_bytes: &sb,
        intent: nodedb_physical::physical_plan::ColumnarInsertIntent::Insert,
        on_conflict_updates: &[],
        rls_write_check: &no_policy,
    });
    assert_eq!(
        resp.status,
        Status::Ok,
        "staged columnar insert into a new collection must succeed: {:?}",
        resp.error_code
    );
    (
        DatabaseId::DEFAULT,
        TenantId::new(TID),
        collection.to_string(),
    )
}

#[test]
fn rollback_drops_the_empty_txn_created_columnar_engine() {
    let (mut core, _dir) = make_core();
    let task = make_task();
    let txn_id = TxnId::new(42);

    let key = stage_new_collection(&mut core, &task, txn_id, "rolled_back");

    // Staging auto-created the engine and recorded it as txn-created; the
    // staged row lives only in the overlay, so the memtable is empty.
    assert!(
        core.columnar_engines.contains_key(&key),
        "staging must auto-register the columnar engine"
    );
    assert!(
        core.txn_created_columnar_engines
            .get(&txn_id)
            .is_some_and(|s| s.contains_key(&key)),
        "the newly-created engine must be tracked for this txn"
    );
    assert!(
        core.columnar_engines[&key].memtable().is_empty(),
        "staged rows go to the overlay, not the memtable — memtable stays empty"
    );

    // ROLLBACK path: DropTxnOverlay must reap the still-empty phantom engine.
    let resp = core.dispatch_meta(&task, TID, &MetaOp::DropTxnOverlay { txn_id });
    assert_eq!(resp.status, Status::Ok);

    // The core assertion. Pre-fix, `columnar_engines` still contains `key`
    // here (DropTxnOverlay only cleared the overlays) — so this FAILS on the
    // pre-fix tree and passes only once the empty engine is dropped.
    assert!(
        !core.columnar_engines.contains_key(&key),
        "a rolled-back txn must NOT leave a phantom empty columnar engine registered"
    );
    assert!(
        !core.txn_created_columnar_engines.contains_key(&txn_id),
        "per-txn created-engine tracking must be cleared on resolution"
    );
}

#[test]
fn rollback_hands_the_empty_engine_to_another_open_txn_that_staged_into_it() {
    let (mut core, _dir) = make_core();
    let task = make_task();
    let creator = TxnId::new(51);
    let heir = TxnId::new(52);

    let key = stage_new_collection(&mut core, &task, creator, "shared_new");
    let same_key = stage_new_collection(&mut core, &task, heir, "shared_new");
    assert_eq!(key, same_key);
    assert!(
        !core
            .txn_created_columnar_engines
            .get(&heir)
            .is_some_and(|s| s.contains_key(&key)),
        "only the first txn created the engine"
    );

    let resp = core.dispatch_meta(&task, TID, &MetaOp::DropTxnOverlay { txn_id: creator });
    assert_eq!(resp.status, Status::Ok);
    assert!(
        core.columnar_engines.contains_key(&key),
        "the engine another open txn staged into must survive the creator's rollback"
    );
    assert!(
        core.txn_created_columnar_engines
            .get(&heir)
            .is_some_and(|s| s.contains_key(&key)),
        "the heir takes over the cleanup of the engine"
    );
    assert!(!core.txn_created_columnar_engines.contains_key(&creator));

    let resp = core.dispatch_meta(&task, TID, &MetaOp::DropTxnOverlay { txn_id: heir });
    assert_eq!(resp.status, Status::Ok);
    assert!(
        !core.columnar_engines.contains_key(&key),
        "the heir's rollback drops the still-empty engine"
    );
    assert!(!core.txn_created_columnar_engines.contains_key(&heir));
}

#[test]
fn commit_keeps_the_populated_txn_created_columnar_engine() {
    let (mut core, _dir) = make_core();
    let task = make_task();
    let txn_id = TxnId::new(7);

    let key = stage_new_collection(&mut core, &task, txn_id, "committed");
    assert!(core.columnar_engines.contains_key(&key));

    // Mimic COMMIT: the redo install writes the committed row into the
    // engine's memtable BEFORE DropTxnOverlay dispatches.
    core.columnar_engines
        .get_mut(&key)
        .expect("engine present")
        .insert(&[Value::Integer(1), Value::Float(1.0)], 1)
        .expect("apply committed row to memtable");
    assert!(
        !core.columnar_engines[&key].memtable().is_empty(),
        "commit replay must populate the memtable"
    );

    let resp = core.dispatch_meta(&task, TID, &MetaOp::DropTxnOverlay { txn_id });
    assert_eq!(resp.status, Status::Ok);

    // Guards against an over-eager fix that drops every txn-created engine
    // unconditionally: a populated engine must survive COMMIT.
    assert!(
        core.columnar_engines.contains_key(&key),
        "a committed txn's populated columnar engine must stay registered"
    );
    assert!(
        !core.txn_created_columnar_engines.contains_key(&txn_id),
        "per-txn created-engine tracking must be cleared on commit too"
    );
}

#[test]
fn drop_does_not_touch_a_preexisting_engine_staged_into() {
    // An engine that already existed before the txn must never be tracked
    // or dropped, even if a staged insert routes through it.
    let (mut core, _dir) = make_core();
    let task = make_task();
    let txn_id = TxnId::new(9);
    let collection = "preexisting";

    // First txn creates + commits (memtable populated) — the engine is now
    // pre-existing committed state.
    let key = stage_new_collection(&mut core, &task, txn_id, collection);
    core.columnar_engines
        .get_mut(&key)
        .expect("engine present")
        .insert(&[Value::Integer(1), Value::Float(1.0)], 1)
        .expect("apply committed row");
    let resp = core.dispatch_meta(&task, TID, &MetaOp::DropTxnOverlay { txn_id });
    assert_eq!(resp.status, Status::Ok);
    assert!(core.columnar_engines.contains_key(&key));

    // Second txn stages into the SAME (now pre-existing) collection.
    let txn2 = TxnId::new(10);
    let sb = schema_bytes();
    let pl = payload(2, 2.0);
    let surrogates = [Surrogate::new(2)];
    let no_policy = nodedb_types::RlsWriteCheck::NoPolicyApplies;
    let resp = core.stage_columnar_insert(StageColumnarInsertParams {
        task: &task,
        tid: TID,
        txn_id: txn2,
        collection,
        payload: &pl,
        surrogates: &surrogates,
        schema_bytes: &sb,
        intent: nodedb_physical::physical_plan::ColumnarInsertIntent::Insert,
        on_conflict_updates: &[],
        rls_write_check: &no_policy,
    });
    assert_eq!(resp.status, Status::Ok);
    assert!(
        !core
            .txn_created_columnar_engines
            .get(&txn2)
            .is_some_and(|s| s.contains_key(&key)),
        "a pre-existing engine must NOT be tracked as txn-created"
    );

    // Rolling back the second txn must leave the pre-existing engine alone.
    let resp = core.dispatch_meta(&task, TID, &MetaOp::DropTxnOverlay { txn_id: txn2 });
    assert_eq!(resp.status, Status::Ok);
    assert!(
        core.columnar_engines.contains_key(&key),
        "rolling back a staged insert into a pre-existing engine must not drop it"
    );
}

#[test]
fn active_txn_overlays_gauge_tracks_overlay_lifecycle() {
    let (mut core, _dir) = make_core();
    let metrics = std::sync::Arc::new(crate::control::metrics::SystemMetrics::new());
    core.metrics = Some(metrics.clone());
    let txn_id = TxnId::new(99);

    let gauge = || {
        metrics
            .active_txn_overlays
            .load(std::sync::atomic::Ordering::Relaxed)
    };

    // Idle: nothing staged, gauge sits at zero.
    assert_eq!(gauge(), 0, "gauge must start at zero");

    // First materialization of the value/TTL overlay bumps the gauge to 1.
    let _ = core.txn_overlay_mut(txn_id);
    assert_eq!(gauge(), 1, "first overlay creation must bump the gauge");

    // A second access to the SAME transaction's overlay must NOT double-count.
    let _ = core.txn_overlay_mut(txn_id);
    assert_eq!(gauge(), 1, "re-accessing an existing overlay must not bump");

    // The parallel GRAPH overlay for the same txn is a distinct entry: 2.
    let _ = core.graph_txn_overlay_mut(txn_id);
    assert_eq!(gauge(), 2, "the graph overlay is a distinct tracked entry");

    // DropTxnOverlay removes both entries and decrements by the exact count.
    let task = make_task();
    let resp = core.dispatch_meta(&task, TID, &MetaOp::DropTxnOverlay { txn_id });
    assert_eq!(resp.status, Status::Ok);
    assert_eq!(
        gauge(),
        0,
        "dropping both overlays must return the gauge to zero"
    );
}

// ── Overlay lease GC (reap of abandoned per-txn staging overlays) ────
//
// Mirrors the reservation lease-GC pattern: a still-active transaction
// refreshes its stamp on every write AND every read, so only genuinely
// abandoned overlays (past `OVERLAY_LEASE_NS`) are reclaimed. Fully
// deterministic via the logical `OrdinalClock` — no sleeps.

use crate::data::executor::handlers::transaction::overlay_reap::OVERLAY_LEASE_NS;

#[test]
fn reap_reclaims_past_lease_overlay_and_spares_active_one() {
    let (mut core, _dir) = make_core();
    let metrics = std::sync::Arc::new(crate::control::metrics::SystemMetrics::new());
    core.metrics = Some(metrics.clone());
    let task = make_task();
    let gauge = || {
        metrics
            .active_txn_overlays
            .load(std::sync::atomic::Ordering::Relaxed)
    };

    let txn_a = TxnId::new(1001);
    let txn_b = TxnId::new(1002);

    // txn_A: value overlay (+ an auto-created, still-empty columnar engine)
    // plus a parallel graph overlay — all three leaking maps populated.
    let key_a = stage_new_collection(&mut core, &task, txn_a, "reap_a");
    core.graph_txn_overlay_mut(txn_a);
    assert!(core.txn_overlays.contains_key(&txn_a));
    assert!(core.graph_txn_overlays.contains_key(&txn_a));
    assert!(core.txn_created_columnar_engines.contains_key(&txn_a));

    // Freeze txn_A's newest stamp; everything staged after is strictly newer.
    let a_stamp = core.hlc.peek();

    // txn_B stages later, so its stamp is strictly greater than a_stamp.
    let _key_b = stage_new_collection(&mut core, &task, txn_b, "reap_b");
    core.graph_txn_overlay_mut(txn_b);
    assert_eq!(gauge(), 4, "two overlays each for txn_A and txn_B");

    // Advance the clock so the threshold (peek - LEASE) lands strictly above
    // txn_A's stamp but at-or-below txn_B's: a_stamp < threshold <= b_stamp.
    core.hlc.update_from_remote(a_stamp + OVERLAY_LEASE_NS + 1);

    core.reap_expired_overlays();

    // txn_A is past-lease: all three maps cleared, its empty auto-created
    // engine dropped, gauge decremented by its two overlays.
    assert!(
        !core.txn_overlays.contains_key(&txn_a),
        "past-lease txn_A value overlay must be reaped"
    );
    assert!(
        !core.graph_txn_overlays.contains_key(&txn_a),
        "past-lease txn_A graph overlay must be reaped"
    );
    assert!(
        !core.txn_created_columnar_engines.contains_key(&txn_a),
        "past-lease txn_A columnar tracking must be reaped"
    );
    assert!(
        !core.columnar_engines.contains_key(&key_a),
        "txn_A's still-empty auto-created engine must be dropped on reap"
    );
    assert_eq!(gauge(), 2, "gauge decremented by txn_A's two overlays");

    // txn_B is still active (stamp above threshold): spared entirely — the
    // active-txn-not-reaped safety half.
    assert!(
        core.txn_overlays.contains_key(&txn_b),
        "active txn_B value overlay must survive"
    );
    assert!(
        core.graph_txn_overlays.contains_key(&txn_b),
        "active txn_B graph overlay must survive"
    );
}

#[test]
fn read_your_own_write_refresh_spares_past_lease_overlay() {
    let (mut core, _dir) = make_core();
    let task = make_task();

    let txn_a = TxnId::new(2001);
    let key_a = stage_new_collection(&mut core, &task, txn_a, "refresh_a");
    let a_stamp = core.hlc.peek();

    // Advance so txn_A is nominally past-lease before the read.
    core.hlc.update_from_remote(a_stamp + OVERLAY_LEASE_NS + 1);

    // A real in-transaction READ (read-your-own-write scan merge) refreshes
    // the lease via the instrumented `touch_overlay` on the read path.
    let coll_key = (
        DatabaseId::DEFAULT,
        TenantId::new(TID),
        "refresh_a".to_string(),
    );
    let mut rows: Vec<(StorageKey, Vec<u8>)> = Vec::new();
    core.merge_overlay_into_scan(txn_a, &coll_key, &mut rows, &|_, _| true)
        .expect("merge");

    core.reap_expired_overlays();

    // The read refreshed txn_A's stamp to the current clock, so it survives
    // — proving refresh-on-access keeps a live read-only txn alive.
    assert!(
        core.txn_overlays.contains_key(&txn_a),
        "a txn refreshed by an in-txn read must NOT be reaped"
    );
    assert!(
        core.txn_created_columnar_engines.contains_key(&txn_a),
        "read-refreshed txn_A columnar tracking must be retained"
    );
    assert!(
        core.columnar_engines.contains_key(&key_a),
        "read-refreshed txn_A engine must be retained"
    );
}

// ── Spill directory lifecycle ────────────────────────────────────────

use crate::data::executor::handlers::transaction::overlay_gauge::txn_spill_dir;

/// Stage enough rows under a zero hot-tier threshold that the overlay
/// spills to its transaction's spill directory.
fn stage_spilled(core: &mut CoreLoop, txn_id: TxnId) -> std::path::PathBuf {
    core.query_tuning.max_txn_overlay_bytes = 0;
    let coll = (
        DatabaseId::DEFAULT,
        TenantId::new(TID),
        "spilled".to_string(),
    );
    for n in 1..=20u32 {
        let doc_id = nodedb_types::RowIdentity::from_user_key(format!("r{n}"));
        core.txn_overlay_mut(txn_id)
            .insert_put(coll.clone(), n, &doc_id, vec![n as u8; 64])
            .expect("stage a row");
    }
    let dir = txn_spill_dir(&core.data_dir, core.core_id, txn_id);
    assert!(dir.is_dir(), "the overlay spilled into {}", dir.display());
    dir
}

#[test]
fn drop_txn_overlay_removes_the_spill_directory() {
    let (mut core, _dir) = make_core();
    let txn_id = TxnId::new(41);
    let spill_dir = stage_spilled(&mut core, txn_id);

    let task = make_task();
    let resp = core.dispatch_meta(&task, TID, &MetaOp::DropTxnOverlay { txn_id });
    assert_eq!(resp.status, Status::Ok);
    assert!(
        !spill_dir.exists(),
        "DropTxnOverlay removes the spill directory"
    );
    assert!(!core.txn_overlays.contains_key(&txn_id));
}

#[test]
fn the_lease_reaper_removes_the_spill_directory() {
    let (mut core, _dir) = make_core();
    let txn_id = TxnId::new(42);
    let spill_dir = stage_spilled(&mut core, txn_id);

    let stamp = core.hlc.peek();
    core.hlc.update_from_remote(stamp + OVERLAY_LEASE_NS + 1);
    core.reap_expired_overlays();
    assert!(!core.txn_overlays.contains_key(&txn_id));
    assert!(
        !spill_dir.exists(),
        "the reaper removes the spill directory"
    );
}

#[test]
fn a_spill_directory_that_cannot_be_removed_fails_the_drop() {
    let (mut core, _dir) = make_core();
    let txn_id = TxnId::new(43);
    let _ = core.txn_overlay_mut(txn_id);
    // A file where the spill directory goes cannot be removed as one.
    let spill_dir = txn_spill_dir(&core.data_dir, core.core_id, txn_id);
    std::fs::create_dir_all(spill_dir.parent().expect("parent")).expect("parent dir");
    std::fs::write(&spill_dir, b"x").expect("blocking file");

    let task = make_task();
    let resp = core.dispatch_meta(&task, TID, &MetaOp::DropTxnOverlay { txn_id });
    assert_eq!(resp.status, Status::Error);
    assert!(
        !core.txn_overlays.contains_key(&txn_id),
        "the in-memory release runs before the directory error"
    );
}
