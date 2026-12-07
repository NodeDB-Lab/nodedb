// SPDX-License-Identifier: BUSL-1.1

use std::sync::Arc;
use std::time::{Duration, Instant};

use nodedb_bridge::buffer::RingBuffer;
use nodedb_physical::physical_plan::{KvOp, MetaOp};
use nodedb_types::{QualifiedCollection, Surrogate};

use super::*;
use crate::bridge::dispatch::{BridgeRequest, BridgeResponse};
use crate::bridge::envelope::{Priority, Request, Status};
use crate::data::executor::handlers::transaction::overlay_gauge::txn_spill_dir;
use crate::data::executor::handlers::transaction::stage_write::kv_row_identity;
use crate::types::{DatabaseId, ReadConsistency, RequestId, TenantId, TraceId, VShardId};
use crate::wal::redo::frame::{RedoFrameTag, RedoFrames, decode_frame};
use crate::wal::{RedoRecord, RedoRowChange, RedoRowSource, RedoSubRecord};

const TID: u64 = 1;
const ROWS: u32 = 200;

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
            Arc::new(nodedb_types::OrdinalClock::new()),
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
        // no-determinism: test-only local request deadline; never persisted or replicated.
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

fn kv_write_plan() -> PhysicalPlan {
    PhysicalPlan::Kv(KvOp::Put {
        declared_columns: nodedb_physical::physical_plan::KvDeclaredColumns::none(),
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "cache"),
        key: Vec::new(),
        value: Vec::new(),
        ttl_ms: 0,
        surrogate: Surrogate::new(1),
        rls_write_check: nodedb_types::RlsWriteCheck::NoPolicyApplies,
        returning: None,
        rls_filters: Vec::new(),
        provenance: None,
    })
}

/// Stage `ROWS` KV rows under a zero hot-tier threshold, so the overlay
/// spills to disk.
fn stage_spilled_kv(core: &mut CoreLoop, txn: TxnId) {
    core.query_tuning.max_txn_overlay_bytes = 0;
    let coll = (DatabaseId::DEFAULT, TenantId::new(TID), "cache".to_string());
    for n in 0..ROWS {
        let key = format!("k{n:04}");
        core.txn_overlay_mut_for_tenant(TenantId::new(TID), txn)
            .insert_put(
                coll.clone(),
                n + 1,
                &kv_row_identity(key.as_bytes()),
                vec![n as u8; 48],
            )
            .expect("stage a row");
    }
    let dir = txn_spill_dir(&core.data_dir, core.core_id, txn);
    assert!(dir.is_dir(), "the overlay spilled into {}", dir.display());
}

fn read_part(
    core: &mut CoreLoop,
    txn: TxnId,
    part: u32,
    max_part_bytes: u64,
) -> Result<ResolvedTxnPart, ErrorCode> {
    let plans = if part == 0 {
        vec![kv_write_plan()]
    } else {
        Vec::new()
    };
    let resp = core.execute_resolve_txn_part(
        &make_task(),
        TID,
        PartRequest {
            txn_id: txn,
            part,
            max_part_bytes,
        },
        &plans,
    );
    if resp.status != Status::Ok {
        return Err(resp
            .error_code
            .as_deref()
            .cloned()
            .unwrap_or(ErrorCode::Internal {
                detail: "no error code".into(),
            }));
    }
    Ok(zerompk::from_msgpack(resp.payload.as_bytes()).expect("decode part"))
}

/// The lists the framed bytes hold.
fn decode_lists(bytes: &[u8]) -> (Vec<RedoRowSource>, Vec<RedoSubRecord>, Vec<RedoRowChange>) {
    let (mut sources, mut ops, mut changes) = (Vec::new(), Vec::new(), Vec::new());
    for frame in RedoFrames::new(bytes) {
        let (tag, body) = frame.expect("frame");
        match tag {
            RedoFrameTag::RowSource => sources.push(decode_frame(tag, body).expect("source")),
            RedoFrameTag::Op => ops.push(decode_frame(tag, body).expect("op")),
            RedoFrameTag::RowChange => changes.push(decode_frame(tag, body).expect("change")),
            other => panic!("a resolve frames no {other:?} record"),
        }
    }
    (sources, ops, changes)
}

/// The parts of a spilled overlay's resolve join to the lists a whole
/// resolve of the same overlay holds.
#[test]
fn a_cursor_resolve_of_a_spilled_overlay_matches_a_whole_resolve() {
    let (mut core, _dir) = make_core();
    let txn = TxnId::new(81);
    stage_spilled_kv(&mut core, txn);

    let whole = core.execute_resolve_txn(&make_task(), TID, txn, &[kv_write_plan()]);
    assert_eq!(whole.status, Status::Ok, "{whole:?}");
    let whole = RedoRecord::from_bytes(whole.payload.as_bytes()).expect("whole redo");
    assert_eq!(whole.ops.len(), ROWS as usize);

    let first = read_part(&mut core, txn, 0, 1024).expect("part 0");
    let opened = first.opened.clone().expect("part 0 reports the resolve");
    assert_eq!(opened.op_count, ROWS as u64);
    assert!(!first.done, "a 1 KiB part bound splits the redo");
    let mut joined = first.bytes.clone();
    let mut part = first;
    let mut count = 1u32;
    while !part.done {
        part = read_part(&mut core, txn, count, 1024).expect("next part");
        assert_eq!(part.index, count);
        assert!(part.opened.is_none());
        assert!(
            part.bytes.len() <= 1024,
            "a part of {} bytes",
            part.bytes.len()
        );
        joined.extend_from_slice(&part.bytes);
        count += 1;
    }
    assert!(count > 5, "{count} parts");
    assert_eq!(joined.len() as u64, opened.len);
    let (sources, ops, changes) = decode_lists(&joined);
    assert_eq!(ops, whole.ops);
    assert_eq!(changes, whole.row_changes);
    assert_eq!(sources, whole.row_sources);
    assert!(
        !core.resolve_cursors.is_open(txn),
        "the last part closes the cursor"
    );
}

/// A rollback drops the overlay and the open cursor with it. A later
/// part is refused.
#[test]
fn a_rollback_drops_the_resolve_cursor() {
    let (mut core, _dir) = make_core();
    let txn = TxnId::new(82);
    stage_spilled_kv(&mut core, txn);
    let first = read_part(&mut core, txn, 0, 1024).expect("part 0");
    assert!(!first.done);
    assert!(core.resolve_cursors.is_open(txn));

    // The release `DropTxnOverlay` runs on rollback.
    core.drop_overlay_entry(txn).expect("drop overlay");
    assert!(!core.resolve_cursors.is_open(txn));
    assert!(read_part(&mut core, txn, 1, 1024).is_err());
}

/// A repeated part 0 resolves again from the start.
#[test]
fn a_repeated_part_zero_reopens_the_cursor() {
    let (mut core, _dir) = make_core();
    let txn = TxnId::new(83);
    stage_spilled_kv(&mut core, txn);
    let first = read_part(&mut core, txn, 0, 1024).expect("part 0");
    let _ = read_part(&mut core, txn, 1, 1024).expect("part 1");
    let again = read_part(&mut core, txn, 0, 1024).expect("part 0 again");
    assert_eq!(again.bytes, first.bytes);
    assert!(
        read_part(&mut core, txn, 2, 1024).is_err(),
        "part 1 is next"
    );
    assert!(read_part(&mut core, txn, 1, 1024).is_ok());
}

#[test]
fn overlay_only_open_resolve_cursor_resolves_without_cp_plans() {
    let (mut core, _dir) = make_core();
    core.query_tuning.max_txn_overlay_bytes = 0;
    let txn = TxnId::new(84);
    let coll = (DatabaseId::DEFAULT, TenantId::new(TID), "docs".to_string());
    for n in 0..40u32 {
        let mut obj = std::collections::HashMap::new();
        obj.insert(
            "id".to_owned(),
            nodedb_types::Value::String(format!("d{n:03}")),
        );
        let body = nodedb_types::value_to_msgpack(&nodedb_types::Value::Object(obj))
            .expect("encode document");
        core.txn_overlay_mut_for_tenant(TenantId::new(TID), txn)
            .insert_put(
                coll.clone(),
                n + 1,
                &nodedb_types::RowIdentity::from_user_key(format!("d{n:03}")),
                body,
            )
            .expect("stage doc");
    }
    let task = make_task();
    let whole = core.execute_resolve_txn(&task, TID, txn, &[]);
    assert_eq!(whole.status, Status::Ok, "{whole:?}");
    let whole = RedoRecord::from_bytes(whole.payload.as_bytes()).expect("whole redo");
    assert_eq!(whole.ops.len(), 40);

    let first = core
        .open_resolve_cursor(
            &task,
            TID,
            PartRequest {
                txn_id: txn,
                part: 0,
                max_part_bytes: 1024,
            },
            &[],
        )
        .expect("open overlay-only resolve cursor");
    let opened = first.opened.clone().expect("part 0 reports opened");
    assert_eq!(opened.op_count, 40);
    assert!(!first.done);
    let mut joined = first.bytes;
    let mut next = 1u32;
    loop {
        let resp = core.execute_resolve_txn_part(
            &task,
            TID,
            PartRequest {
                txn_id: txn,
                part: next,
                max_part_bytes: 1024,
            },
            &[],
        );
        assert_eq!(resp.status, Status::Ok, "{resp:?}");
        let part: ResolvedTxnPart =
            zerompk::from_msgpack(resp.payload.as_bytes()).expect("decode part");
        joined.extend_from_slice(&part.bytes);
        if part.done {
            break;
        }
        next += 1;
    }
    assert_eq!(joined.len() as u64, opened.len);
    let (sources, ops, changes) = decode_lists(&joined);
    assert_eq!(ops.len(), whole.ops.len());
    for (got, expected) in ops.iter().zip(&whole.ops) {
        assert_eq!(got.record_type, expected.record_type);
        let mut got_val = nodedb_types::value_from_msgpack(&got.payload).expect("decode got");
        let mut exp_val =
            nodedb_types::value_from_msgpack(&expected.payload).expect("decode expected");
        // Document redo sub-records stamp wall-clock nanoseconds at index 5.
        if let (nodedb_types::Value::Array(g), nodedb_types::Value::Array(e)) =
            (&mut got_val, &mut exp_val)
            && g.len() == 8
            && e.len() == 8
        {
            g[5] = nodedb_types::Value::Null;
            e[5] = nodedb_types::Value::Null;
        }
        assert_eq!(got_val, exp_val);
    }
    assert_eq!(changes, whole.row_changes);
    assert_eq!(sources, whole.row_sources);
    assert!(!core.resolve_cursors.is_open(txn));
}

#[test]
fn resolve_spill_enforces_quota_and_releases_on_cursor_drain_or_drop() {
    let (mut core, _dir) = make_core();
    let tid = TenantId::new(TID);
    let txn = TxnId::new(85);
    stage_spilled_kv(&mut core, txn);
    let overlay_bytes = core.spill_quota.active_bytes(tid);
    assert!(overlay_bytes > 0);

    // Restrict tenant limit just above overlay usage so the resolve spill file trips 54000.
    core.spill_quota.set_tenant_limit(tid, overlay_bytes + 512);
    let err = read_part(&mut core, txn, 0, 1024).unwrap_err();
    assert!(
        matches!(err, ErrorCode::ExecutionLimitExceeded { .. }),
        "expected ExecutionLimitExceeded, got {err:?}"
    );
    assert!(!core.resolve_cursors.is_open(txn));
    assert_eq!(
        core.spill_quota.active_bytes(tid),
        overlay_bytes,
        "aborted resolve must leave only existing overlay spill bytes"
    );

    // Raise limit so resolve spill fits, verify active bytes rise during cursor and drain to 0 at end.
    core.spill_quota
        .set_tenant_limit(tid, overlay_bytes + 256 * 1024);
    let first = read_part(&mut core, txn, 0, 1024).expect("part 0");
    assert!(!first.done);
    let with_cursor = core.spill_quota.active_bytes(tid);
    assert!(with_cursor > overlay_bytes);

    let mut part = first;
    let mut next = 1u32;
    while !part.done {
        part = read_part(&mut core, txn, next, 1024).expect("next part");
        next += 1;
    }
    assert_eq!(
        core.spill_quota.active_bytes(tid),
        overlay_bytes,
        "closing finished resolve cursor must release all resolve spill bytes"
    );

    core.drop_overlay_entry(txn).expect("drop overlay");
    assert_eq!(core.spill_quota.active_bytes(tid), 0);
}
