use std::time::{Duration, Instant};

use nodedb_bridge::buffer::RingBuffer;
use nodedb_columnar::MutationEngine;
use nodedb_types::Surrogate;
use nodedb_types::columnar::{ColumnDef, ColumnType, ColumnarSchema};
use nodedb_types::value::Value;

use crate::bridge::dispatch::{BridgeRequest, BridgeResponse};
use crate::bridge::envelope::{PhysicalPlan, Priority, Request};
use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::task::ExecutionTask;
use crate::types::{DatabaseId, ReadConsistency, RequestId, TenantId, TraceId, VShardId};

fn schema() -> ColumnarSchema {
    ColumnarSchema::new(vec![
        ColumnDef::required("id", ColumnType::Int64).with_primary_key(),
        ColumnDef::required("val", ColumnType::Int64),
    ])
    .expect("valid schema")
}

fn make_core() -> (CoreLoop, tempfile::TempDir) {
    let dir = tempfile::tempdir().unwrap();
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
        tenant_id: TenantId::new(1),
        database_id: DatabaseId::DEFAULT,
        vshard_id: VShardId::new(0),
        stream: crate::bridge::envelope::RequestStream::Internal,
        plan: PhysicalPlan::Meta(nodedb_physical::physical_plan::MetaOp::Compact),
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

/// Flush `rows` into a single flushed segment on `core`, mirroring the
/// production flush block in `handlers/columnar_write/insert.rs`.
fn insert_and_flush(
    core: &mut CoreLoop,
    collection: &str,
    rows: &[(i64, i64, Surrogate)],
) -> (DatabaseId, TenantId, String) {
    let key = (
        DatabaseId::DEFAULT,
        TenantId::new(1),
        collection.to_string(),
    );
    let mut engine = MutationEngine::new(collection.to_string(), schema());
    for (id, val, surr) in rows {
        engine
            .insert_with_surrogate(&[Value::Integer(*id), Value::Integer(*val)], *surr, *id)
            .expect("insert_with_surrogate");
    }

    let new_segment_id = engine.next_segment_id();
    let (seg_schema, columns, row_count) = engine.memtable_mut().drain_optimized();
    let flushed_surrogates: Vec<Option<Surrogate>> = engine.memtable_surrogates().to_vec();
    let memory = nodedb_mem::ScopedMemory::new(
        core.governor.clone(),
        key.0,
        key.1,
        nodedb_mem::EngineId::Columnar,
    );
    let bytes = nodedb_columnar::SegmentWriter::new(nodedb_columnar::writer::PROFILE_PLAIN, memory)
        .write_segment(&seg_schema, &columns, row_count, None)
        .expect("write_segment");

    core.columnar_flushed_segments
        .entry(key.clone())
        .or_default()
        .push(bytes);
    core.columnar_flushed_surrogates
        .entry(key.clone())
        .or_default()
        .push(flushed_surrogates);
    engine
        .on_memtable_flushed(new_segment_id)
        .expect("on_memtable_flushed");
    core.columnar_engines.insert(key.clone(), engine);
    key
}

/// Parse the response payload from `execute_columnar_materialize_scan`.
/// Returns `(surrogates, next_cursor)`.
fn parse_response(payload: &[u8]) -> (Vec<u32>, Vec<u8>) {
    use nodedb_query::msgpack_scan;

    if payload.is_empty() {
        return (Vec::new(), Vec::new());
    }
    let (outer_len, mut off) = msgpack_scan::array_header(payload, 0).expect("outer array");
    assert_eq!(outer_len, 2);
    let next_cursor = msgpack_scan::read_bin_advance(payload, &mut off)
        .expect("cursor bin")
        .to_vec();
    let (entry_count, mut entry_off) =
        msgpack_scan::array_header(payload, off).expect("entries array");
    let mut surrogates = Vec::with_capacity(entry_count);
    for _ in 0..entry_count {
        let (pair_len, mut pair_off) =
            msgpack_scan::array_header(payload, entry_off).expect("pair array");
        assert_eq!(pair_len, 3);
        let surrogate =
            msgpack_scan::read_u32_advance(payload, &mut pair_off).expect("surrogate u32");
        let _value = msgpack_scan::read_bin_advance(payload, &mut pair_off).expect("value bin");
        assert!(
            msgpack_scan::read_i64(payload, pair_off).is_some(),
            "a columnar row carries its version stamp"
        );
        pair_off = msgpack_scan::skip_value(payload, pair_off).expect("stamp");
        surrogates.push(surrogate);
        entry_off = pair_off;
    }
    (surrogates, next_cursor)
}

/// Flushed columnar segment rows with recorded surrogates must emit those
/// real surrogates — not the `encode_seg_row_as_u32` packed value — so that
/// the Control Plane's tombstone/copyup probe keys on the same value written
/// at flush time.
#[test]
fn flushed_segment_emits_real_surrogates() {
    let (mut core, _dir) = make_core();
    let coll = "mat_surr_test";

    let s10 = Surrogate::new(10);
    let s20 = Surrogate::new(20);
    let s30 = Surrogate::new(30);

    insert_and_flush(
        &mut core,
        coll,
        &[(1, 100, s10), (2, 200, s20), (3, 300, s30)],
    );

    let task = make_task();
    let resp = core.execute_columnar_materialize_scan(&task, coll, &[], 64, None);

    let (emitted_surrogates, next_cursor) = parse_response(resp.payload.as_bytes());

    assert!(
        next_cursor.is_empty(),
        "scan should be complete in one page"
    );
    assert_eq!(emitted_surrogates.len(), 3, "all three rows returned");

    // Real surrogates must match what was recorded at flush time.
    assert_eq!(emitted_surrogates[0], s10.as_u32());
    assert_eq!(emitted_surrogates[1], s20.as_u32());
    assert_eq!(emitted_surrogates[2], s30.as_u32());

    // Confirm none of the emitted values equal the synthetic fallback for
    // these positions: encode_seg_row_as_u32(seg_id=1, row_idx).
    let synthetic_row0 = super::encode_seg_row_as_u32(1, 0);
    let synthetic_row1 = super::encode_seg_row_as_u32(1, 1);
    let synthetic_row2 = super::encode_seg_row_as_u32(1, 2);
    assert_ne!(emitted_surrogates[0], synthetic_row0);
    assert_ne!(emitted_surrogates[1], synthetic_row1);
    assert_ne!(emitted_surrogates[2], synthetic_row2);
}

/// Paging across flushed segments and the memtable emits every row once.
/// A memtable cursor re-read every flushed segment, so each later page
/// repeated the flushed rows.
#[test]
fn memtable_cursor_does_not_reread_flushed_segments() {
    let (mut core, _dir) = make_core();
    let coll = "mat_cursor_test";
    let key = insert_and_flush(
        &mut core,
        coll,
        &[
            (1, 100, Surrogate::new(10)),
            (2, 200, Surrogate::new(20)),
            (3, 300, Surrogate::new(30)),
        ],
    );
    let engine = core.columnar_engines.get_mut(&key).expect("engine");
    for (id, surr) in [(4, 40), (5, 50)] {
        engine
            .insert_with_surrogate(
                &[Value::Integer(id), Value::Integer(id * 100)],
                Surrogate::new(surr),
                1,
            )
            .expect("memtable insert");
    }

    let task = make_task();
    let mut cursor: Vec<u8> = Vec::new();
    let mut seen: Vec<u32> = Vec::new();
    for _page in 0..10 {
        let resp = core.execute_columnar_materialize_scan(&task, coll, &cursor, 2, None);
        let (page, next) = parse_response(resp.payload.as_bytes());
        seen.extend(page);
        if next.is_empty() {
            break;
        }
        cursor = next;
    }
    assert_eq!(seen, vec![10, 20, 30, 40, 50]);
}
