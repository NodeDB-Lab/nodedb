//! Cross-engine prefilter coverage for FLUSHED plain-columnar segments.
//!
//! Rows that live only in a flushed segment (drained out of the live
//! memtable) are visible to a prefiltered scan and are filtered per-row by
//! their cross-engine surrogate, instead of being skipped wholesale. Each
//! test forces a real flush — drain the memtable, encode a `SegmentWriter`
//! segment, push the bytes + the captured surrogate sidecar in lockstep,
//! then `on_memtable_flushed` clears the memtable — so the rows truly exist
//! only in the flushed segment before the scan runs. This mirrors the
//! production flush block in `handlers/columnar_write/insert.rs`.

use std::time::{Duration, Instant};

use nodedb_bridge::buffer::RingBuffer;
use nodedb_columnar::MutationEngine;
use nodedb_types::columnar::{ColumnDef, ColumnType, ColumnarSchema};
use nodedb_types::value::Value;
use nodedb_types::{NdbDateTime, Surrogate, SurrogateBitmap};

use crate::bridge::dispatch::{BridgeRequest, BridgeResponse};
use crate::bridge::envelope::{PhysicalPlan, Priority, Request};
use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::task::ExecutionTask;
use crate::types::{DatabaseId, ReadConsistency, RequestId, TenantId, TraceId, VShardId};

use super::ColumnarScanParams;

const MICROS: i64 = 1_583_402_400_000_000;

fn schema() -> ColumnarSchema {
    ColumnarSchema::new(vec![
        ColumnDef::required("id", ColumnType::Int64).with_primary_key(),
        ColumnDef::required("name", ColumnType::String),
        ColumnDef::required("at", ColumnType::Timestamp),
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
        // Plan is irrelevant: `execute_columnar_scan` is called directly
        // with `ColumnarScanParams` and only reads `database_id`/`tenant_id`.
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

fn engine_key(collection: &str) -> (DatabaseId, TenantId, String) {
    (
        DatabaseId::DEFAULT,
        TenantId::new(1),
        collection.to_string(),
    )
}

fn row(id: i64, name: &str) -> [Value; 3] {
    [
        Value::Integer(id),
        Value::String(name.into()),
        Value::NaiveDateTime(NdbDateTime::from_micros(MICROS)),
    ]
}

/// Run the EXACT production flush sequence on `engine` so its memtable
/// rows end up only in a flushed segment, populating both lockstep maps
/// on `core`.
fn flush(core: &mut CoreLoop, key: &(DatabaseId, TenantId, String), engine: &mut MutationEngine) {
    // ── Mirror handlers/columnar_write/insert.rs flush block ────────────
    let new_segment_id = engine.next_segment_id();
    let (seg_schema, columns, row_count) = engine.memtable_mut().drain_optimized();
    // Capture surrogates BEFORE `on_memtable_flushed` clears them.
    let flushed_surrogates: Vec<Option<Surrogate>> = engine.memtable_surrogates().to_vec();
    assert_eq!(
        row_count,
        flushed_surrogates.len(),
        "drained row_count must equal captured surrogate count"
    );
    let memory = nodedb_mem::ScopedMemory::new(
        core.governor.clone(),
        key.0,
        key.1,
        nodedb_mem::EngineId::Columnar,
    );
    let bytes = nodedb_columnar::SegmentWriter::new(nodedb_columnar::writer::PROFILE_PLAIN, memory)
        .write_segment(&seg_schema, &columns, row_count, None)
        .expect("write_segment");
    // Lockstep push: both maps, same key, same order.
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

    // After flush the memtable is empty: rows live ONLY in the segment.
    assert_eq!(
        engine.memtable_surrogates().len(),
        0,
        "memtable surrogates cleared after flush"
    );
}

/// Insert `(id, name, surrogate)` rows into a fresh engine, then flush so
/// the rows end up only in a flushed segment. Registers the engine on
/// `core`. Returns the engine key.
fn insert_and_flush(
    core: &mut CoreLoop,
    collection: &str,
    rows: &[(i64, &str, Surrogate)],
) -> (DatabaseId, TenantId, String) {
    let key = engine_key(collection);
    let mut engine = MutationEngine::new(collection.to_string(), schema());
    for (id, name, surr) in rows {
        engine
            .insert_with_surrogate(&row(*id, name), *surr, *id)
            .expect("insert_with_surrogate");
    }
    flush(core, &key, &mut engine);
    core.columnar_engines.insert(key.clone(), engine);
    key
}

fn scan_params<'a>(
    collection: &'a str,
    prefilter: Option<&'a SurrogateBitmap>,
) -> ColumnarScanParams<'a> {
    scan_params_with_rls(collection, prefilter, &[])
}

fn scan_params_with_rls<'a>(
    collection: &'a str,
    prefilter: Option<&'a SurrogateBitmap>,
    rls_filters: &'a [u8],
) -> ColumnarScanParams<'a> {
    ColumnarScanParams {
        collection,
        projection: &[],
        limit: usize::MAX,
        filters: &[],
        rls_filters,
        sort_keys: &[],
        system_time: nodedb_types::SystemTimeScope::Current,
        valid_at_ms: None,
        prefilter,
        computed_columns: &[],
        txn_id: None,
    }
}

/// A read policy `name = <name>`, encoded the way the planner ships it.
fn policy_name_eq(name: &str) -> Vec<u8> {
    let filter = crate::bridge::scan_filter::ScanFilter {
        field: "name".into(),
        op: crate::bridge::scan_filter::FilterOp::Eq,
        value: Value::String(name.into()),
        clauses: vec![],
        expr: None,
    };
    zerompk::to_msgpack_vec(&vec![filter]).expect("encode policy")
}

fn decode_rows(payload: &[u8]) -> Vec<Value> {
    let rows = crate::data::executor::response_codec::decode_row_payload_value(
        payload,
        crate::data::executor::response_codec::RowContext::Flat,
    );
    match rows.expect("decode scan payload") {
        Value::Array(rows) => rows,
        other => panic!("scan payload must be an array of rows: {other:?}"),
    }
}

/// Run a prefiltered scan and return the decoded result rows.
fn scan_with_prefilter(
    core: &mut CoreLoop,
    collection: &str,
    prefilter: Option<&SurrogateBitmap>,
) -> Vec<Value> {
    let task = make_task();
    let resp = core.execute_columnar_scan(&task, scan_params(collection, prefilter));
    decode_rows(resp.payload.as_bytes())
}

fn field<'a>(row: &'a Value, name: &str) -> Option<&'a Value> {
    match row {
        Value::Object(map) => map.get(name),
        _ => None,
    }
}

fn ids(rows: &[Value]) -> Vec<i64> {
    let mut v: Vec<i64> = rows
        .iter()
        .filter_map(|r| match field(r, "id") {
            Some(Value::Integer(i)) => Some(*i),
            _ => None,
        })
        .collect();
    v.sort_unstable();
    v
}

/// A prefilter that includes SOME flushed-row surrogates must return
/// exactly those rows — proving flushed rows are prefiltered, not
/// skipped wholesale.
#[test]
fn flushed_rows_are_prefiltered_not_skipped() {
    let (mut core, _dir) = make_core();
    let coll = "cf_some";
    insert_and_flush(
        &mut core,
        coll,
        &[
            (1, "a", Surrogate(101)),
            (2, "b", Surrogate(102)),
            (3, "c", Surrogate(103)),
        ],
    );

    let mut bitmap = SurrogateBitmap::new();
    bitmap.insert(Surrogate(101));
    bitmap.insert(Surrogate(103));

    let rows = scan_with_prefilter(&mut core, coll, Some(&bitmap));
    assert_eq!(
        ids(&rows),
        vec![1, 3],
        "only rows whose surrogate is in the bitmap come back"
    );
}

/// A prefilter that includes NONE of the surrogates must return zero rows.
#[test]
fn flushed_rows_empty_prefilter_returns_nothing() {
    let (mut core, _dir) = make_core();
    let coll = "cf_none";
    insert_and_flush(
        &mut core,
        coll,
        &[(1, "a", Surrogate(201)), (2, "b", Surrogate(202))],
    );

    let mut bitmap = SurrogateBitmap::new();
    bitmap.insert(Surrogate(999)); // no overlap

    let rows = scan_with_prefilter(&mut core, coll, Some(&bitmap));
    assert!(
        rows.is_empty(),
        "no surrogate matches => zero rows, got {}",
        rows.len()
    );
}

/// Sanity: with NO prefilter all flushed rows are returned (the gate only
/// applies when a prefilter is present).
#[test]
fn flushed_rows_no_prefilter_returns_all() {
    let (mut core, _dir) = make_core();
    let coll = "cf_all";
    insert_and_flush(
        &mut core,
        coll,
        &[
            (1, "a", Surrogate(301)),
            (2, "b", Surrogate(302)),
            (3, "c", Surrogate(303)),
        ],
    );

    let rows = scan_with_prefilter(&mut core, coll, None);
    assert_eq!(ids(&rows), vec![1, 2, 3]);
}

/// A declared `TIMESTAMP` cell is the same naive instant whether the row
/// is read from the live memtable or from a flushed segment.
#[test]
fn a_timestamp_cell_is_the_same_instant_before_and_after_flush() {
    let (mut core, _dir) = make_core();
    let coll = "cf_instant";
    let key = engine_key(coll);
    let mut engine = MutationEngine::new(coll.to_string(), schema());
    engine
        .insert_with_surrogate(&row(1, "live"), Surrogate(701), 1)
        .expect("insert_with_surrogate");
    core.columnar_engines.insert(key.clone(), engine);

    let expected = Value::NaiveDateTime(NdbDateTime::from_micros(MICROS));
    let live = scan_with_prefilter(&mut core, coll, None);
    assert_eq!(live.len(), 1);
    assert_eq!(field(&live[0], "at"), Some(&expected), "live memtable cell");

    let mut engine = core
        .columnar_engines
        .remove(&key)
        .expect("engine registered");
    flush(&mut core, &key, &mut engine);
    core.columnar_engines.insert(key.clone(), engine);
    let flushed = scan_with_prefilter(&mut core, coll, None);
    assert_eq!(flushed.len(), 1);
    assert_eq!(
        field(&flushed[0], "at"),
        Some(&expected),
        "flushed segment cell"
    );
}

/// A read policy governs rows from the live memtable and from flushed
/// segments alike: only the rows it admits come back.
#[test]
fn a_read_policy_admits_only_matching_rows_from_both_phases() {
    let (mut core, _dir) = make_core();
    let coll = "cf_rls_both";
    let key = insert_and_flush(
        &mut core,
        coll,
        &[(1, "mine", Surrogate(801)), (2, "theirs", Surrogate(802))],
    );
    let mut engine = core
        .columnar_engines
        .remove(&key)
        .expect("engine registered");
    engine
        .insert_with_surrogate(&row(3, "mine"), Surrogate(803), 3)
        .expect("insert_with_surrogate");
    engine
        .insert_with_surrogate(&row(4, "theirs"), Surrogate(804), 4)
        .expect("insert_with_surrogate");
    core.columnar_engines.insert(key, engine);

    let policy = policy_name_eq("mine");
    let task = make_task();
    let resp = core.execute_columnar_scan(&task, scan_params_with_rls(coll, None, &policy));
    assert_eq!(resp.status, crate::bridge::envelope::Status::Ok);
    assert_eq!(
        ids(&decode_rows(resp.payload.as_bytes())),
        vec![1, 3],
        "one flushed and one live row are admitted; the others are excluded"
    );
}

/// A read policy payload the Data Plane cannot decode fails the scan.
/// The alternative — treating it as "no policy" — would return every
/// row the policy exists to hide.
#[test]
fn a_malformed_read_policy_payload_fails_the_scan() {
    let (mut core, _dir) = make_core();
    let coll = "cf_rls_malformed";
    insert_and_flush(
        &mut core,
        coll,
        &[(1, "mine", Surrogate(901)), (2, "theirs", Surrogate(902))],
    );

    // `0xC1` is the one byte MessagePack reserves and never emits.
    let malformed = [0xC1u8];
    let task = make_task();
    let resp = core.execute_columnar_scan(&task, scan_params_with_rls(coll, None, &malformed));

    assert_eq!(
        resp.status,
        crate::bridge::envelope::Status::Error,
        "an unreadable policy must not admit rows"
    );
    assert!(
        resp.payload.is_empty(),
        "a failed scan carries no rows, got {} bytes",
        resp.payload.len()
    );
}

/// Build a task whose deadline is already in the past.
fn expired_task() -> ExecutionTask {
    let mut task = make_task();
    task.request.deadline = Instant::now() - Duration::from_millis(1);
    task
}

fn scan_response(
    core: &mut CoreLoop,
    collection: &str,
    task: &ExecutionTask,
) -> crate::bridge::envelope::Response {
    core.execute_columnar_scan(task, scan_params(collection, None))
}

/// A statement over its deadline is stopped DURING execution, not merely
/// refused before it starts.
///
/// This calls the handler directly, so the core loop's pre-execution
/// admission check never runs. The only code that can produce this response
/// is a safe point inside the scan itself.
#[test]
fn an_expired_deadline_stops_the_scan_inside_the_handler() {
    let (mut core, _dir) = make_core();
    let coll = "cf_deadline";
    insert_and_flush(
        &mut core,
        coll,
        &[(1, "a", Surrogate(501)), (2, "b", Surrogate(502))],
    );

    let resp = scan_response(&mut core, coll, &expired_task());

    assert_eq!(
        resp.status,
        crate::bridge::envelope::Status::Error,
        "an expired statement must not return rows"
    );
    assert_eq!(
        resp.error_code.as_deref(),
        Some(&crate::bridge::envelope::ErrorCode::DeadlineExceeded)
    );
    assert!(
        resp.payload.is_empty(),
        "a stopped scan carries no rows: a short result set is \
         indistinguishable from a complete one at the client"
    );
}

/// The companion negative: the same scan with a live deadline returns every
/// row, so the check above is not firing on every scan.
#[test]
fn a_live_deadline_leaves_the_scan_alone() {
    let (mut core, _dir) = make_core();
    let coll = "cf_deadline_live";
    insert_and_flush(
        &mut core,
        coll,
        &[(1, "a", Surrogate(601)), (2, "b", Surrogate(602))],
    );

    let resp = scan_response(&mut core, coll, &make_task());
    assert_eq!(resp.status, crate::bridge::envelope::Status::Ok);
    let rows = decode_rows(resp.payload.as_bytes());
    assert_eq!(ids(&rows), vec![1, 2]);
}

/// Lockstep invariant: after a flush the two maps are equal-length per key
/// and the inner surrogate Vec length equals the segment row count.
#[test]
fn lockstep_lengths_match_after_flush() {
    let (mut core, _dir) = make_core();
    let coll = "cf_lockstep";
    let rows = [
        (1, "a", Surrogate(401)),
        (2, "b", Surrogate(402)),
        (3, "c", Surrogate(403)),
        (4, "d", Surrogate(404)),
    ];
    let key = insert_and_flush(&mut core, coll, &rows);

    let segs = core
        .columnar_flushed_segments
        .get(&key)
        .expect("segments present");
    let surrs = core
        .columnar_flushed_surrogates
        .get(&key)
        .expect("surrogate sidecar present");
    assert_eq!(
        segs.len(),
        surrs.len(),
        "outer Vec lengths must be equal (lockstep)"
    );
    assert_eq!(segs.len(), 1, "exactly one flushed segment");
    assert_eq!(
        surrs[0].len(),
        rows.len(),
        "inner per-row surrogate Vec length must equal segment row count"
    );
}

/// Make `collection` bitemporal on `core` and insert one row per
/// `(id, v, system_from)`, each stamped at its carried ordinal.
fn insert_bitemporal(core: &mut CoreLoop, collection: &str, rows: &[(i64, i64, i64)]) {
    let mut config = crate::engine::document::store::CollectionConfig::new(collection);
    config.bitemporal = true;
    core.doc_configs.insert(engine_key(collection), config);
    insert_at(core, collection, rows);
}

/// Insert one row per `(id, v, system_from)`, each at its carried
/// ordinal, into `collection` as it is configured on `core`.
fn insert_at(core: &mut CoreLoop, collection: &str, rows: &[(i64, i64, i64)]) {
    let schema = ColumnarSchema::new(vec![
        ColumnDef::required("id", ColumnType::Int64).with_primary_key(),
        ColumnDef::required("v", ColumnType::Int64),
    ])
    .expect("valid schema");
    let schema_bytes = zerompk::to_msgpack_vec(&schema).expect("encode schema");
    for (id, v, system_from) in rows {
        let row = Value::Object(std::collections::HashMap::from([
            ("id".to_string(), Value::Integer(*id)),
            ("v".to_string(), Value::Integer(*v)),
        ]));
        let payload = nodedb_types::value_to_msgpack(&Value::Array(vec![row])).expect("encode row");
        let resp = core.execute_columnar_insert(
            &make_task(),
            crate::data::executor::handlers::columnar_write::ColumnarInsertParams {
                collection,
                payload: &payload,
                format: "msgpack",
                intent: nodedb_physical::physical_plan::ColumnarInsertIntent::Insert,
                on_conflict_updates: &[],
                surrogates: &[],
                schema_bytes: &schema_bytes,
                provenance: None,
                system_from: Some(*system_from),
                restored_versions: &[],
                rls_write_check: &nodedb_types::RlsWriteCheck::already_decided_elsewhere(),
                returning: None,
                rls_filters: &[],
                spatial_undo: None,
            },
        );
        assert_eq!(
            resp.status,
            crate::bridge::envelope::Status::Ok,
            "insert: {:?}",
            resp.error_code
        );
    }
}

/// The `v` and `_ts_system` of every row a scan of `collection` at
/// `system_time` returns, sorted.
fn versions_at(
    core: &mut CoreLoop,
    collection: &str,
    system_time: nodedb_types::SystemTimeScope,
) -> Vec<(i64, i64)> {
    let mut params = scan_params(collection, None);
    params.system_time = system_time;
    let resp = core.execute_columnar_scan(&make_task(), params);
    let mut out: Vec<(i64, i64)> = decode_rows(resp.payload.as_bytes())
        .iter()
        .map(|row| match (field(row, "v"), field(row, "_ts_system")) {
            (Some(Value::Integer(v)), Some(Value::Integer(ts))) => (*v, *ts),
            other => panic!("row has no v / _ts_system: {other:?}"),
        })
        .collect();
    out.sort_unstable();
    out
}

/// Two versions of one key written in one millisecond: a pinned cut
/// between their ordinals reads the first, a cut at or after the second
/// reads the second (a cut answers one version per key), `AS OF` the
/// millisecond covers both ordinals and reads the second, and
/// `_ts_system` reads as that millisecond.
#[test]
fn a_pinned_cut_splits_two_versions_of_one_millisecond() {
    let (mut core, _dir) = make_core();
    let ms = 1_700_000_000_000;
    let base = ms * nodedb_types::NANOS_PER_MS;
    insert_bitemporal(
        &mut core,
        "bt_cut",
        &[(1, 10, base + 10), (1, 20, base + 20)],
    );

    let pinned = |ordinal| nodedb_types::SystemTimeScope::Pinned {
        ordinal,
        cut_marker: 0,
    };
    assert_eq!(
        versions_at(&mut core, "bt_cut", pinned(base + 15)),
        vec![(10, ms)]
    );
    assert_eq!(
        versions_at(&mut core, "bt_cut", pinned(base + 20)),
        vec![(20, ms)]
    );
    assert_eq!(
        versions_at(&mut core, "bt_cut", nodedb_types::SystemTimeScope::AsOf(ms)),
        vec![(20, ms)]
    );
    assert!(
        versions_at(
            &mut core,
            "bt_cut",
            nodedb_types::SystemTimeScope::AsOf(ms - 1)
        )
        .is_empty(),
        "a millisecond before both versions reads neither"
    );
    // The carried ordinals fold into the shared clock, so a later write
    // stamps above them.
    assert!(core.hlc.peek() >= base + 20);
}

/// The `v` of every row a scan of `collection` at `system_time` returns,
/// sorted.
fn values_at(
    core: &mut CoreLoop,
    collection: &str,
    system_time: nodedb_types::SystemTimeScope,
) -> Vec<i64> {
    let mut params = scan_params(collection, None);
    params.system_time = system_time;
    let resp = core.execute_columnar_scan(&make_task(), params);
    let mut out: Vec<i64> = decode_rows(resp.payload.as_bytes())
        .iter()
        .map(|row| match field(row, "v") {
            Some(Value::Integer(v)) => *v,
            other => panic!("row has no v: {other:?}"),
        })
        .collect();
    out.sort_unstable();
    out
}

/// A collection that is not bitemporal keeps row versions too: a read at
/// an ordinal sees the version current then, flushed or resident, and a
/// current read sees the newest.
#[test]
fn a_plain_collection_reads_the_version_at_its_cut() {
    let (mut core, _dir) = make_core();
    let coll = "plain_cut";
    let base = 1_700_000_000_000 * nodedb_types::NANOS_PER_MS;
    insert_at(&mut core, coll, &[(1, 10, base + 10), (2, 5, base + 10)]);
    let key = engine_key(coll);
    let mut engine = core.columnar_engines.remove(&key).expect("engine");
    flush(&mut core, &key, &mut engine);
    core.columnar_engines.insert(key, engine);
    insert_at(&mut core, coll, &[(1, 20, base + 20)]);

    let pinned = |ordinal| nodedb_types::SystemTimeScope::Pinned {
        ordinal,
        cut_marker: 0,
    };
    assert!(values_at(&mut core, coll, pinned(base + 9)).is_empty());
    assert_eq!(values_at(&mut core, coll, pinned(base + 15)), vec![5, 10]);
    assert_eq!(values_at(&mut core, coll, pinned(base + 20)), vec![5, 20]);
    assert_eq!(
        values_at(&mut core, coll, nodedb_types::SystemTimeScope::Current),
        vec![5, 20]
    );
    assert_eq!(
        values_at(&mut core, coll, nodedb_types::SystemTimeScope::AllVersions),
        vec![5, 10, 20]
    );
}

#[test]
fn columnar_scan_with_limit_and_staged_tombstone_returns_full_limit() {
    let (mut core, _dir) = make_core();
    let coll = "cf_limit_overlay";
    let key = engine_key(coll);
    let mut engine = MutationEngine::new(coll.to_string(), schema());
    for (id, sur) in [(1, 501), (2, 502), (3, 503)] {
        engine
            .insert_with_surrogate(&row(id, "ok"), Surrogate(sur), id)
            .expect("insert");
    }
    core.columnar_engines.insert(key, engine);

    let txn_id = crate::types::TxnId::new(42);
    let coll_key = (DatabaseId::DEFAULT, TenantId::new(1), coll.to_string());
    // Stage a tombstone for the first base row (surrogate 501, pk = 1).
    let ov = core.txn_overlay_mut(txn_id);
    ov.insert_tombstone(
        coll_key.clone(),
        501,
        &nodedb_types::RowIdentity::from_user_key("1"),
    )
    .expect("stage delete");
    ov.note_base_pk(
        &coll_key,
        501,
        nodedb_types::value_to_msgpack(&Value::Integer(1)).expect("encode pk"),
    )
    .expect("note base pk");

    let mut params = scan_params(coll, None);
    params.limit = 1;
    params.txn_id = Some(txn_id);
    let resp = core.execute_columnar_scan(&make_task(), params);
    assert_eq!(resp.status, crate::bridge::envelope::Status::Ok);
    let rows = decode_rows(resp.payload.as_bytes());
    assert_eq!(rows.len(), 1, "must still return 1 live row past tombstone");
    assert_ne!(ids(&rows), vec![1]);
}

#[test]
fn only_an_overlay_that_stages_the_collection_lifts_the_base_limit() {
    let (mut core, _dir) = make_core();
    let coll = "cf_limit_scope";
    let txn_id = crate::types::TxnId::new(43);
    let here = (DatabaseId::DEFAULT, TenantId::new(1), coll.to_string());
    let elsewhere = (
        DatabaseId::DEFAULT,
        TenantId::new(1),
        "cf_other".to_string(),
    );

    assert!(!core.txn_stages_collection(None, &here));
    assert!(!core.txn_stages_collection(Some(txn_id), &here));

    core.txn_overlay_mut(txn_id)
        .insert_tombstone(
            elsewhere.clone(),
            601,
            &nodedb_types::RowIdentity::from_user_key("1"),
        )
        .expect("stage delete elsewhere");
    assert!(
        !core.txn_stages_collection(Some(txn_id), &here),
        "a write to another collection keeps the base scan bounded"
    );
    assert!(core.txn_stages_collection(Some(txn_id), &elsewhere));
}
