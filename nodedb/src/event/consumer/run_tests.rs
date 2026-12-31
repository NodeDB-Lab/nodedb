use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;

use nodedb_types::AuditDmlMode;
use nodedb_types::sync::wire::SyncProvenance;

use super::super::handle::{ConsumerConfig, spawn_consumer};
use crate::control::security::audit::AuditEvent;
use crate::control::state::SharedState;
use crate::event::bus::create_event_bus_with_capacity;
use crate::event::cdc::ChangeStreamDef;
use crate::event::cdc::stream_def::{
    CompactionConfig, LateDataPolicy, OpFilter, RetentionConfig, StreamFormat,
};
use crate::event::streaming_mv::StreamingMvDef;
use crate::event::streaming_mv::types::{AggDef, AggFunction};
use crate::event::types::{EventSource, RecordPosition, RowId, WriteEvent, WriteOp};
use crate::types::{DatabaseId, Lsn, TenantId, VShardId};
use crate::wal::manager::NO_APPLY_KEY;

const WRITES: u64 = 64;
const TENANT: u64 = 1;
const COLLECTION: &str = "orders";

/// What every side effect saw of one run.
#[derive(Debug, PartialEq)]
struct Totals {
    audit_rows: usize,
    mv_count: i64,
    mv_sum: i64,
    crdt_events: u64,
}

fn register_sinks(shared: &SharedState) {
    shared
        .audit_dml_cache
        .set(DatabaseId::DEFAULT, AuditDmlMode::Writes);
    shared.stream_registry.register(ChangeStreamDef {
        database_id: DatabaseId::DEFAULT,
        tenant_id: TENANT,
        name: "orders_stream".into(),
        collection: COLLECTION.into(),
        op_filter: OpFilter::all(),
        format: StreamFormat::Json,
        retention: RetentionConfig {
            max_events: 10_000,
            max_age_secs: 3600,
        },
        compaction: CompactionConfig::default(),
        webhook: crate::event::webhook::WebhookConfig::default(),
        late_data: LateDataPolicy::default(),
        kafka: crate::event::kafka::KafkaDeliveryConfig::default(),
        owner: "admin".into(),
        created_at: 0,
        subscriber_roles: Vec::new(),
        modification_hlc: nodedb_types::Hlc::ZERO,
    });
    shared.mv_registry.register(StreamingMvDef {
        database_id: DatabaseId::DEFAULT,
        tenant_id: TENANT,
        name: "orders_totals".into(),
        source_stream: "orders_stream".into(),
        group_by_columns: Vec::new(),
        aggregates: vec![
            AggDef {
                output_name: "cnt".into(),
                function: AggFunction::Count,
                input_expr: String::new(),
            },
            AggDef {
                output_name: "total_sum".into(),
                function: AggFunction::Sum,
                input_expr: "total".into(),
            },
        ],
        filter_expr: None,
        owner: "admin".into(),
        created_at: 0,
    });
}

fn totals(shared: &SharedState) -> Totals {
    let audit_rows = shared
        .audit
        .lock()
        .unwrap_or_else(|p| p.into_inner())
        .query_by_event(&AuditEvent::DmlAudit)
        .len();
    let int = |v: &nodedb_types::Value| match v {
        nodedb_types::Value::Integer(i) => *i,
        nodedb_types::Value::Null => 0,
        other => panic!("an integer COUNT / SUM, got {other:?}"),
    };
    let (mv_count, mv_sum) = shared
        .mv_registry
        .get_state(DatabaseId::DEFAULT, TENANT, "orders_totals")
        .and_then(|state| state.read_results().unwrap().into_iter().next())
        .map_or((0, 0), |(_, row)| (int(&row[0].1), int(&row[1].1)));
    let crdt_events = shared.delta_packager.deltas_skipped.load(Ordering::Relaxed)
        + shared
            .delta_packager
            .deltas_packaged
            .load(Ordering::Relaxed);
    Totals {
        audit_rows,
        mv_count,
        mv_sum,
        crdt_events,
    }
}

/// The document value of write `i`.
fn value(i: u64) -> Vec<u8> {
    nodedb_types::json_to_msgpack(&serde_json::json!({ "total": i })).expect("value")
}

/// The ring event the Data Plane emits for write `i`, logged at `lsn`.
fn ring_event(sequence: u64, i: u64, lsn: Lsn) -> WriteEvent {
    WriteEvent {
        sequence,
        collection: Arc::from(COLLECTION),
        op: WriteOp::Insert,
        row_id: RowId::row(nodedb_types::RowIdentity::from_user_key(format!("o-{i}"))),
        lsn,
        record: Some(RecordPosition::first(lsn)),
        database_id: DatabaseId::DEFAULT,
        tenant_id: TenantId::new(TENANT),
        vshard_id: VShardId::new(0),
        source: EventSource::User,
        new_value: Some(Arc::from(value(i).as_slice())),
        old_value: None,
        system_time_ms: None,
        valid_time_ms: None,
        valid_interval: None,
        user_id: None,
        statement_digest: None,
        commit_hlc: Some(crate::event::test_utils::test_commit_hlc()),
        image_fault: None,
        crdt_bytes: Vec::new(),
    }
}

/// Run `WRITES` logged writes through a consumer whose ring holds
/// `ring_capacity` events, and return what the side effects saw, the
/// number of ring drops, and the persisted watermark after shutdown.
///
/// The caller runs on a current-thread runtime. The consumer task then
/// runs only while this function awaits, never during the write burst.
async fn run(ring_capacity: usize) -> (Totals, u64, Lsn, Lsn) {
    assert_eq!(
        tokio::runtime::Handle::current().runtime_flavor(),
        tokio::runtime::RuntimeFlavor::CurrentThread,
        "the burst must run with the consumer parked"
    );
    let dir = tempfile::tempdir().expect("tempdir");
    let (wal, watermark_store, shared, trigger_dlq, cdc_router) =
        crate::event::test_utils::event_test_deps(&dir);
    register_sinks(&shared);
    crate::event::sink_ledger::load_sink_state(&shared, &wal, &watermark_store, 1)
        .expect("load sink state");

    let (mut producers, mut consumers) = create_event_bus_with_capacity(1, ring_capacity);
    let (shutdown_tx, shutdown_rx) = tokio::sync::watch::channel(false);
    let (shutdown_bus, _) =
        crate::control::shutdown::ShutdownBus::new(Arc::clone(&shared.shutdown));
    let mut handle = spawn_consumer(ConsumerConfig {
        rx: consumers.remove(0),
        shutdown: shutdown_rx,
        shutdown_bus,
        wal: Arc::clone(&wal),
        watermark_store: Arc::clone(&watermark_store),
        shared_state: Arc::clone(&shared),
        trigger_dlq,
        cdc_router,
        num_cores: 1,
        slab_account: Arc::new(crate::event::slab_budget::ConsumerSlabAccount::new(0)),
        watermark_flush_interval: crate::event::consumer_helpers::WATERMARK_FLUSH_INTERVAL,
    });

    // The consumer starts and runs its boot recovery while this sleeps.
    // So the burst below lands mid-run, above the log as it opened.
    tokio::time::sleep(Duration::from_millis(200)).await;
    // Every write is logged and durable before its event leaves, and
    // settles after, as on the write path: a core emits before its final
    // response. The burst has no await point, so the parked
    // consumer takes nothing from the ring until it ends. A small ring
    // keeps its first events and drops the rest. The consumer then takes
    // the kept events and rebuilds every write from the WAL: the kept
    // events reach it on both paths.
    let mut dropped = 0u64;
    let mut last_lsn = Lsn::ZERO;
    for i in 1..=WRITES {
        let window = shared.outcome_floor.open_write();
        let provenance: Option<SyncProvenance> = None;
        let payload =
            zerompk::to_msgpack_vec(&(COLLECTION, format!("o-{i}"), value(i), provenance, 0u32))
                .expect("put payload");
        let lsn = wal
            .appender(NO_APPLY_KEY)
            .with_event_source(crate::event::EventSource::User)
            .append_put(
                TenantId::new(TENANT),
                VShardId::new(0),
                DatabaseId::DEFAULT,
                &payload,
            )
            .expect("append put");
        // Durable before final, as group commit orders it: a record the
        // floor calls final is readable by catch-up.
        wal.sync().expect("wal sync");
        window.note_minted(lsn);
        last_lsn = lsn;
        if !producers[0].emit(ring_event(i, i, lsn)) {
            dropped += 1;
        }
        window.settle();
    }

    // Each side effect lands on its own schedule: wait until every one
    // holds every write, however loaded the machine.
    tokio::time::timeout(Duration::from_secs(60), async {
        loop {
            let totals = totals(&shared);
            if totals.crdt_events >= WRITES
                && totals.audit_rows >= WRITES as usize
                && totals.mv_count >= WRITES as i64
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("every write reaches every side effect");
    // A second delivery of any event would land within this window.
    tokio::time::sleep(Duration::from_millis(300)).await;
    let seen = totals(&shared);

    shutdown_tx.send(true).expect("signal consumer shutdown");
    handle.wait_for_exit().await;
    let watermark = watermark_store.load(0).expect("load watermark");
    (seen, dropped, watermark, last_lsn)
}

/// An event carried by both the ring and WAL catch-up reaches every side
/// effect once, and a dropped event reaches each of them all the same.
#[tokio::test(flavor = "current_thread")]
async fn catch_up_mid_run_delivers_every_event_exactly_once() {
    let expected = Totals {
        audit_rows: WRITES as usize,
        mv_count: WRITES as i64,
        mv_sum: (1..=WRITES).sum::<u64>() as i64,
        crdt_events: WRITES,
    };

    let (clean, clean_drops, clean_watermark, clean_last) = run(1024).await;
    assert_eq!(clean_drops, 0, "the reference run must not drop");
    assert_eq!(clean, expected);
    assert_eq!(clean_watermark, clean_last);

    let (caught_up, drops, watermark, last) = run(4).await;
    assert!(
        drops > 0,
        "the burst must overflow the ring to force catch-up"
    );
    assert_eq!(
        caught_up, clean,
        "catch-up changed what the side effects saw"
    );
    assert_eq!(
        watermark, last,
        "the persisted watermark must cover every delivered write"
    );
}

/// A record that took its LSN before the consumer started, but that boot
/// replay cannot read yet, is live. Its ring event is delivered once the
/// record is final: boot recovery does not pass it.
#[tokio::test(flavor = "current_thread")]
async fn a_record_appended_before_the_consumer_starts_is_delivered() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (wal, watermark_store, shared, trigger_dlq, cdc_router) =
        crate::event::test_utils::event_test_deps(&dir);
    register_sinks(&shared);
    crate::event::sink_ledger::load_sink_state(&shared, &wal, &watermark_store, 1)
        .expect("load sink state");

    // The write takes its LSN. Its record stays buffered, not yet readable.
    let window = shared.outcome_floor.open_write();
    let provenance: Option<SyncProvenance> = None;
    let payload = zerompk::to_msgpack_vec(&(COLLECTION, "o-1", value(1), provenance, 0u32))
        .expect("put payload");
    let lsn = wal
        .appender(NO_APPLY_KEY)
        .with_event_source(crate::event::EventSource::User)
        .append_put(
            TenantId::new(TENANT),
            VShardId::new(0),
            DatabaseId::DEFAULT,
            &payload,
        )
        .expect("append put");

    let (mut producers, mut consumers) = create_event_bus_with_capacity(1, 16);
    let (shutdown_tx, shutdown_rx) = tokio::sync::watch::channel(false);
    let (shutdown_bus, _) =
        crate::control::shutdown::ShutdownBus::new(Arc::clone(&shared.shutdown));
    let mut handle = spawn_consumer(ConsumerConfig {
        rx: consumers.remove(0),
        shutdown: shutdown_rx,
        shutdown_bus,
        wal: Arc::clone(&wal),
        watermark_store: Arc::clone(&watermark_store),
        shared_state: Arc::clone(&shared),
        trigger_dlq,
        cdc_router,
        num_cores: 1,
        slab_account: Arc::new(crate::event::slab_budget::ConsumerSlabAccount::new(0)),
        watermark_flush_interval: crate::event::consumer_helpers::WATERMARK_FLUSH_INTERVAL,
    });
    // The consumer runs its boot recovery while the record is buffered.
    tokio::time::sleep(Duration::from_millis(200)).await;

    wal.sync().expect("wal sync");
    window.note_minted(lsn);
    producers[0].emit(ring_event(1, 1, lsn));
    window.settle();
    wait_for_mv_count(&shared, 1).await;
    assert_eq!(totals(&shared).mv_sum, 1);

    shutdown_tx.send(true).expect("signal consumer shutdown");
    handle.wait_for_exit().await;
}

/// A flush interval no restart test process reaches, however loaded the
/// machine is: the first process dies before any watermark persists.
const NO_PERIODIC_FLUSH: Duration = Duration::from_secs(24 * 60 * 60);

/// One process of the restart test: its state, its consumer and the
/// deltas its Lite session received.
struct Node {
    wal: Arc<crate::wal::WalManager>,
    watermark_store: Arc<crate::event::watermark::WatermarkStore>,
    shared: Arc<SharedState>,
    producers: Vec<crate::event::bus::EventProducer>,
    handle: super::super::handle::ConsumerHandle,
    shutdown_tx: tokio::sync::watch::Sender<bool>,
    deltas: tokio::sync::mpsc::Receiver<crate::event::crdt_sync::types::OutboundDelta>,
    _control: tokio::sync::mpsc::Receiver<crate::event::crdt_sync::types::ControlFrame>,
}

/// Open the node's state in `dir`, load the sink state, subscribe a Lite
/// session to the collection, and start the consumer.
fn open_node(dir: &tempfile::TempDir) -> Node {
    let (wal, watermark_store, shared, trigger_dlq, cdc_router) =
        crate::event::test_utils::event_test_deps(dir);
    register_sinks(&shared);
    crate::event::sink_ledger::load_sink_state(&shared, &wal, &watermark_store, 1)
        .expect("load sink state");
    let (deltas, control) = shared.crdt_sync_delivery.register(
        "lite-1".into(),
        1,
        TENANT,
        DatabaseId::DEFAULT,
        &crate::event::crdt_sync::types::DeliveryConfig::default(),
    );
    let shape = crate::event::crdt_sync::SubscribedShape::new(COLLECTION.into(), Vec::new())
        .expect("empty predicate decodes");
    shared
        .crdt_sync_delivery
        .subscribe_shape("lite-1", "lite-1-shape", shape);
    let (producers, mut consumers) = create_event_bus_with_capacity(1, 1024);
    let (shutdown_tx, shutdown_rx) = tokio::sync::watch::channel(false);
    let (shutdown_bus, _) =
        crate::control::shutdown::ShutdownBus::new(Arc::clone(&shared.shutdown));
    let handle = spawn_consumer(ConsumerConfig {
        rx: consumers.remove(0),
        shutdown: shutdown_rx,
        shutdown_bus,
        wal: Arc::clone(&wal),
        watermark_store: Arc::clone(&watermark_store),
        shared_state: Arc::clone(&shared),
        trigger_dlq,
        cdc_router,
        num_cores: 1,
        slab_account: Arc::new(crate::event::slab_budget::ConsumerSlabAccount::new(0)),
        watermark_flush_interval: NO_PERIODIC_FLUSH,
    });
    Node {
        wal,
        watermark_store,
        shared,
        producers,
        handle,
        shutdown_tx,
        deltas,
        _control: control,
    }
}

/// Log and emit writes `range`, as the write path does: the WAL record and
/// the ring event carry the write's one commit HLC, so an event WAL replay
/// or catch-up rebuilds dates and routes as the live event does. Each
/// write emits before its outcome settles, as a core emits before its
/// final response.
fn write(node: &mut Node, range: std::ops::RangeInclusive<u64>) {
    for i in range {
        let commit_hlc = crate::event::test_utils::test_commit_hlc();
        let window = node.shared.outcome_floor.open_write();
        let provenance: Option<SyncProvenance> = None;
        let payload =
            zerompk::to_msgpack_vec(&(COLLECTION, format!("o-{i}"), value(i), provenance, 0u32))
                .expect("put payload");
        let lsn = node
            .wal
            .appender(NO_APPLY_KEY)
            .with_event_source(crate::event::EventSource::User)
            .with_commit_hlc(commit_hlc)
            .append_put(
                TenantId::new(TENANT),
                VShardId::new(0),
                DatabaseId::DEFAULT,
                &payload,
            )
            .expect("append put");
        node.wal.sync().expect("wal sync");
        window.note_minted(lsn);
        let mut event = ring_event(i, i, lsn);
        event.commit_hlc = Some(commit_hlc);
        node.producers[0].emit(event);
        window.settle();
    }
}

async fn wait_for_mv_count(shared: &SharedState, count: u64) {
    tokio::time::timeout(Duration::from_secs(10), async {
        while totals(shared).mv_count < count as i64 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the views reach the expected count");
}

/// DML audit rows in the durable audit log.
///
/// The durable audit log is the catalog plus the buffer. The audit WAL holds
/// only the unflushed tail: boot commits it to the catalog and truncates it.
fn durable_audit_rows(shared: &SharedState) -> usize {
    shared
        .recent_audit_entries(usize::MAX, |entry| entry.event == AuditEvent::DmlAudit)
        .expect("read the audit log")
        .len()
}

/// The row of every event the change stream retains, in stream order.
fn stream_rows(shared: &SharedState) -> Vec<String> {
    let buffer = shared
        .cdc_router
        .get_buffer(DatabaseId::DEFAULT, TENANT, "orders_stream")
        .expect("the change stream buffer");
    let mut rows: Vec<(u64, String)> = buffer
        .snapshot()
        .iter()
        .map(|event| {
            let index = event
                .row_id
                .trim_start_matches("o-")
                .parse::<u64>()
                .expect("row index");
            (index, event.row_id.clone())
        })
        .collect();
    rows.sort();
    rows.into_iter().map(|(_, row)| row).collect()
}

fn sequences(
    deltas: &mut tokio::sync::mpsc::Receiver<crate::event::crdt_sync::types::OutboundDelta>,
) -> Vec<u64> {
    let mut out = Vec::new();
    while let Ok(delta) = deltas.try_recv() {
        out.push(delta.sequence);
    }
    out
}

/// A process that delivered every event but died before its watermark
/// persisted replays them all after a restart. Each sink applies each
/// event once: the views and the change streams restore the state and
/// keys they persisted, the audit log and the CRDT ledger remember what
/// they recorded.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_restart_before_the_watermark_persists_applies_every_event_once() {
    const HALF: u64 = WRITES / 2;
    let dir = tempfile::tempdir().expect("tempdir");

    // First process: deliver everything, persist the views halfway, then
    // die without persisting the watermark.
    let mut node = open_node(&dir);
    write(&mut node, 1..=HALF);
    wait_for_mv_count(&node.shared, HALF).await;
    node.shared
        .mv_persistence
        .flush_all(&node.shared.mv_registry)
        .expect("persist the views");
    node.shared
        .sink_ledgers
        .get()
        .expect("sink ledgers")
        .cdc
        .flush(&node.shared.cdc_router)
        .expect("persist the change streams");
    write(&mut node, HALF + 1..=WRITES);
    wait_for_mv_count(&node.shared, WRITES).await;
    tokio::time::sleep(Duration::from_millis(200)).await;
    node.handle.abort_and_join().await;
    assert_eq!(
        node.watermark_store.load(0).expect("load watermark"),
        Lsn::ZERO,
        "the first process must die before its watermark persists"
    );
    // The process dies: its background tasks stop and release the state
    // they hold open, as they do when a real process exits. The array GC
    // task holds the array-sync op log until shutdown is signalled.
    node.shared.shutdown.signal();
    // A task can hold the state for the rest of its current step, as the
    // audit recorder does while it records a batch.
    tokio::time::timeout(Duration::from_secs(10), async {
        while Arc::strong_count(&node.shared.array_sync_op_log) > 1
            || Arc::strong_count(&node.shared) > 1
        {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the first process's background tasks exit on shutdown");
    let mut delivered = sequences(&mut node.deltas);
    let shared = node.shared;
    let wal = node.wal;
    let watermark_store = node.watermark_store;
    assert_eq!(
        Arc::strong_count(&shared),
        1,
        "the first process still runs"
    );
    drop((wal, watermark_store, shared));

    // Second process: the consumer replays the whole WAL above the
    // watermark it never persisted.
    let mut node = open_node(&dir);
    wait_for_mv_count(&node.shared, WRITES).await;
    tokio::time::sleep(Duration::from_millis(300)).await;
    let seen = totals(&node.shared);
    assert_eq!(
        seen.mv_count, WRITES as i64,
        "a view counted an event twice"
    );
    assert_eq!(seen.mv_sum, (1..=WRITES).sum::<u64>() as i64);
    assert_eq!(
        durable_audit_rows(&node.shared),
        WRITES as usize,
        "an event was audited twice or not at all"
    );
    assert_eq!(
        stream_rows(&node.shared),
        (1..=WRITES).map(|i| format!("o-{i}")).collect::<Vec<_>>(),
        "the change stream must hold every event once across the restart"
    );
    delivered.extend(sequences(&mut node.deltas));
    assert_eq!(
        delivered,
        (1..=WRITES).collect::<Vec<u64>>(),
        "every event must be packaged once, with sequences continuing across the restart"
    );

    node.shutdown_tx
        .send(true)
        .expect("signal consumer shutdown");
    node.handle.wait_for_exit().await;
}
