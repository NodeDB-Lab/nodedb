// SPDX-License-Identifier: BUSL-1.1

//! The consumer loop of one core's ring.
//!
//! Each pass:
//!
//! 1. Replays what a recovery still owes, up to the records whose outcome is
//!    final (see [`super::recovery`]). At boot the recovery covers the WAL
//!    above the persisted watermark.
//! 2. Takes events off the ring (see [`super::drain`]), runs the permission
//!    step on every one of them, and delivers the ones the guard admits (see
//!    [`super::delivery`]). A drop starts or widens a recovery.
//! 3. Advances the safe prefix, which is the persisted watermark: restart
//!    replays the WAL above it.
//!
//! Ring and WAL are read in turn by this one task, never at once.

use std::sync::Arc;
use std::time::Duration;

use tracing::{debug, error, info, trace, warn};

use crate::control::state::SharedState;
use crate::event::action::ActionRetryQueue;
use crate::event::consumer_helpers::{flush_watermark, maybe_flush_watermark, record_event};
use crate::event::metrics::CoreMetrics;
use crate::event::trigger::dlq::TriggerDlq;
use crate::event::trigger::lane::DeliveredEvents;
use crate::types::Lsn;
use crate::wal::WalManager;

use super::delivery::DeliveryGuard;
use super::drain::RingCursor;
use super::fail_stop::{fail_stop_wal_catchup, is_retained_floor_violation};
use super::handle::ConsumerConfig;
use super::pipeline::deliver_events;
use super::recovery::Recovery;

/// Initial sleep when the ring buffer is empty. Adaptive backoff ramps
/// up to `EMPTY_POLL_MAX` after `EMPTY_POLL_RAMP` consecutive empty polls
/// so an idle Event Plane consumer does not wake every 1ms forever.
const EMPTY_POLL_MIN: Duration = Duration::from_millis(1);
/// Cap on the empty-poll sleep. 50ms keeps trigger / CDC dispatch latency
/// bounded for the first event after an idle period while limiting idle
/// CPU to ~20 wakes/sec per core.
const EMPTY_POLL_MAX: Duration = Duration::from_millis(50);
/// After this many consecutive empty polls (~32ms of idleness at 1ms),
/// switch to the long sleep.
const EMPTY_POLL_RAMP: u32 = 32;

/// How often to process the retry queue (check for due retries).
const RETRY_POLL_INTERVAL: Duration = Duration::from_millis(200);

/// Replay attempts before a failing recovery stops the node.
const MAX_WAL_RETRIES: u32 = 10;

/// The highest LSN in the WAL now.
fn last_wal_lsn(wal: &WalManager) -> Lsn {
    Lsn::new(wal.next_lsn().as_u64().saturating_sub(1))
}

/// How far this consumer delivered its core's events, for a Raft group
/// snapshot that waits for the events its cut covers.
fn delivered_events(shared_state: &SharedState) -> Option<&DeliveredEvents> {
    shared_state
        .sink_ledgers
        .get()
        .map(|ledgers| &ledgers.actions.delivered)
}

/// Every record at or below this LSN has its final outcome. Records the cores
/// replayed at boot are final, whatever the live outcome floor says.
fn final_outcome_bound(shared_state: &SharedState, boot_end: Lsn) -> Lsn {
    shared_state.outcome_floor.floor().max(boot_end)
}

/// The main consumer loop.
pub(super) async fn consumer_loop(config: ConsumerConfig, metrics: Arc<CoreMetrics>) {
    let ConsumerConfig {
        mut rx,
        mut shutdown,
        shutdown_bus,
        wal,
        watermark_store,
        shared_state,
        trigger_dlq,
        cdc_router,
        num_cores,
        slab_account,
        watermark_flush_interval,
    } = config;

    let core_id = rx.core_id();
    let emit_progress = rx.progress();
    let mut retry_queue = ActionRetryQueue::for_core(&shared_state.data_dir, core_id);
    let mut last_retry_poll = tokio::time::Instant::now();

    // A crash between a by-name timeseries install and its outcome write
    // leaves no landed row, and boot replay installs the record again and
    // writes the outcome. WAL catch-up rebuilds that record's events from the
    // outcome, so it runs once every core replayed and every data group
    // recovered. Only catch-up waits: the consumer drains its ring and runs
    // the permission step from the start, so no boot step that waits on
    // either can stall behind it.
    let mut boot_replayed = false;
    let outcome_dir =
        crate::engine::timeseries::install_outcome::outcome_dir(&shared_state.data_dir, core_id);

    let persisted = match watermark_store.load(core_id) {
        Ok(lsn) => {
            debug!(core_id, lsn = lsn.as_u64(), "loaded watermark");
            lsn
        }
        Err(e) => {
            warn!(core_id, error = %e, "failed to load watermark, starting from ZERO");
            Lsn::ZERO
        }
    };
    let mut guard = DeliveryGuard::new(persisted);
    // Events committed to the WAL but not delivered before a restart are
    // recovered first. If that suffix is no longer in the WAL, the node
    // fail-stops rather than resume from a position it cannot prove it reached.
    // Boot replays the log as it opened. A record this process appends after
    // that is live: the outcome floor decides when it is final. The log's
    // next LSN cannot bound boot replay: an append takes its LSN before its
    // record is readable, so recovery would find nothing there and pass it.
    let boot_end = wal.recovered_through();
    let mut recovery = Some(Recovery::new(persisted, boot_end));
    let mut cursor = RingCursor::new();

    let mut dirty_watermark = false;
    let mut last_watermark_flush = tokio::time::Instant::now();
    let mut wal_retry_count: u32 = 0;
    let mut empty_polls: u32 = 0;

    debug!(core_id, "event plane consumer started");

    loop {
        if *shutdown.borrow() {
            if dirty_watermark {
                flush_watermark(&shared_state, &watermark_store, core_id, guard.safe());
            }
            debug!(core_id, "event plane consumer shutting down");
            break;
        }
        serve_retry_store_captures(&shared_state, core_id, &retry_queue);

        let mut replayed = 0u64;
        boot_replayed = boot_replayed
            || shared_state.startup.current_phase()
                >= crate::control::startup::StartupPhase::DataGroupsReplay;
        if boot_replayed && let Some(active) = recovery.as_mut() {
            let final_bound = final_outcome_bound(&shared_state, boot_end);
            if let Some((from, upto)) = active.next_range(final_bound) {
                match super::replay::replay_range(
                    &wal,
                    from,
                    upto,
                    core_id,
                    num_cores,
                    &outcome_dir,
                ) {
                    Ok(events) => {
                        wal_retry_count = 0;
                        for event in &events {
                            record_event(core_id, event, &metrics);
                        }
                        replayed = deliver_events(
                            core_id,
                            &events,
                            &mut guard,
                            &shared_state,
                            &cdc_router,
                        )
                        .await;
                        active.note_replayed(upto);
                        metrics.record_wal_replay(events.len() as u64);
                        info!(
                            core_id,
                            from = from.as_u64(),
                            upto = upto.as_u64(),
                            delivered = replayed,
                            "WAL catchup pass complete"
                        );
                    }
                    Err(e) if is_retained_floor_violation(&e) => {
                        // The events between the watermark and the retained
                        // floor were never delivered and cannot be rebuilt.
                        // Stop while an operator can still see where the log
                        // begins and restore from a snapshot.
                        fail_stop_wal_catchup(
                            core_id,
                            e.to_string(),
                            "the WAL no longer retains the suffix this consumer must replay",
                            wal_retry_count,
                            guard.safe(),
                            &shared_state,
                            &shutdown_bus,
                        )
                        .await;
                        break;
                    }
                    Err(e) => {
                        wal_retry_count += 1;
                        if wal_retry_count >= MAX_WAL_RETRIES {
                            fail_stop_wal_catchup(
                                core_id,
                                e.to_string(),
                                "WAL catchup replay kept failing",
                                wal_retry_count,
                                guard.safe(),
                                &shared_state,
                                &shutdown_bus,
                            )
                            .await;
                            break;
                        }
                        warn!(
                            core_id,
                            error = %e,
                            retry = wal_retry_count,
                            max_retries = MAX_WAL_RETRIES,
                            "WAL catchup replay failed, retrying after delay"
                        );
                        tokio::time::sleep(Duration::from_millis(100)).await;
                        continue;
                    }
                }
            }
            if active.is_done() {
                recovery = None;
                if let Some(delivered) = delivered_events(&shared_state) {
                    delivered.note_caught_up(core_id);
                }
                debug!(core_id, "WAL catchup complete");
            }
        }

        // Bound first, then the counter: every event of a record at or below
        // the bound is counted.
        let final_bound = final_outcome_bound(&shared_state, boot_end);
        cursor.take_snapshot(final_bound, emit_progress.emitted());
        let emitted_before = emit_progress.emitted();
        let taken_before = cursor.last_sequence();
        let drained = cursor.drain(&mut rx, &metrics, core_id, emitted_before);
        let batch_count = drained.events.len();
        // A dropped event is owed before any later number counts as taken.
        if drained.dropped
            && let Some(delivered) = delivered_events(&shared_state)
        {
            delivered.note_dropped(core_id, taken_before.saturating_add(1));
        }

        crate::control::security::permission_tree::event_handler::apply_ring_events(
            core_id,
            &drained.events,
            &shared_state.permission_cache,
            shared_state.authorization_fence.permission_applied(),
        )
        .await;

        if batch_count > 0 {
            empty_polls = 0;
            let batch_payload_bytes: u64 = drained
                .events
                .iter()
                .map(|e| {
                    e.new_value.as_ref().map_or(0, |v| v.len() as u64)
                        + e.old_value.as_ref().map_or(0, |v| v.len() as u64)
                })
                .sum();
            slab_account.add_pinned(batch_payload_bytes);
            deliver_events(
                core_id,
                &drained.events,
                &mut guard,
                &shared_state,
                &cdc_router,
            )
            .await;
            slab_account.release_pinned(batch_payload_bytes);
            trace!(core_id, batch_count, "event batch processed");
        }
        // Every event taken is held now, and a tail drop's numbers are owed.
        if let Some(delivered) = delivered_events(&shared_state) {
            delivered.note_taken(core_id, cursor.last_sequence());
        }

        if drained.dropped {
            let target = last_wal_lsn(&wal);
            match recovery.as_mut() {
                Some(active) => active.extend(target),
                None => {
                    recovery = Some(Recovery::new(guard.safe(), target));
                    metrics.record_wal_catchup_enter();
                    warn!(
                        core_id,
                        target = target.as_u64(),
                        "event ring dropped events; recovering them from the WAL"
                    );
                }
            }
        }

        if let Some(bound) = cursor.settled_bound() {
            // A recovery still owes records above what it replayed.
            let candidate = recovery
                .as_ref()
                .map_or(bound, |active| bound.min(active.replayed_through()));
            if guard.advance_safe(candidate) {
                dirty_watermark = true;
            }
        }

        if batch_count > 0 || replayed > 0 {
            if slab_account.is_shed() {
                info!(core_id, "slab budget shed; pinned event payloads released");
                slab_account.reset();
                slab_account.clear_shed();
            }
            tokio::task::yield_now().await;
            continue;
        }

        // No new events — process retry queue if due. An empty queue
        // still polls when an operator has requeued something from the
        // DLQ, since that action arrives out-of-band and would
        // otherwise wait for an unrelated failure to wake the poll.
        let requeued_waiting = shared_state
            .action_requeue
            .get()
            .is_some_and(|inbox| inbox.has_work_for(core_id));
        if (!retry_queue.is_empty() || requeued_waiting)
            && last_retry_poll.elapsed() >= RETRY_POLL_INTERVAL
        {
            process_retry_queue(&mut retry_queue, &trigger_dlq, &shared_state, core_id).await;
            last_retry_poll = tokio::time::Instant::now();
        }

        maybe_flush_watermark(
            &shared_state,
            &watermark_store,
            core_id,
            guard.safe(),
            &mut dirty_watermark,
            &mut last_watermark_flush,
            watermark_flush_interval,
        );

        empty_polls = empty_polls.saturating_add(1);
        let poll_sleep = if empty_polls < EMPTY_POLL_RAMP {
            EMPTY_POLL_MIN
        } else {
            EMPTY_POLL_MAX
        };

        tokio::select! {
            _ = tokio::time::sleep(poll_sleep) => {}
            _ = shutdown.changed() => {
                if dirty_watermark {
                    flush_watermark(&shared_state, &watermark_store, core_id, guard.safe());
                }
                debug!(core_id, "event plane consumer received shutdown");
                break;
            }
        }
    }

    let processed = {
        use std::sync::atomic::Ordering;
        metrics.events_processed.load(Ordering::Relaxed)
    };
    debug!(
        core_id,
        total_processed = processed,
        "event plane consumer stopped"
    );
}

/// Answer every retry store capture parked for this core. The image is read
/// between two passes of this task, the store's only writer, so no enqueue or
/// completion is half-applied in it.
fn serve_retry_store_captures(
    shared_state: &SharedState,
    core_id: usize,
    retry_queue: &ActionRetryQueue,
) {
    let Some(inbox) = shared_state.action_requeue.get() else {
        return;
    };
    for reply in inbox.retry_captures().take_for_core(core_id) {
        // A requester that timed out has gone; nothing waits on this answer.
        let _ = reply.send(retry_queue.store_image());
    }
}

/// Process the retry queue: DLQ exhausted entries and retry ready ones.
async fn process_retry_queue(
    retry_queue: &mut ActionRetryQueue,
    trigger_dlq: &Arc<std::sync::Mutex<TriggerDlq>>,
    shared_state: &Arc<SharedState>,
    core_id: usize,
) {
    // Collect anything an operator sent back from the DLQ before draining, so
    // a requeued action joins this round instead of waiting for the next poll.
    if let Some(inbox) = shared_state.action_requeue.get() {
        // A DLQ entry resolves only once the retry queue durably holds its
        // action, so a crash in between leaves the entry to requeue again.
        let mut settled = Vec::new();
        for requeued in inbox.take_for_core(core_id) {
            if retry_queue.enqueue(requeued.action) {
                settled.push(requeued.dlq_entry);
            }
        }
        let outcome = trigger_dlq
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .settle_claims(&settled);
        if let Err(e) = outcome {
            // The entry stays unresolved and claimed, and the next round
            // tries again. The worst outcome is a duplicate attempt.
            error!(core_id, error = %e, "trigger DLQ refused a requeue's resolved mark");
        }
    }

    let (ready, exhausted) = retry_queue.drain_due();
    if !exhausted.is_empty() {
        let mut dlq = trigger_dlq.lock().unwrap_or_else(|p| p.into_inner());
        for action in exhausted {
            match dlq.enqueue(action.clone()) {
                Ok(_) => retry_queue.complete(&action.key),
                Err(e) => {
                    // The action stays in the retry queue and its durable
                    // set, and the next due drain offers it to the DLQ again.
                    error!(
                        core_id,
                        owner = %action.owner(),
                        collection = %action.context.collection,
                        error = %e,
                        "trigger DLQ refused an exhausted action; keeping it in the retry queue"
                    );
                    retry_queue.hold_exhausted(action);
                }
            }
        }
        // dlq MutexGuard dropped before any await.
    }

    for action in ready {
        crate::event::trigger::dispatcher::retry_action(&action, shared_state, retry_queue).await;
    }
}

#[cfg(test)]
mod tests {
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
            let payload = zerompk::to_msgpack_vec(&(
                COLLECTION,
                format!("o-{i}"),
                value(i),
                provenance,
                0u32,
            ))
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
            let payload = zerompk::to_msgpack_vec(&(
                COLLECTION,
                format!("o-{i}"),
                value(i),
                provenance,
                0u32,
            ))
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
}
