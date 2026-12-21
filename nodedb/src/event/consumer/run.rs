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
#[path = "run_tests.rs"]
mod tests;
