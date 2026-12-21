// SPDX-License-Identifier: BUSL-1.1

//! Event bus: per-core ring buffers from Data Plane to Event Plane.
//!
//! Same design pattern as the SPSC bridge (Control → Data), but in the
//! opposite direction for events. One ring buffer per Data Plane core —
//! no cross-core contention.
//!
//! ```text
//! Data Plane Core 0 ──► [Bounded Ring Buffer 0] ──► Event Plane Consumer 0
//! Data Plane Core 1 ──► [Bounded Ring Buffer 1] ──► Event Plane Consumer 1
//! ...
//! Data Plane Core N ──► [Bounded Ring Buffer N] ──► Event Plane Consumer N
//! ```

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use nodedb_bridge::backpressure::{BackpressureConfig, BackpressureController, PressureState};
use nodedb_bridge::buffer::{Consumer, Producer, RingBuffer};
use nodedb_bridge::error::BridgeError;

use super::progress::CoreEmitProgress;
use super::record_numbering::RecordNumbering;
use super::types::WriteEvent;

/// Default ring buffer capacity per core (must be power of two).
const DEFAULT_EVENT_BUS_CAPACITY: usize = 65_536;

/// The producer half given to a Data Plane core.
///
/// `Send` at the trait level, but **logically owned by exactly one
/// thread once delivered to its core**. The `Send` bound is required
/// during setup: `create_event_bus` returns a `Vec<EventProducer>` that
/// the runtime distributes to per-core worker threads via `tokio::spawn`
/// / `LocalSet::spawn_local`, and the distribute step is the only
/// cross-thread move ever performed. After that move the producer never
/// leaves its core.
///
/// The SPSC invariant (single writer at any time) is enforced statically
/// by `&mut self` on [`Self::emit`]: there can be at most one mutable
/// borrow, and that borrow lives on the owning thread. A future refactor
/// that shares the producer across threads would have to either clone it
/// (no `Clone` impl exists) or wrap it in a lock (deliberately not
/// provided) — both surface in code review.
pub struct EventProducer {
    inner: Producer<WriteEvent>,
    core_id: usize,
    backpressure: Arc<BackpressureController>,
    /// The highest sequence this core has emitted, read by the Control Plane.
    progress: Arc<CoreEmitProgress>,
    /// Numbers each record's events per row, as WAL catch-up does.
    numbering: RecordNumbering,
    /// Latched once the consumer half is dropped, so we log the
    /// disconnect exactly once per producer instead of spamming
    /// a warning for every dropped event.
    disconnect_logged: AtomicBool,
    /// The scope of the ring-drop fail point: the owning core's node.
    #[cfg(feature = "failpoints")]
    fail_scope: crate::fail_point::FailScope,
}

impl EventProducer {
    /// Try to emit a write event. Returns `true` if enqueued, `false` if dropped.
    ///
    /// The Data Plane NEVER blocks waiting for the Event Plane to process —
    /// fire-and-forget into the ring buffer. Dropped events are WAL-backed:
    /// the Event Plane detects gaps via sequence numbers and replays from WAL.
    ///
    /// Updates backpressure state after each emit. When Suspended (>95%),
    /// events are dropped more aggressively (the Event Plane will enter
    /// WAL Catchup Mode to recover).
    pub fn emit(&mut self, mut event: WriteEvent) -> bool {
        self.numbering.stamp(&mut event);
        let sequence = event.sequence;
        let pushed = if self.dropped_by_fail_point(&event) {
            false
        } else {
            self.push(event)
        };
        // After the push: a reader that sees `sequence` finds the event on
        // the ring, or knows it was dropped.
        self.progress.note_emitted(sequence);
        pushed
    }

    /// Scope this producer's ring-drop fail point to the owning core's node.
    #[cfg(feature = "failpoints")]
    pub fn set_fail_scope(&mut self, scope: crate::fail_point::FailScope) {
        self.fail_scope = scope;
    }

    /// Whether a test armed fail point `event::bus::drop::<collection>` for
    /// `event`'s collection on this producer's node. The event is then lost
    /// as a full ring loses it: its sequence is spent and the Event Plane
    /// recovers it from the WAL.
    #[cfg(feature = "failpoints")]
    fn dropped_by_fail_point(&self, event: &WriteEvent) -> bool {
        crate::fail_point::eval_fail(
            self.fail_scope,
            &format!("event::bus::drop::{}", event.collection),
        )
        .is_some()
    }

    /// Without the `failpoints` feature no event is dropped here.
    #[cfg(not(feature = "failpoints"))]
    fn dropped_by_fail_point(&self, _event: &WriteEvent) -> bool {
        false
    }

    /// Update the backpressure state, then push `event` onto the ring.
    fn push(&mut self, event: WriteEvent) -> bool {
        let util = self.inner.utilization();

        // Update backpressure state.
        if let Some(new_state) = self.backpressure.update(util) {
            match new_state {
                PressureState::Throttled => {
                    tracing::info!(
                        core = self.core_id,
                        utilization = util,
                        "event bus backpressure: THROTTLED (>85%)"
                    );
                }
                PressureState::Suspended => {
                    tracing::warn!(
                        core = self.core_id,
                        utilization = util,
                        "event bus backpressure: SUSPENDED (>95%) — events will be dropped, WAL catchup needed"
                    );
                }
                PressureState::Normal => {
                    tracing::info!(
                        core = self.core_id,
                        utilization = util,
                        "event bus backpressure: NORMAL"
                    );
                }
            }
        }

        match self.inner.try_push(event) {
            Ok(()) => true,
            Err(BridgeError::Full { .. }) => {
                tracing::warn!(
                    core = self.core_id,
                    utilization = util,
                    "event bus full — event dropped (WAL-backed, will replay on gap)"
                );
                false
            }
            Err(BridgeError::Disconnected { .. }) => {
                // Consumer dropped — Event Plane is gone (shutdown or lifecycle bug).
                // Log once per producer; further events would just be noise.
                if !self.disconnect_logged.swap(true, Ordering::Relaxed) {
                    tracing::warn!(
                        core = self.core_id,
                        "event bus consumer disconnected — Event Plane is not running; \
                         events will be silently dropped on this core until restart"
                    );
                }
                false
            }
            Err(e) => {
                tracing::warn!(
                    core = self.core_id,
                    error = %e,
                    "event bus push failed — event dropped"
                );
                false
            }
        }
    }

    pub fn core_id(&self) -> usize {
        self.core_id
    }

    /// Current ring buffer utilization as a percentage (0–100).
    pub fn utilization(&self) -> u8 {
        self.inner.utilization()
    }

    /// Current backpressure state.
    pub fn pressure_state(&self) -> PressureState {
        self.backpressure.state()
    }

    /// Whether the producer has observed the consumer half being dropped.
    ///
    /// Latched on the first disconnect detection — once `true`, stays `true`
    /// for the producer's lifetime. A `true` reading means the Event Plane
    /// is gone (lifecycle bug or shutdown) and every subsequent `emit` will
    /// be silently dropped at the bus layer; the WAL replay path is the
    /// only recovery.
    pub fn is_consumer_disconnected(&self) -> bool {
        self.disconnect_logged.load(Ordering::Relaxed)
    }
}

/// The consumer half given to an Event Plane consumer task.
pub struct EventConsumerRx {
    inner: Consumer<WriteEvent>,
    core_id: usize,
    backpressure: Arc<BackpressureController>,
    progress: Arc<CoreEmitProgress>,
}

impl EventConsumerRx {
    /// Try to dequeue the next event. Returns `None` if the buffer is empty.
    pub fn try_recv(&mut self) -> Option<WriteEvent> {
        self.inner.try_pop().ok()
    }

    pub fn core_id(&self) -> usize {
        self.core_id
    }

    /// Current backpressure state (read from the shared controller).
    pub fn pressure_state(&self) -> PressureState {
        self.backpressure.state()
    }

    /// The emitted-event counter of this ring's core.
    pub fn progress(&self) -> Arc<CoreEmitProgress> {
        Arc::clone(&self.progress)
    }
}

/// Creates the event bus: one ring buffer pair per Data Plane core.
///
/// Returns `(producers, consumers)` — producers go to Data Plane cores,
/// consumers go to Event Plane Tokio tasks.
pub fn create_event_bus(num_cores: usize) -> (Vec<EventProducer>, Vec<EventConsumerRx>) {
    create_event_bus_with_capacity(num_cores, DEFAULT_EVENT_BUS_CAPACITY)
}

/// Creates the event bus with a custom ring buffer capacity.
pub fn create_event_bus_with_capacity(
    num_cores: usize,
    capacity: usize,
) -> (Vec<EventProducer>, Vec<EventConsumerRx>) {
    let mut producers = Vec::with_capacity(num_cores);
    let mut consumers = Vec::with_capacity(num_cores);

    for core_id in 0..num_cores {
        let (producer, consumer) = RingBuffer::channel::<WriteEvent>(capacity);
        let backpressure = Arc::new(BackpressureController::new(BackpressureConfig::default()));
        let progress = Arc::new(CoreEmitProgress::new());

        producers.push(EventProducer {
            inner: producer,
            core_id,
            backpressure: Arc::clone(&backpressure),
            progress: Arc::clone(&progress),
            numbering: RecordNumbering::new(),
            disconnect_logged: AtomicBool::new(false),
            #[cfg(feature = "failpoints")]
            fail_scope: crate::fail_point::FailScope::Any,
        });

        consumers.push(EventConsumerRx {
            inner: consumer,
            core_id,
            backpressure,
            progress,
        });
    }

    (producers, consumers)
}

#[cfg(test)]
#[path = "bus_tests.rs"]
mod tests;
