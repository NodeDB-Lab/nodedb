// SPDX-License-Identifier: BUSL-1.1

//! Where a core's write events leave for the Event Plane.

use std::sync::Arc;

use crate::bridge::dispatch::OutcomeFloor;
use crate::event::bus::EventProducer;
use crate::event::interest::EventInterest;
use crate::types::Lsn;

/// The event bus side of a core.
pub(in crate::data::executor) struct EventOutlet {
    /// Emits WriteEvents to the Event Plane. One per core, `!Send` once
    /// pinned. `None` when the Event Plane is disabled.
    pub(in crate::data::executor) producer: Option<EventProducer>,
    /// The sequence of the last event this core emitted.
    pub(in crate::data::executor) sequence: u64,
    /// The highest LSN a write event of this core carried. A later write
    /// event carries at least it, so the Event Plane never reads an event
    /// applied out of LSN order as late data.
    pub(in crate::data::executor) lsn: Lsn,
    /// The node's outcome floor. A heartbeat reads it, so it advances on a
    /// core that receives no request. `None` until boot wires it.
    pub(in crate::data::executor) outcome_floor: Option<Arc<OutcomeFloor>>,
    /// The collections whose write events some Event Plane consumer reads.
    /// An engine that emits events on demand (a timeseries ingest) emits
    /// none for a collection outside it. Read lock-free. Holds no collection
    /// until boot wires the shared set via `set_event_interest`.
    pub(in crate::data::executor) interest: Arc<EventInterest>,
    /// Optional Loro CRDT update bytes for the next emitted `WriteEvent`.
    /// Set by CRDT apply handlers immediately before projecting the row and
    /// cleared immediately after so bytes never leak across events.
    pub(in crate::data::executor) pending_crdt_bytes: Vec<u8>,
}

impl EventOutlet {
    /// An outlet with no producer and an empty interest set.
    pub(in crate::data::executor) fn new() -> Self {
        Self {
            producer: None,
            sequence: 0,
            lsn: Lsn::ZERO,
            outcome_floor: None,
            interest: EventInterest::new(),
            pending_crdt_bytes: Vec::new(),
        }
    }
}
