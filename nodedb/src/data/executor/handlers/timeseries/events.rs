// SPDX-License-Identifier: BUSL-1.1

//! Write events of a timeseries ingest.
//!
//! Timeseries rows are append-only: an ingest only inserts rows, so each
//! stored row is one Insert event. The event carries the row as a scan reads
//! it. A timeseries row has no identity of its own, so its event names no
//! single row ([`RowId::Batch`]). The producer numbers the events of one
//! record in row order, which tells them apart.
//!
//! An ingest builds these events only when some Event Plane consumer reads
//! the collection, so a collection nothing consumes pays nothing for them.
//!
//! A resolved ingest (`ingest_resolved`) records whether a consumer read the
//! collection at resolve and each row's image, and emits those images for the
//! rows that landed. WAL catch-up rebuilds the same events from the record.
//! This module emits for an ingest that reached its core unresolved: a
//! staged write, or a write whose caller appended its record upstream. Such
//! a record carries lines only, so WAL catch-up rebuilds none of its events.
//! Restart replay emits none.

use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::core_loop::event_emit::RowWriteEvent;
use crate::data::executor::task::ExecutionTask;
use crate::event::WriteOp;
use crate::event::types::RowId;

use super::ingest_dispatch::TimeseriesApplyMode;

impl CoreLoop {
    /// Whether an unresolved live ingest into `collection` owes the Event
    /// Plane its rows.
    pub(super) fn ts_ingest_emits_events(
        &self,
        task: &ExecutionTask,
        collection: &str,
        mode: TimeseriesApplyMode,
    ) -> bool {
        mode == TimeseriesApplyMode::Immediate
            && self.events.producer.is_some()
            && self
                .events
                .interest
                .consumes(task.request.database_id, collection)
    }

    /// Emit one Insert event per stored row in `rows`, in row order.
    pub(super) fn emit_ts_ingest_events(
        &mut self,
        task: &ExecutionTask,
        collection: &str,
        rows: &[rmpv::Value],
    ) {
        let mut image = Vec::new();
        for row in rows {
            image.clear();
            if let Err(error) = rmpv::encode::write_value(&mut image, row) {
                tracing::error!(
                    collection,
                    error = %error,
                    "a stored timeseries row did not encode; no event emitted for it"
                );
                continue;
            }
            self.emit_event_with_row_id_as(
                task,
                task.request.event_source,
                RowWriteEvent {
                    collection,
                    op: WriteOp::Insert,
                    row_id: RowId::Batch,
                    new_value: Some(&image),
                    old_value: None,
                    valid_interval: None,
                    image_fault: None,
                },
            );
        }
    }
}

#[cfg(test)]
#[path = "events_tests.rs"]
mod tests;
