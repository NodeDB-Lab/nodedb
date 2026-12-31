// SPDX-License-Identifier: BUSL-1.1

//! Timeseries write events rebuilt from a WAL record.
//!
//! A timeseries ingest resolves before its record is appended. The record, a
//! standalone `TimeseriesBatch` or a redo record's sub-record, carries the
//! resolved rows. When some Event Plane consumer read the collection at
//! resolve, each row carries its image, and the install emitted one Insert
//! per landed row. This rebuilds the same events from the same bytes: the
//! collection, `RowId::Batch`, the row image, the record's LSN and commit
//! HLC. The caller numbers them per record, as the producer numbered the
//! install's events, so a rebuilt event names the event the ring dropped.
//!
//! A record that carries no resolved rows, or whose batch emitted no events,
//! rebuilds nothing.
//!
//! An install that stored by column name wrote its outcome
//! (`install_outcome`): the rows that landed and how each reads. Such a
//! batch rebuilds one Insert per landed row, with its stored image. Every
//! other batch stored each row as it carries it.

use std::sync::Arc;

use tracing::warn;

use crate::engine::timeseries::install_outcome::TsOutcomeIndex;
use crate::engine::timeseries::resolved_ingest::{RESOLVED_INGEST_FORMAT, ResolvedTsBatch};
use crate::event::types::{RecordPosition, RowId, WriteEvent, WriteOp};
use crate::event::wal_replay_scope::ReplayScope;

/// The Insert events one `TimeseriesBatch` payload carries, in row order.
/// `outcomes` holds the install outcomes of the core that installed it.
pub(crate) fn replayed_timeseries_events(
    payload: &[u8],
    scope: &ReplayScope,
    outcomes: &TsOutcomeIndex,
    sequence: &mut u64,
) -> Vec<WriteEvent> {
    let Ok(record) = crate::wal::decode_batch_record(payload) else {
        warn!(
            lsn = scope.lsn.as_u64(),
            "WAL replay: a TimeseriesBatch payload matched no record shape; no event rebuilt"
        );
        return Vec::new();
    };
    if record.kind != "timeseries" || record.format.as_deref() != Some(RESOLVED_INGEST_FORMAT) {
        return Vec::new();
    }
    let batch = match ResolvedTsBatch::from_bytes(&record.payload) {
        Ok(batch) => batch,
        Err(error) => {
            warn!(
                lsn = scope.lsn.as_u64(),
                error = %error,
                "WAL replay: a resolved timeseries batch did not decode; no event rebuilt"
            );
            return Vec::new();
        }
    };
    if !batch.emits_events {
        return Vec::new();
    }
    // The images of the rows the install stored: its outcome's when it
    // wrote one, else every row's own.
    let images: Vec<Vec<u8>> = match outcomes.lookup(scope.lsn.as_u64(), &record.collection, &batch)
    {
        Ok(Some(outcome)) => outcome.images,
        Ok(None) => batch.rows.into_iter().map(|row| row.image).collect(),
        Err(error) => {
            warn!(
                lsn = scope.lsn.as_u64(),
                error = %error,
                "WAL replay: a timeseries install outcome did not read; no event rebuilt"
            );
            return Vec::new();
        }
    };
    let collection: Arc<str> = Arc::from(record.collection.as_str());
    let mut events = Vec::with_capacity(images.len());
    for image in images {
        let (system_time_ms, valid_time_ms) =
            crate::event::bitemporal_extract::extract_stamps(Some(image.as_slice()));
        *sequence += 1;
        events.push(WriteEvent {
            sequence: *sequence,
            collection: Arc::clone(&collection),
            op: WriteOp::Insert,
            row_id: RowId::Batch,
            lsn: scope.lsn,
            record: Some(RecordPosition::first(scope.lsn)),
            database_id: scope.database_id,
            tenant_id: scope.tenant_id,
            vshard_id: scope.vshard_id,
            source: scope.sources.other,
            new_value: Some(Arc::from(image)),
            old_value: None,
            system_time_ms,
            valid_time_ms,
            valid_interval: None,
            user_id: None,
            statement_digest: None,
            commit_hlc: scope.commit_hlc,
            image_fault: None,
            crdt_bytes: Vec::new(),
        });
    }
    events
}

#[cfg(test)]
#[path = "wal_replay_timeseries_tests.rs"]
mod tests;
