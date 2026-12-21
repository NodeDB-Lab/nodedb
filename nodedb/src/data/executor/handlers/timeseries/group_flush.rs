// SPDX-License-Identifier: BUSL-1.1

//! One committed record installs into a timeseries collection as one unit.
//!
//! A committed transaction's redo record can carry several timeseries
//! sub-records into one collection, all at the record's LSN. A partition
//! stamp names whole records only, so no flush may run between two of those
//! sub-records: the partition would hold part of the record, and restart
//! replay would either append that part again or lose the rest.
//!
//! So the replay arm measures the whole record before it writes any of it:
//! the rows and bytes each collection receives from every sub-record at that
//! LSN (`ts_record_loads`). A memtable that cannot take the record whole
//! flushes once, before the record's first row lands
//! (`CoreLoop::flush_ts_for_record`). No sub-record flushes. A record that
//! alone passes the memtable budget installs over it: it is committed, so it
//! must install, and the governor charge of the resident bytes reports the
//! overshoot as memory pressure. One flush after the record settles brings
//! the memtable back under budget, with a stamp that names the whole record
//! (`settle_redo_timeseries` live, `CoreLoop::settle_ts_replayed_record` in
//! restart replay).
//!
//! A batched install hands the arm one batch of the record per call, so the
//! arm cannot measure the record whole, and runs no flush of its own. The
//! stream validate measures the record instead (`stream_load`), and the
//! install's driver flushes by that measure once, before the arm's first
//! batch. After each batch the driver flushes every pressed memtable of the
//! record, and that flush's stamp names the record's ops below the batch's
//! end (`install_flush`): the one flush between two parts of a record, and
//! it names the part it holds. The settle flush names the whole record.

use std::collections::HashMap;

use nodedb_wal::WalRecord;
use nodedb_wal::record::RecordType;

use crate::data::executor::core_loop::CoreLoop;
use crate::engine::timeseries::ilp;
use crate::engine::timeseries::resolved_ingest::{RESOLVED_INGEST_FORMAT, ResolvedTsBatch};
use crate::types::{DatabaseId, TenantId};
use crate::wal::decode_batch_record;

use super::admission;

/// `(database, tenant, collection)`.
pub(in crate::data::executor) type TsKey = (DatabaseId, TenantId, String);

/// What one record writes into one timeseries collection.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub(in crate::data::executor) struct TsRecordLoad {
    /// Rows the record writes.
    pub rows: usize,
    /// Payload bytes the rows arrive as: the measure the budget test adds to
    /// the memtable's resident bytes.
    pub bytes: usize,
    /// Every ILP line the record writes, one per line, for the tag-headroom
    /// test. Empty for a sample batch, which carries no tags.
    pub ilp: String,
    /// Every resolved batch the record writes, encoded, for the tag-headroom
    /// test.
    pub resolved: Vec<Vec<u8>>,
}

/// Every timeseries collection the record at `records[start]` writes on
/// `core_id`, and the load it writes into each, summed over every
/// `TimeseriesBatch` at that record's LSN. `records` is in LSN order, so the
/// record's sub-records follow `start` directly.
pub(in crate::data::executor) fn ts_record_loads(
    records: &[WalRecord],
    start: usize,
    num_cores: usize,
    core_id: usize,
) -> HashMap<TsKey, TsRecordLoad> {
    let mut loads: HashMap<TsKey, TsRecordLoad> = HashMap::new();
    let Some(first) = records.get(start) else {
        return loads;
    };
    let lsn = first.header.lsn;
    for record in records[start..]
        .iter()
        .take_while(|record| record.header.lsn == lsn)
    {
        if RecordType::from_raw(record.logical_record_type()) != Some(RecordType::TimeseriesBatch) {
            continue;
        }
        let target_core = if num_cores > 0 {
            record.header.vshard_id as usize % num_cores
        } else {
            0
        };
        if target_core != core_id {
            continue;
        }
        let Ok(decoded) = decode_batch_record(&record.payload) else {
            continue;
        };
        if decoded.kind == "columnar" {
            continue;
        }
        let key = (
            DatabaseId::new(record.header.database_id),
            TenantId::new(record.header.tenant_id),
            decoded.collection,
        );
        let load = loads.entry(key).or_default();
        add_payload(load, &decoded.payload, decoded.format.as_deref());
    }
    loads
}

/// Add one sub-record's rows to `load`, decoded the way the replay arm
/// decodes them (`replay_timeseries_payload`).
fn add_payload(load: &mut TsRecordLoad, payload: &[u8], format: Option<&str>) {
    if format == Some(RESOLVED_INGEST_FORMAT) {
        // A batch that does not decode fails its install, which reports it.
        if let Ok(batch) = ResolvedTsBatch::from_bytes(payload) {
            load.rows = load.rows.saturating_add(batch.rows.len());
            load.bytes = load
                .bytes
                .saturating_add(usize::try_from(batch.resolved_bytes).unwrap_or(usize::MAX));
            load.resolved.push(payload.to_vec());
        }
        return;
    }
    load.bytes = load.bytes.saturating_add(payload.len());
    let lines: Vec<String> = match format {
        Some("ilp-msgpack") => zerompk::from_msgpack::<Vec<String>>(payload).unwrap_or_default(),
        Some("ilp") => utf8_lines(payload),
        // A JSON or msgpack row payload: its rows are counted by the ingest.
        // Its bytes still count toward the budget test. The replay arm
        // refuses a record that names no format or an unknown one.
        _ => Vec::new(),
    };
    for line in lines {
        if line.trim().is_empty() {
            continue;
        }
        load.rows += 1;
        load.ilp.push_str(&line);
        load.ilp.push('\n');
    }
}

fn utf8_lines(payload: &[u8]) -> Vec<String> {
    std::str::from_utf8(payload)
        .map(|text| text.lines().map(str::to_string).collect())
        .unwrap_or_default()
}

/// The record the timeseries replay arm is applying: its LSN and the
/// collections it writes on this core.
#[derive(Debug)]
pub(in crate::data::executor) struct TsRecordInProgress {
    lsn: u64,
    keys: Vec<TsKey>,
}

impl CoreLoop {
    /// Called by the timeseries replay arm at `records[index]`, a record
    /// routed to this core. When it starts a new record, restart replay
    /// settles the previous one, and every writing pass flushes the
    /// memtables that cannot take the new record whole, unless a batched
    /// install's driver runs the record's flushes. The validate pass of a
    /// committed-redo apply writes nothing and passes through.
    pub(in crate::data::executor) fn begin_ts_record(
        &mut self,
        records: &[WalRecord],
        index: usize,
        num_cores: usize,
        current: &mut Option<TsRecordInProgress>,
    ) {
        let Some(record) = records.get(index) else {
            return;
        };
        let lsn = record.header.lsn;
        if self.validating_committed_redo() || current.as_ref().is_some_and(|c| c.lsn == lsn) {
            return;
        }
        if let Some(previous) = current.take() {
            self.end_ts_record(previous);
        }
        let loads = ts_record_loads(records, index, num_cores, self.core_id);
        if !self.installing_batched()
            && let Err(e) = self.flush_ts_for_record(&loads)
        {
            self.report_ts_record_flush_error(lsn, e);
        }
        *current = Some(TsRecordInProgress {
            lsn,
            keys: loads.into_keys().collect(),
        });
    }

    /// The timeseries replay arm applied every sub-record of `record`. In
    /// restart replay, flush each memtable it left at or over its budget. A
    /// committed-redo install settles in `settle_redo_timeseries` instead.
    pub(in crate::data::executor) fn end_ts_record(&mut self, record: TsRecordInProgress) {
        if self.applying_committed_redo() {
            return;
        }
        if let Err(e) = self.settle_ts_replayed_record(&record.keys) {
            self.report_ts_record_flush_error(record.lsn, e);
        }
    }

    /// A flush around one record failed. A committed-redo install fails and
    /// rolls back: it can retry. Restart replay must apply the committed
    /// record all the same; its rows stay in the memtable over budget, and
    /// the next checkpoint flush retries and clamps its reported LSN.
    pub(super) fn report_ts_record_flush_error(&mut self, lsn: u64, error: crate::Error) {
        if let Some(scope) = self.redo_apply.scope.as_mut() {
            scope.record_error(error);
            return;
        }
        tracing::error!(
            core = self.core_id,
            lsn,
            error = %error,
            "timeseries flush around a replayed record failed; its rows stay in the \
             memtable until the next checkpoint flush"
        );
    }

    /// Flush every memtable in `loads` that cannot take its record whole:
    /// its resident bytes plus the record's reach the memtable budget, its
    /// tag dictionaries lack room for the record's values, or the engine
    /// budget is under pressure. An empty or absent memtable flushes nothing:
    /// a flush cannot make room there.
    ///
    /// Runs before the record's first row lands, and before a committed-redo
    /// install records any pre-image, so the undo never restores rows the
    /// flush moved to disk.
    fn flush_ts_for_record(&mut self, loads: &HashMap<TsKey, TsRecordLoad>) -> crate::Result<()> {
        let soft_limit = self.ts_tuning.memtable_budget_bytes;
        for (key, load) in loads {
            let Some(resident) = self
                .columnar_memtables
                .get(key)
                .filter(|mt| !mt.is_empty())
                .map(|mt| mt.memory_bytes())
            else {
                continue;
            };
            let lines = ilp::parse_batch(&load.ilp)
                .map(|batch| batch.into_lines())
                .unwrap_or_default();
            let fits = resident.saturating_add(load.bytes) < soft_limit
                && !self.ts_ingest_needs_flush(key, &lines)
                && self.resolved_tags_fit(key, &load.resolved);
            if fits {
                continue;
            }
            let now_ms = self.ingest_now_ms();
            self.flush_ts_collection(key.1, key.0, &key.2, now_ms)?;
        }
        Ok(())
    }

    /// Whether the tag dictionaries of `key`'s memtable hold every tag of
    /// every encoded resolved batch in `resolved`.
    fn resolved_tags_fit(&self, key: &TsKey, resolved: &[Vec<u8>]) -> bool {
        let Some(mt) = self.columnar_memtables.get(key) else {
            return true;
        };
        resolved.iter().all(|payload| {
            ResolvedTsBatch::from_bytes(payload).is_ok_and(|batch| {
                admission::rows_have_tag_headroom(
                    mt,
                    &batch.columns,
                    &batch.rows,
                    self.ts_tuning.max_tag_cardinality,
                )
            })
        })
    }

    /// After restart replay applied a whole record: flush each collection it
    /// wrote whose memtable is at or over its budget. The replay cursor has
    /// passed the record, so the flush's stamp names all of it.
    fn settle_ts_replayed_record(&mut self, keys: &[TsKey]) -> crate::Result<()> {
        let soft_limit = self.ts_tuning.memtable_budget_bytes;
        for key in keys {
            let over = self
                .columnar_memtables
                .get(key)
                .is_some_and(|mt| mt.memory_bytes() >= soft_limit);
            if over {
                let now_ms = self.ingest_now_ms();
                self.flush_ts_collection(key.1, key.0, &key.2, now_ms)?;
            }
        }
        Ok(())
    }
}

#[cfg(test)]
#[path = "group_flush_tests.rs"]
mod tests;
