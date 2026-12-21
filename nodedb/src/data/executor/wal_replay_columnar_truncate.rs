// SPDX-License-Identifier: BUSL-1.1

//! WAL replay for the columnar-family `TRUNCATE` records
//! (`RecordType::ColumnarTruncate`, `RecordType::TimeseriesTruncate`) and
//! the per-collection floor an erasing truncate imposes on the
//! `TimeseriesBatch` records written before it.
//!
//! Both records route through the live handlers, so replay leaves the
//! engines exactly as the live truncate did.
//!
//! A columnar truncate ends every row at its ordinal and keeps the rows as
//! history. A timeseries truncate ends every partition at its ordinal and
//! keeps the partitions as history. Replay applies every record below
//! either one, then the truncate, so the same versions end at the same
//! ordinals. Only a columnar truncate marked `erase_history` floors the
//! records below it: `replay_timeseries_wal` skips them through
//! [`TruncateFloors`] rather than ingesting rows the truncate wipes again.
//!
//! A timeseries truncate that took effect before the crash is named by its
//! collection's replay stamp. Replay never re-applies it: a record below its
//! LSN that applied after it sits in the memtable as a current row, and a
//! second apply would end it.

use crate::data::executor::handlers::columnar_truncate::TruncateHistory;
use std::collections::HashMap;

use nodedb_types::columnar::ColumnarTruncateWalRecord;
use nodedb_wal::WalRecord;
use nodedb_wal::record::RecordType;

use super::core_loop::CoreLoop;
use crate::bridge::envelope::{PhysicalPlan, Status};
use crate::types::{DatabaseId, Lsn, TenantId};
use nodedb_physical::physical_plan::{ColumnarOp, TimeseriesOp};

/// The key of one columnar-family collection on a core.
type CollectionKey = (DatabaseId, TenantId, String);

/// The erasing truncates a replay pass must honour, read off the WAL before
/// the engine pass replays it.
#[derive(Debug, Default)]
pub(in crate::data::executor) struct TruncateFloors {
    /// Highest LSN of an erasing truncate, per collection. Its replay
    /// removes every earlier record of the collection.
    floors: HashMap<CollectionKey, u64>,
}

/// The collection an erasing truncate record names: a columnar truncate the
/// record marks `erase_history`. `None` for any other record, a truncate
/// that ends its rows as history included.
fn erasing_truncate_target(record: &WalRecord) -> Option<CollectionKey> {
    let record_type = RecordType::from_raw(record.logical_record_type());
    if record_type != Some(RecordType::ColumnarTruncate) {
        return None;
    }
    let payload = zerompk::from_msgpack::<ColumnarTruncateWalRecord>(&record.payload).ok()?;
    payload.erase_history.then(|| {
        (
            DatabaseId::new(record.header.database_id),
            TenantId::new(record.header.tenant_id),
            payload.collection,
        )
    })
}

impl TruncateFloors {
    /// Collect the erasing truncate records that route to `core_id`. A
    /// truncate that ends its rows imposes no floor: every earlier record
    /// replays, and the truncate's replay ends the rows as the live truncate
    /// did, so a read before it still sees them.
    pub(in crate::data::executor) fn collect(
        records: &[WalRecord],
        num_cores: usize,
        core_id: usize,
    ) -> Self {
        let mut this = Self::default();
        for record in records {
            let target_core = if num_cores > 0 {
                record.header.vshard_id as usize % num_cores
            } else {
                0
            };
            if target_core != core_id {
                continue;
            }
            let Some(key) = erasing_truncate_target(record) else {
                continue;
            };
            let floor = this.floors.entry(key).or_insert(0u64);
            *floor = (*floor).max(record.header.lsn);
        }
        this
    }

    /// Whether a record at `lsn` for `key` is removed by an erasing truncate
    /// of that collection.
    ///
    /// Strictly below the truncate: a record at the truncate's own LSN is a
    /// sibling sub-record of the same transaction redo group. Replay applies
    /// a group's sub-records in the order the transaction wrote them, so a
    /// row staged before the truncate is removed by the truncate's own
    /// replay, and a row staged after it must apply.
    pub(in crate::data::executor) fn covers(&self, key: &CollectionKey, lsn: u64) -> bool {
        self.floors.get(key).is_some_and(|floor| lsn < *floor)
    }

    /// Same as [`Self::covers`], keyed by the collection's parts. The key
    /// is only built when a truncate exists at all, so a WAL with none
    /// costs no allocation per record.
    pub(in crate::data::executor) fn covers_collection(
        &self,
        database_id: DatabaseId,
        tenant_id: TenantId,
        collection: &str,
        lsn: u64,
    ) -> bool {
        if self.floors.is_empty() {
            return false;
        }
        self.covers(&(database_id, tenant_id, collection.to_string()), lsn)
    }
}

impl CoreLoop {
    /// Replay one truncate record of either columnar-family engine. `record`
    /// is a `ColumnarTruncate` or `TimeseriesTruncate` record already routed
    /// to this core; the record type picks the engine. `op` is the record's
    /// op index in its committed redo record, when it is a sub-record of
    /// one.
    pub(in crate::data::executor) fn replay_truncate_record(
        &mut self,
        record: &WalRecord,
        op: Option<u64>,
        tombstones: &nodedb_wal::TombstoneSet,
    ) -> bool {
        let database_id = DatabaseId::new(record.header.database_id);
        let columnar = RecordType::from_raw(record.logical_record_type())
            == Some(RecordType::ColumnarTruncate);
        if columnar {
            self.replay_columnar_truncate(
                &record.payload,
                record.header.tenant_id,
                database_id,
                record.header.lsn,
                tombstones,
            )
        } else {
            self.replay_timeseries_truncate(record, op, database_id, tombstones)
        }
    }

    /// Replay one `ColumnarTruncate` record through the live handler. Gated
    /// by the restored columnar checkpoint: a generation stamped at or above
    /// this LSN already reflects the truncate, and re-applying it would wipe
    /// the rows written after it that the checkpoint holds.
    pub(in crate::data::executor) fn replay_columnar_truncate(
        &mut self,
        payload: &[u8],
        tenant_id: u64,
        database_id: DatabaseId,
        record_lsn: u64,
        tombstones: &nodedb_wal::TombstoneSet,
    ) -> bool {
        let record = match zerompk::from_msgpack::<ColumnarTruncateWalRecord>(payload) {
            Ok(record) => record,
            Err(e) => {
                self.replay_record_unapplied(
                    "columnar",
                    "truncate_decode",
                    record_lsn,
                    &format!("truncate record does not decode: {e}"),
                );
                return false;
            }
        };
        if tombstones.is_tombstoned(
            database_id.as_u64(),
            tenant_id,
            &record.collection,
            record_lsn,
        ) {
            return false;
        }
        if self.replay_watermark_skips(self.floors.replay_floors.columnar.covers(record_lsn)) {
            return false;
        }
        if self.claim_for_validation() {
            return false;
        }
        let Some(vshard) =
            self.replay_vshard("columnar", record_lsn, database_id, &record.collection)
        else {
            return false;
        };
        let Some(qualified) = self.replay_qualified(
            "columnar",
            record_lsn,
            database_id,
            record.collection.clone(),
        ) else {
            return false;
        };
        let task = Self::replay_task(
            TenantId::new(tenant_id),
            database_id,
            vshard,
            PhysicalPlan::Columnar(ColumnarOp::Truncate {
                collection: qualified,
                restart_identity: false,
                system_from: record.system_from,
                erase_history: record.erase_history,
                provenance: record.provenance.clone(),
            }),
            Some(Lsn::new(record_lsn)),
        );
        // The stamp the live truncate's tombstones took.
        let history = TruncateHistory::of(record.erase_history, record.system_from);
        let response = match &record.provenance {
            // A sync truncate replays through the gate, which restores the
            // stream's mark as the live apply set it. It never rides a
            // committed transaction, so it records no redo undo.
            Some(prov) => {
                self.execute_columnar_sync_truncate(&task, &record.collection, history, prov)
            }
            None => {
                let mut undo = Vec::new();
                let recording = self.recording_redo_undo();
                let response = self.execute_columnar_truncate(
                    &task,
                    &record.collection,
                    history,
                    recording.then_some(&mut undo),
                );
                self.record_redo_undo(undo);
                response
            }
        };
        if response.status != Status::Ok {
            self.replay_record_rejected(
                "columnar",
                record_lsn,
                response.error_code,
                &format!(
                    "columnar truncate handler rejected truncate of '{}'",
                    record.collection
                ),
            );
            return false;
        }
        true
    }

    /// Replay one `TimeseriesTruncate` record through the live handler, at
    /// the ordinal the record carries. Gated by the collection's replay
    /// stamp: a truncate it names already took effect, and re-applying it
    /// would end rows that applied after it. A truncate that is op `k` of a
    /// committed record is named by op, through `k + 1`, in the stamp's
    /// partial records, or whole with its record.
    pub(in crate::data::executor) fn replay_timeseries_truncate(
        &mut self,
        wal_record: &WalRecord,
        op: Option<u64>,
        database_id: DatabaseId,
        tombstones: &nodedb_wal::TombstoneSet,
    ) -> bool {
        let tenant_id = wal_record.header.tenant_id;
        let record_lsn = wal_record.header.lsn;
        let record = match zerompk::from_msgpack::<ColumnarTruncateWalRecord>(&wal_record.payload) {
            Ok(record) => record,
            Err(e) => {
                self.replay_record_unapplied(
                    "timeseries",
                    "truncate_decode",
                    record_lsn,
                    &format!("truncate record does not decode: {e}"),
                );
                return false;
            }
        };
        if tombstones.is_tombstoned(
            database_id.as_u64(),
            tenant_id,
            &record.collection,
            record_lsn,
        ) {
            return false;
        }
        let tid = TenantId::new(tenant_id);
        let key = (database_id, tid, record.collection.clone());
        // A truncate that is an op of a committed record is named by op: a
        // record can truncate a collection twice. One named whole with its
        // record took effect too. A standalone truncate is named by LSN.
        let named = match op {
            Some(_) => self.ts_rows_named(&key, record_lsn),
            None => self.ts_truncate_named(&key, record_lsn),
        };
        if self.replay_watermark_skips(named) || self.ts_partial_replay_skips(&key, record_lsn, op)
        {
            return false;
        }
        if self.claim_for_validation() {
            return false;
        }
        let Some(vshard) =
            self.replay_vshard("timeseries", record_lsn, database_id, &record.collection)
        else {
            return false;
        };
        let Some(qualified) = self.replay_qualified(
            "timeseries",
            record_lsn,
            database_id,
            record.collection.clone(),
        ) else {
            return false;
        };
        let task = Self::replay_task(
            tid,
            database_id,
            vshard,
            PhysicalPlan::Timeseries(TimeseriesOp::Truncate {
                collection: qualified,
                restart_identity: false,
            }),
            Some(Lsn::new(record_lsn)),
        );
        // The install records what the truncate changed until the whole
        // record landed, so a rollback can reverse it.
        let mut undo = Vec::new();
        let recording = self.recording_redo_undo();
        let outer = self.enter_record_ordinal(wal_record);
        // A truncate inside a committed record flushes the record's ops
        // before it, and its stamps name those ops in part.
        let before =
            self.record_op(op)
                .map(|ops_through| crate::types::partial_record::PartialRecord {
                    lsn: record_lsn,
                    ops_through,
                });
        let response = self.execute_timeseries_truncate_in_record(
            &task,
            &record.collection,
            recording.then_some(&mut undo),
            before,
        );
        self.apply_scope.replicated_ordinal = outer;
        self.record_redo_undo(undo);
        if response.status != Status::Ok {
            self.replay_record_rejected(
                "timeseries",
                record_lsn,
                response.error_code,
                &format!(
                    "timeseries truncate handler rejected truncate of '{}'",
                    record.collection
                ),
            );
            return false;
        }
        true
    }
}

#[cfg(test)]
#[path = "wal_replay_columnar_truncate_tests.rs"]
mod tests;
