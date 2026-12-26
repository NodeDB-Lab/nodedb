// SPDX-License-Identifier: BUSL-1.1

//! Boot's read of the WAL for the entries whose change events a restart
//! stages again.
//!
//! Every replicated write the funnel applies appends its entry's
//! `ChangePosition` marker before its first record. The marker's tail names
//! the rows the write yields, or that its `TransactionRedo` record names them
//! (see `MarkerChanges`). Boot keeps an entry when:
//!
//! - a record of the entry's proposal key, other than a `WriteAborted`
//!   marker, outlived replay: the write's effect replays, and a restart
//!   skips its entry as a repeat. A final refusal leaves only its keyed
//!   `WriteAborted` marker, so it publishes nothing. A versioned point write
//!   cancels its own forward record with a keyed marker too, and keeps the
//!   group parts that carry its rows, so it counts as applied;
//! - no marker of the key withholds its events: a refusal that kept its
//!   records publishes nothing;
//! - for a marker whose redo record names its rows, a record of the key other
//!   than `ProposalApplied` survives. A snapshot install appends that record
//!   for each entry it covers, a refused one too, and the snapshot carries the
//!   entry's effect;
//! - its `TransactionRedo` record was not cancelled. A crash in the middle of
//!   a refusal leaves group records of a cancelled redo, and that write
//!   publishes nothing.
//!
//! A chunked redo's marker names its entry in its stream reference. Its row
//! changes stay in the stream's chunks, so the entry keeps the reference
//! when the WAL still holds the first chunk.
//!
//! Boot reads every such entry, whatever its group's saved floor. The end of
//! boot's data-group replay releases each one no delivery restaged.

use std::collections::{HashMap, HashSet};

use nodedb_wal::WalRecord;
use nodedb_wal::record::RecordType;

use crate::event::cdc::position::{ChangePositionMarker, MarkerChanges};
use crate::types::{DatabaseId, Lsn, TenantId, VShardId};
use crate::wal::manager::WalFloorHolds;
use crate::wal::{RedoRecord, RedoRowChange, RedoStreamRef, WriteGroupRecord};

use super::store::{RecoveredChanges, UnjournaledEntries};

/// Where a marker's rows are.
enum MarkedTail {
    Rows(Vec<RedoRowChange>),
    OfRedo,
}

/// The last marker of one proposal key whose tail names its rows.
struct MarkedRows {
    marker: ChangePositionMarker,
    lsn: u64,
    tenant_id: u64,
    database_id: u64,
    vshard_id: u32,
    commit_hlc: u64,
    tail: MarkedTail,
}

/// What one pass over the WAL found.
#[derive(Default)]
struct WalScan {
    marked: HashMap<u64, MarkedRows>,
    withheld: HashSet<u64>,
    applied: HashSet<u64>,
    /// The keys a `ProposalApplied` record names. A write that journals no
    /// row of its own and a snapshot install both append one.
    named_applied: HashSet<u64>,
    chunk_lsns: HashSet<u64>,
    /// The position in the records of each key's last `TransactionRedo`
    /// record.
    redo_records: HashMap<u64, usize>,
}

impl WalScan {
    fn of(records: &[WalRecord]) -> crate::Result<Self> {
        let mut scan = Self::default();
        for (at, record) in records.iter().enumerate() {
            let key = record.apply_key();
            match RecordType::from_raw(record.logical_record_type()) {
                Some(RecordType::ChangePosition) => scan.note_marker(record)?,
                // An abort marker is no effect of its write.
                Some(RecordType::WriteAborted) => {}
                Some(RecordType::ProposalApplied) if key != 0 => {
                    scan.named_applied.insert(key);
                }
                Some(RecordType::RedoChunk) => {
                    scan.chunk_lsns.insert(record.header.lsn);
                    if key != 0 {
                        scan.applied.insert(key);
                    }
                }
                Some(RecordType::TransactionRedo) if key != 0 => {
                    scan.applied.insert(key);
                    scan.redo_records.insert(key, at);
                }
                _ if key != 0 => {
                    scan.applied.insert(key);
                }
                _ => {}
            }
        }
        Ok(scan)
    }

    fn note_marker(&mut self, record: &WalRecord) -> crate::Result<()> {
        let marker = ChangePositionMarker::from_bytes(&record.payload).map_err(|error| {
            crate::Error::Serialization {
                format: "change position marker".into(),
                detail: format!("WAL record at lsn {}: {error}", record.header.lsn),
            }
        })?;
        if marker.apply_key == 0 {
            return Ok(());
        }
        let tail = match MarkerChanges::of_payload(&record.payload)? {
            // A marker a boot journalled again for a write whose origin a
            // crash cut, when its plan named no row.
            None => return Ok(()),
            Some(MarkerChanges::Withheld) => {
                self.withheld.insert(marker.apply_key);
                return Ok(());
            }
            Some(MarkerChanges::Rows(rows)) => MarkedTail::Rows(rows),
            Some(MarkerChanges::OfRedo) => MarkedTail::OfRedo,
        };
        self.marked.insert(
            marker.apply_key,
            MarkedRows {
                marker,
                lsn: record.header.lsn,
                tenant_id: record.header.tenant_id,
                database_id: record.header.database_id,
                vshard_id: record.header.vshard_id,
                commit_hlc: record.header.commit_hlc,
                tail,
            },
        );
        Ok(())
    }
}

impl UnjournaledEntries {
    /// Keep every applied entry of `records`, the WAL replay reads at boot,
    /// whose change events a delivery stages again. Each holds its records
    /// in the WAL through `holds`. Returns how many it kept.
    ///
    /// Runs at boot, before the data-group apply loop starts.
    pub fn recover(&self, records: &[WalRecord], holds: &WalFloorHolds) -> crate::Result<usize> {
        let scan = WalScan::of(records)?;
        let mut streams: HashMap<(u64, u64), RedoStreamRef> = HashMap::new();
        for (_, reference) in crate::wal::redo::markers_in(records)? {
            if let (Some(entry), Some(first)) = (reference.entry, reference.first_lsn())
                && scan.chunk_lsns.contains(&first)
            {
                streams.insert((entry.group_id, entry.log_index), reference);
            }
        }
        let mut kept = 0usize;
        for (key, marked) in scan.marked {
            let applied = scan.applied.contains(&key)
                || matches!(marked.tail, MarkedTail::Rows(_)) && scan.named_applied.contains(&key);
            if !applied || scan.withheld.contains(&key) {
                continue;
            }
            let rows = match marked.tail {
                MarkedTail::Rows(rows) => rows,
                MarkedTail::OfRedo => {
                    match redo_rows(records, &scan.redo_records, key, marked.lsn)? {
                        Some(rows) => rows,
                        None => {
                            tracing::info!(
                                proposal_key = key,
                                marker_lsn = marked.lsn,
                                "a crash cut the refusal of this redo; its change events are not staged"
                            );
                            continue;
                        }
                    }
                }
            };
            let at = (
                marked.marker.position.group_id,
                marked.marker.position.log_index,
            );
            let stream = streams.remove(&at);
            let mut entry_holds = vec![holds.hold(Lsn::new(marked.lsn))];
            if let Some(first) = stream.as_ref().and_then(RedoStreamRef::first_lsn) {
                entry_holds.push(holds.hold(Lsn::new(first)));
            }
            self.insert_recovered(
                at.0,
                at.1,
                RecoveredChanges {
                    lsn: Lsn::new(marked.lsn),
                    tenant_id: TenantId::new(marked.tenant_id),
                    database_id: DatabaseId::new(marked.database_id),
                    vshard_id: VShardId::new(marked.vshard_id),
                    commit_hlc: marked.commit_hlc,
                    rows,
                    stream,
                },
                entry_holds,
            );
            kept += 1;
        }
        Ok(kept)
    }
}

/// The row changes the `TransactionRedo` record of proposal `key` names:
/// the applied write whose marker at `marker_lsn` says its record holds
/// them. `None` when the write was refused (see [`redo_refused`]), so it
/// publishes nothing.
///
/// A record that is absent with no refusal is an error: the WAL lost a
/// record it made durable before the ones it still holds.
fn redo_rows(
    records: &[WalRecord],
    redo_records: &HashMap<u64, usize>,
    key: u64,
    marker_lsn: u64,
) -> crate::Result<Option<Vec<RedoRowChange>>> {
    let Some(record) = redo_records
        .get(&key)
        .and_then(|at| records.get(*at))
        .filter(|record| record.header.lsn > marker_lsn)
    else {
        if redo_refused(records, key, marker_lsn)? {
            return Ok(None);
        }
        return Err(crate::Error::Internal {
            detail: format!(
                "the change marker at lsn {marker_lsn} names its write's TransactionRedo \
                 record, and the WAL holds no such record after it for proposal {key:#x}"
            ),
        });
    };
    Ok(Some(RedoRecord::from_bytes(&record.payload)?.row_changes))
}

/// Whether the WAL cancels the `TransactionRedo` record of proposal `key`
/// appended after `marker_lsn`.
///
/// A refusal cancels the record first, then each group record that follows
/// it. A crash between the two leaves a group record of the key. That record
/// names the redo as its origin, and a `WriteAborted` record names the same
/// LSN.
fn redo_refused(records: &[WalRecord], key: u64, marker_lsn: u64) -> crate::Result<bool> {
    let mut origins = HashSet::new();
    let mut aborted = HashSet::new();
    for record in records
        .iter()
        .filter(|record| record.header.lsn > marker_lsn)
    {
        match RecordType::from_raw(record.logical_record_type()) {
            Some(RecordType::WriteGroup) if record.apply_key() == key => {
                let group = WriteGroupRecord::from_bytes(&record.payload)?.group;
                origins.insert(group.origin);
            }
            Some(RecordType::WriteAborted) => {
                let abort = nodedb_wal::WriteAbortedPayload::from_bytes(&record.payload)
                    .map_err(crate::Error::Wal)?;
                aborted.insert(abort.aborted_lsn);
            }
            _ => {}
        }
    }
    Ok(origins
        .iter()
        .any(|origin| *origin > marker_lsn && aborted.contains(origin)))
}

#[cfg(test)]
#[path = "recover_tests.rs"]
mod tests;
