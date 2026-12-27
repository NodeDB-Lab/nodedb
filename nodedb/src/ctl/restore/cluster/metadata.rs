// SPDX-License-Identifier: BUSL-1.1

//! The metadata group's part of a cluster restore.
//!
//! A base holds the catalogs at its metadata applied index. The metadata log
//! entries after it, through the restore point, come from the metadata log
//! archive, and the restored log holds them for the next boot to apply.
//!
//! An entry survives by the rule data writes follow: the HLC stamp the
//! leader gave it is below the point's watermark. An entry after the point's index
//! never survives. A write that depends on an entry's effect carries an HLC
//! above the entry's stamp, and above the watermark once the point's entry
//! applied, so data and metadata split at the same instant. An unstamped
//! entry is cluster-internal (membership, epoch) and survives by position
//! alone.
//!
//! A dropped entry becomes an empty entry, so every index keeps its place.
//! Restore point entries become empty entries too: applying one cuts every
//! group of the restored cluster for a point it already passed. Their
//! catalog rows are written directly.

use std::collections::BTreeMap;

use nodedb_cluster::metadata_group::codec::decode_entry;
use nodedb_cluster::{MetadataEntry, entry_stamp};
use nodedb_raft::message::LogEntry;

use super::super::error::RestoreError;
use crate::control::security::catalog::restore_points::StoredRestorePoint;
use crate::storage::cold::ColdStorage;
use crate::storage::metadata_timeline::resolve_chain;
use crate::storage::raft_log_archive::{ArchivedLogEntry, fetch_chunk, list_all_chunks};

/// Every archived metadata log entry above an index, from every node life.
#[derive(Debug, Clone, Default)]
pub struct ArchivedMetadata {
    /// Entries above the index the fetch started at, by index.
    pub entries: BTreeMap<u64, ArchivedLogEntry>,
}

/// The metadata log entries a restore replays after its base.
#[derive(Debug, Clone, Default)]
pub struct MetadataTail {
    /// The base's metadata applied index. The restored log starts after it.
    pub base_index: u64,
    /// Entries `base_index + 1` through the restore point, in order.
    pub entries: Vec<ArchivedLogEntry>,
}

/// What one metadata entry does to the surrogate high-water mark.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SurrogateStep {
    /// `SurrogateAlloc`: raise the mark to at least this value.
    Raise(u32),
    /// `SurrogateReserve`: carve a batch of this size above the mark.
    Reserve(u32),
}

/// What the archived metadata log reserved in surrogates, at any index.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct SurrogateLog {
    /// Each step, by the index of its entry.
    pub steps: BTreeMap<u64, SurrogateStep>,
}

impl SurrogateLog {
    /// The highest surrogate ever issued, given the catalog's high-water
    /// mark `hwm` after it applied every reservation through `reserve_index`.
    ///
    /// The steps apply in log order, as a running node applies them: a batch
    /// after a raise sits above the raised mark. A raise the catalog already
    /// holds changes nothing.
    pub fn ceiling(&self, hwm: u32, reserve_index: u64) -> u32 {
        self.steps
            .iter()
            .fold(hwm, |mark, (index, step)| match step {
                SurrogateStep::Raise(to) => mark.max(*to),
                SurrogateStep::Reserve(_) if *index <= reserve_index => mark,
                SurrogateStep::Reserve(batch) => mark.saturating_add(*batch),
            })
    }

    /// The highest mark a `SurrogateAlloc` raised to.
    pub fn raised_to(&self) -> Option<u32> {
        self.steps
            .values()
            .filter_map(|step| match step {
                SurrogateStep::Raise(to) => Some(*to),
                SurrogateStep::Reserve(_) => None,
            })
            .max()
    }
}

/// Whether the restore drops the metadata entry `data` for a point with
/// watermark `watermark`. Restore point entries are handled apart.
fn dropped_at(data: &[u8], watermark: u64) -> bool {
    entry_stamp(data).is_some_and(|stamp| stamp >= watermark)
}

fn is_restore_point(data: &[u8]) -> bool {
    matches!(decode_entry(data), Ok(MetadataEntry::RestorePoint { .. }))
}

impl ArchivedMetadata {
    /// The lowest index at or below `through` whose entry the restore drops
    /// at `watermark`. A base whose catalogs hold that entry is unusable.
    pub fn first_dropped(&self, through: u64, watermark: u64) -> Option<u64> {
        self.entries
            .range(..=through)
            .find(|(_, entry)| dropped_at(&entry.data, watermark) && !is_restore_point(&entry.data))
            .map(|(index, _)| *index)
    }

    /// Entries `base_index + 1` through `through`, refusing a hole.
    pub fn tail(&self, base_index: u64, through: u64) -> Result<MetadataTail, RestoreError> {
        let from = base_index.saturating_add(1);
        let mut entries = Vec::new();
        for index in from..=through {
            let entry = self
                .entries
                .get(&index)
                .ok_or(RestoreError::MetadataLogGap {
                    from,
                    through,
                    missing: index,
                })?;
            entries.push(entry.clone());
        }
        Ok(MetadataTail {
            base_index,
            entries,
        })
    }

    /// Every surrogate reservation the entries hold.
    pub fn surrogates(&self) -> SurrogateLog {
        let mut log = SurrogateLog::default();
        for (index, entry) in &self.entries {
            match decode_entry(&entry.data) {
                Ok(MetadataEntry::SurrogateAlloc { hwm }) => {
                    log.steps.insert(*index, SurrogateStep::Raise(hwm));
                }
                Ok(MetadataEntry::SurrogateReserve { batch_size, .. }) => {
                    log.steps.insert(*index, SurrogateStep::Reserve(batch_size));
                }
                _ => {}
            }
        }
        log
    }
}

impl MetadataTail {
    /// The entries as the restored log holds them, every one at `term`, and
    /// the restore points among them.
    pub fn restored_entries(
        &self,
        term: u64,
        watermark: u64,
    ) -> (Vec<LogEntry>, Vec<StoredRestorePoint>) {
        let mut points = Vec::new();
        let entries = self
            .entries
            .iter()
            .map(|entry| {
                let data = match decode_entry(&entry.data) {
                    Ok(MetadataEntry::RestorePoint { hlc, created_at_ms }) => {
                        points.push(StoredRestorePoint {
                            id: entry.index,
                            hlc,
                            created_at_ms,
                        });
                        Vec::new()
                    }
                    _ if dropped_at(&entry.data, watermark) => Vec::new(),
                    _ => entry.data.clone(),
                };
                LogEntry {
                    term,
                    index: entry.index,
                    data,
                }
            })
            .collect();
        (entries, points)
    }
}

/// Fetch every archived metadata log entry above `after` of the history
/// `timeline` holds. `timeline`'s own archive serves each index it holds,
/// and each ancestor serves only the lower indexes its descendants lack,
/// through the index they branch at. Every node life of a timeline archives
/// the same log, so any of them serves an index another lacks.
pub async fn fetch_metadata_after(
    cold: &ColdStorage,
    key: &nodedb_wal::crypto::WalEncryptionKey,
    timeline: u64,
    after: u64,
) -> Result<ArchivedMetadata, RestoreError> {
    let store = cold.object_store();
    let mut held = ArchivedMetadata::default();
    for span in resolve_chain(&store, cold.prefix(), timeline, key).await? {
        if span.through.is_some_and(|through| through <= after) {
            continue;
        }
        for chunk in list_all_chunks(&store, cold.prefix(), span.timeline).await? {
            let lo = chunk.first.max(after.saturating_add(1));
            let hi = span
                .through
                .map_or(chunk.last, |through| through.min(chunk.last));
            if lo > hi || (lo..=hi).all(|index| held.entries.contains_key(&index)) {
                continue;
            }
            // The first span to hold an index wins: the timeline itself, then
            // each ancestor in turn.
            for entry in fetch_chunk(&store, &chunk.key, key).await?.entries {
                if entry.index > after && span.holds(entry.index) {
                    held.entries.entry(entry.index).or_insert(entry);
                }
            }
        }
    }
    Ok(held)
}

#[cfg(test)]
#[path = "metadata_tests.rs"]
mod tests;
