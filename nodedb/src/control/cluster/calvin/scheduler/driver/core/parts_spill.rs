// SPDX-License-Identifier: BUSL-1.1

//! Spill-backed storage and streaming reader for multi-part Calvin txns.
//!
//! Each vShard holds received parts in RAM up to `spill_threshold_bytes`. Once
//! a txn's received payload crosses that threshold (or when the threshold is
//! `0`), every received part for that txn spills to
//! `{data_dir}/calvin-parts/vshard-{vshard_id}/txn-{epoch}-{position}.parts`,
//! freeing the `Arc<Vec<u8>>` allocations. [`PartReader`] streams parts in
//! index order, decoding at most one part batch (or one joined chunked task)
//! at a time.

use std::collections::BTreeMap;
use std::fs::{File, OpenOptions};
use std::io::{Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use nodedb_cluster::calvin::types::TaskChunk;
use nodedb_physical::physical_plan::PhysicalPlan;

use super::parts_error::PartsError;
pub(super) use super::parts_reader::PartReader;
use crate::control::cluster::calvin::scheduler::lock_manager::TxnId;
use crate::data::executor::handlers::spill::{SpillError, SpillLease, SpillQuotaTracker};
use crate::types::TenantId;

/// Default spill threshold before multi-part payloads spill to disk (256 KiB).
pub(super) const DEFAULT_SPILL_THRESHOLD_BYTES: usize = 256 * 1024;

/// Where a single received part's raw bytes reside.
#[derive(Debug, Clone)]
pub(super) enum StoredPart {
    InMemory(Arc<Vec<u8>>),
    OnDisk { offset: u64, len: u32 },
}

/// One part stored inside `Assembly.received`.
#[derive(Debug, Clone)]
pub(super) struct ReceivedPart {
    pub(super) first_task: u32,
    pub(super) stored: StoredPart,
    pub(super) chunk: Option<TaskChunk>,
}

/// One decoded local batch yielded by [`PartReader::next_batch`].
#[derive(Debug)]
pub(super) struct PartBatch {
    pub(super) part_index: u32,
    pub(super) tasks: Vec<(u32, PhysicalPlan)>,
}

/// Input descriptor for storing one received part in [`PartSpillStore`].
pub(super) struct PartEntry {
    pub(super) index: u32,
    pub(super) first_task: u32,
    pub(super) plans: Arc<Vec<u8>>,
    pub(super) chunk: Option<TaskChunk>,
}

#[derive(Debug)]
struct SpilledTxnFile {
    path: PathBuf,
    lease: Option<SpillLease>,
}

/// Manages optional on-disk spill files for multi-part Calvin txns on one
/// vShard scheduler.
#[derive(Debug)]
pub(in crate::control::cluster::calvin::scheduler::driver::core) struct PartSpillStore {
    dir: PathBuf,
    spill_threshold_bytes: usize,
    spill_quota: Option<Arc<SpillQuotaTracker>>,
    spilled_files: BTreeMap<TxnId, SpilledTxnFile>,
}

impl Default for PartSpillStore {
    fn default() -> Self {
        Self::new(None, 0, DEFAULT_SPILL_THRESHOLD_BYTES)
    }
}

impl Drop for PartSpillStore {
    fn drop(&mut self) {
        self.remove_all();
    }
}

impl PartSpillStore {
    /// Open `{base}/calvin-parts/vshard-{vshard_id}/` (falling back to
    /// `std::env::temp_dir()` when `data_dir` is `None`) and sweep any stale
    /// spill files from an earlier process.
    pub(in crate::control::cluster::calvin::scheduler::driver::core) fn new(
        data_dir: Option<&Path>,
        vshard_id: u32,
        spill_threshold_bytes: usize,
    ) -> Self {
        let base = data_dir.map_or_else(std::env::temp_dir, Path::to_path_buf);
        let dir = base
            .join("calvin-parts")
            .join(format!("vshard-{vshard_id}"));
        if let Ok(entries) = std::fs::read_dir(&dir) {
            for entry in entries.flatten() {
                let path = entry.path();
                if path.is_file() {
                    let _ = std::fs::remove_file(&path);
                }
            }
        }
        Self {
            dir,
            spill_threshold_bytes,
            spill_quota: None,
            spilled_files: BTreeMap::new(),
        }
    }

    /// Attach the shared tenant spill quota tracker for enforced accounting.
    pub(in crate::control::cluster::calvin::scheduler::driver::core) fn with_spill_quota(
        mut self,
        spill_quota: Arc<SpillQuotaTracker>,
    ) -> Self {
        self.spill_quota = Some(spill_quota);
        self
    }

    pub(super) fn spill_path(&self, txn_id: TxnId) -> Option<&Path> {
        self.spilled_files.get(&txn_id).map(|f| f.path.as_path())
    }

    #[cfg(test)]
    pub(super) fn spill_dir(&self) -> &Path {
        &self.dir
    }

    /// Store one part into `received`, lazily spilling all existing and new
    /// parts of `txn_id` to disk once `received_bytes > spill_threshold_bytes`
    /// (or immediately when `spill_threshold_bytes == 0`).
    pub(super) fn store_part(
        &mut self,
        txn_id: TxnId,
        tenant_id: TenantId,
        received_bytes: &mut usize,
        received: &mut BTreeMap<u32, ReceivedPart>,
        entry: PartEntry,
    ) -> Result<(), PartsError> {
        let PartEntry {
            index,
            first_task,
            plans,
            chunk,
        } = entry;
        let new_total = received_bytes.saturating_add(plans.len());
        let should_spill = self.spilled_files.contains_key(&txn_id)
            || self.spill_threshold_bytes == 0
            || new_total > self.spill_threshold_bytes;
        if !should_spill {
            *received_bytes = new_total;
            received.insert(
                index,
                ReceivedPart {
                    first_task,
                    stored: StoredPart::InMemory(plans),
                    chunk,
                },
            );
            return Ok(());
        }

        let existing_mem_bytes: u64 = received
            .values()
            .filter_map(|part| match &part.stored {
                StoredPart::InMemory(bytes) => Some(bytes.len() as u64),
                StoredPart::OnDisk { .. } => None,
            })
            .sum();
        let charge_bytes = existing_mem_bytes.saturating_add(plans.len() as u64);

        let mut new_lease = if self.spilled_files.contains_key(&txn_id) {
            None
        } else {
            self.spill_quota
                .as_ref()
                .map(|tracker| tracker.lease(tenant_id, true))
        };
        let active_lease = match self.spilled_files.get_mut(&txn_id) {
            Some(existing) => existing.lease.as_mut(),
            None => new_lease.as_mut(),
        };
        if let Some(lease) = active_lease {
            lease
                .try_charge(charge_bytes)
                .map_err(parts_spill_quota_err)?;
        }

        std::fs::create_dir_all(&self.dir).map_err(|source| PartsError::SpillIo {
            action: "create_dir_all",
            source,
        })?;
        let path = self
            .spilled_files
            .entry(txn_id)
            .or_insert_with(|| SpilledTxnFile {
                path: self
                    .dir
                    .join(format!("txn-{}-{}.parts", txn_id.epoch, txn_id.position)),
                lease: new_lease.take(),
            })
            .path
            .clone();
        let mut file = OpenOptions::new()
            .create(true)
            .truncate(false)
            .read(true)
            .write(true)
            .open(&path)
            .map_err(|source| PartsError::SpillIo {
                action: "open",
                source,
            })?;
        let mut offset = file
            .seek(SeekFrom::End(0))
            .map_err(|source| PartsError::SpillIo {
                action: "seek",
                source,
            })?;

        for existing in received.values_mut() {
            if let StoredPart::InMemory(bytes) = &existing.stored {
                let len = append_bytes(&mut file, &mut offset, bytes)?;
                existing.stored = StoredPart::OnDisk {
                    offset: offset - u64::from(len),
                    len,
                };
            }
        }
        let part_offset = offset;
        let len = append_bytes(&mut file, &mut offset, &plans)?;
        *received_bytes = new_total;
        received.insert(
            index,
            ReceivedPart {
                first_task,
                stored: StoredPart::OnDisk {
                    offset: part_offset,
                    len,
                },
                chunk,
            },
        );
        Ok(())
    }

    /// Delete any spill file tracked for `txn_id`.
    pub(super) fn remove(&mut self, txn_id: TxnId) {
        if let Some(entry) = self.spilled_files.remove(&txn_id) {
            let _ = std::fs::remove_file(entry.path);
        }
    }

    fn remove_all(&mut self) {
        let files = std::mem::take(&mut self.spilled_files);
        for entry in files.into_values() {
            let _ = std::fs::remove_file(entry.path);
        }
        let _ = std::fs::remove_dir(&self.dir);
    }
}

fn parts_spill_quota_err(err: SpillError) -> PartsError {
    match err {
        SpillError::QuotaExceeded {
            tenant_id,
            used,
            requested,
            limit,
        } => PartsError::SpillQuotaExceeded {
            tenant_id,
            used,
            requested,
            limit,
        },
        other => PartsError::SpillFailed {
            detail: other.to_string(),
        },
    }
}

fn append_bytes(file: &mut File, offset: &mut u64, bytes: &[u8]) -> Result<u32, PartsError> {
    let len = u32::try_from(bytes.len()).map_err(|_| PartsError::SpillIo {
        action: "len_overflow",
        source: std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            "part payload exceeds u32::MAX",
        ),
    })?;
    file.write_all(bytes)
        .map_err(|source| PartsError::SpillIo {
            action: "write",
            source,
        })?;
    *offset = offset.saturating_add(u64::from(len));
    Ok(len)
}
