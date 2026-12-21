// SPDX-License-Identifier: BUSL-1.1

//! Calvin scheduler WAL recovery.
//!
//! Provides [`recover_all_applied`], which scans the WAL for
//! `RecordType::TransactionRedo` records carrying a `calvin_stamp`. A
//! committed Calvin slice installs from a stamped redo entry, and its WAL
//! record is the slice's applied marker. The scan returns, per vShard, the
//! applied `(epoch, position)` pairs together with a fully-applied
//! watermark.
//!
//! Boot runs [`recover_all_applied`] once, before the data-group apply loop
//! starts: one WAL pass yields every vShard's applied state, merged with the
//! state the last checkpoint saved. It fills the node's applied ledgers (see
//! [`super::applied_ledger::CalvinAppliedLedgers`]), and each scheduler seeds
//! its exactly-once applied gate (see [`super::applied_gate::AppliedGate`])
//! from its vShard's ledger.
//!
//! Each stamp is per `(epoch, position, vShard)` — one per
//! independent transaction position — so the scan preserves `position` rather
//! than collapsing an epoch to a single "applied" bit. Collapsing to the max
//! epoch will mark a whole epoch applied on the strength of its first committed
//! position and, on restart, skip every other position of that epoch: a lost /
//! torn transaction.
//!
//! The returned watermark is deliberately conservative: at recovery the
//! per-epoch expected position counts are not yet known (they arrive with the
//! sequencer's re-fan-out), so nothing can be *proven* fully applied and the
//! watermark stays at [`NOT_YET_APPLIED_EPOCH`]. Every marker rides in the tail,
//! where the applied-gate skip is exact; the watermark then advances as the
//! re-fan-out supplies the counts. `max_applied_epoch` is the highest epoch with
//! any marker — the rebuild-target cursor, independent of the exact gate.

use std::collections::{BTreeMap, BTreeSet};

use nodedb_wal::WalRecord;
use nodedb_wal::record::RecordType;
use tracing::warn;

use crate::wal::manager::WalManager;
use crate::wal::{CalvinStamp, RedoRecord};

/// Sentinel used when no Calvin epoch has ever been fully applied / no marker
/// exists for this vShard.
pub const NOT_YET_APPLIED_EPOCH: u64 = u64::MAX;

/// Result of scanning the WAL for a vShard's stamped redo records.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AppliedRecovery {
    /// Fully-applied watermark `W` to seed the applied gate. Conservative at
    /// recovery: [`NOT_YET_APPLIED_EPOCH`] unless proven otherwise (it isn't,
    /// without the per-epoch expected counts), so the tail carries every marker.
    pub fully_applied_epoch: u64,
    /// Applied `(epoch, position)` pairs found for this vShard.
    pub applied_tail: BTreeSet<(u64, u32)>,
    /// Highest epoch with any marker for this vShard, or
    /// [`NOT_YET_APPLIED_EPOCH`] if none. Used as the rebuild-target cursor.
    pub max_applied_epoch: u64,
}

impl AppliedRecovery {
    /// The state of a vShard with no applied marker. The watermark stays
    /// conservative: the applied gate advances it once the re-fan-out
    /// supplies the per-epoch expected counts.
    fn empty() -> Self {
        Self {
            fully_applied_epoch: NOT_YET_APPLIED_EPOCH,
            applied_tail: BTreeSet::new(),
            max_applied_epoch: NOT_YET_APPLIED_EPOCH,
        }
    }

    /// Record one applied `(epoch, position)`.
    fn note(&mut self, epoch: u64, position: u32) {
        self.applied_tail.insert((epoch, position));
        if self.max_applied_epoch == NOT_YET_APPLIED_EPOCH || epoch > self.max_applied_epoch {
            self.max_applied_epoch = epoch;
        }
    }
}

/// Every ledger's applied state after a restart.
#[derive(Debug, Default)]
pub struct RecoveredApplied {
    /// This cluster's positions, per vShard.
    pub by_vshard: BTreeMap<u32, AppliedRecovery>,
    /// Mirrored positions, per `(mirror database, vShard)`. They carry their
    /// source's numbers, so they stay apart from this cluster's.
    pub by_mirror: BTreeMap<(u64, u32), AppliedRecovery>,
}

impl RecoveredApplied {
    /// Record the position `stamp` names in its ledger's state.
    fn note(&mut self, stamp: &CalvinStamp) {
        let scan = match stamp.mirror_database {
            None => self
                .by_vshard
                .entry(stamp.vshard_id)
                .or_insert_with(AppliedRecovery::empty),
            Some(database) => self
                .by_mirror
                .entry((database, stamp.vshard_id))
                .or_insert_with(AppliedRecovery::empty),
        };
        scan.note(stamp.epoch, stamp.position);
    }
}

/// Every ledger's applied `(epoch, position)` markers in one pass over the
/// WAL. `group_of` names a vShard's data group: a snapshot install of the
/// group drops the vShard's markers before it. The install replaced the
/// vShard's storage, and the applied state it brought replaced this node's
/// in the catalog.
///
/// A vShard with no stamped redo record is absent from the result.
///
/// Records that fail to decode are logged and skipped — a corrupt record does
/// not abort the scan.
fn scan_all(
    wal: &WalManager,
    group_of: &dyn Fn(u32) -> Option<u64>,
) -> crate::Result<RecoveredApplied> {
    let records = wal.replay()?;
    let mut scans = RecoveredApplied::default();

    for record in &records {
        match record_type_of(record) {
            Some(RecordType::SnapshotInstalled) => {
                let Some(installed) = <[u8; 8]>::try_from(record.payload.as_slice())
                    .ok()
                    .map(u64::from_le_bytes)
                else {
                    continue;
                };
                for (vshard_id, scan) in &mut scans.by_vshard {
                    if group_of(*vshard_id) == Some(installed) {
                        *scan = AppliedRecovery::empty();
                    }
                }
                for ((_, vshard_id), scan) in &mut scans.by_mirror {
                    if group_of(*vshard_id) == Some(installed) {
                        *scan = AppliedRecovery::empty();
                    }
                }
            }
            Some(RecordType::TransactionRedo) => match RedoRecord::from_bytes(&record.payload) {
                Ok(redo) => {
                    if let Some(stamp) = redo.calvin_stamp {
                        scans.note(&stamp);
                    }
                }
                Err(e) => {
                    warn!(
                        lsn = record.header.lsn,
                        error = %e,
                        "calvin recovery: failed to decode TransactionRedo payload; skipping"
                    );
                }
            },
            _ => continue,
        }
    }
    Ok(scans)
}

/// Every vShard's applied state after a restart, in one pass over the WAL:
/// the state the last checkpoint saved in `catalog`, together with the
/// markers the WAL still holds. A vShard absent from the result has no
/// Calvin history on this node.
///
/// A checkpoint deletes WAL segments that hold applied markers, while the
/// sequencer log keeps delivering their entries after a restart. Without the
/// saved state the scheduler will take an applied transaction for a new
/// one: its local stage refuses the rows it already wrote, the scheduler
/// halts, and the transaction's completion ack never settles.
///
/// `group_of` names the data group of a vShard, when known: the markers
/// before the group's last snapshot install no longer hold.
pub fn recover_all_applied(
    wal: &WalManager,
    catalog: &crate::control::security::catalog::SystemCatalog,
    group_of: &dyn Fn(u32) -> Option<u64>,
) -> crate::Result<RecoveredApplied> {
    let mut recovered = scan_all(wal, group_of)?;
    for saved in catalog.load_all_calvin_applied()? {
        match saved.mirror_database {
            None => {
                let from_wal = recovered
                    .by_vshard
                    .remove(&saved.vshard_id)
                    .unwrap_or_else(AppliedRecovery::empty);
                recovered.by_vshard.insert(
                    saved.vshard_id,
                    merge_saved(from_wal, saved.fully_applied_epoch, saved.tail),
                );
            }
            Some(database) => {
                let key = (database, saved.vshard_id);
                let from_wal = recovered
                    .by_mirror
                    .remove(&key)
                    .unwrap_or_else(AppliedRecovery::empty);
                recovered.by_mirror.insert(
                    key,
                    merge_saved(from_wal, saved.fully_applied_epoch, saved.tail),
                );
            }
        }
    }
    Ok(recovered)
}

/// Fold a saved `(fully_applied_epoch, tail)` into a WAL scan's result.
fn merge_saved(
    from_wal: AppliedRecovery,
    fully_applied_epoch: u64,
    saved_tail: BTreeSet<(u64, u32)>,
) -> AppliedRecovery {
    let above_watermark =
        |epoch: u64| fully_applied_epoch == NOT_YET_APPLIED_EPOCH || epoch > fully_applied_epoch;
    let applied_tail: BTreeSet<(u64, u32)> = from_wal
        .applied_tail
        .into_iter()
        .chain(saved_tail)
        .filter(|(epoch, _)| above_watermark(*epoch))
        .collect();
    let mut max_applied_epoch = from_wal.max_applied_epoch;
    let candidates = applied_tail
        .iter()
        .map(|(epoch, _)| *epoch)
        .chain((fully_applied_epoch != NOT_YET_APPLIED_EPOCH).then_some(fully_applied_epoch));
    for epoch in candidates {
        if max_applied_epoch == NOT_YET_APPLIED_EPOCH || epoch > max_applied_epoch {
            max_applied_epoch = epoch;
        }
    }
    AppliedRecovery {
        fully_applied_epoch,
        applied_tail,
        max_applied_epoch,
    }
}

/// Decode a WAL record's logical [`RecordType`], stripping the encryption
/// flag (bit 31) before comparing.
fn record_type_of(record: &WalRecord) -> Option<RecordType> {
    let raw_type = record.header.record_type & !nodedb_wal::record::ENCRYPTED_FLAG;
    RecordType::from_raw(raw_type)
}

#[cfg(test)]
#[path = "recovery_tests.rs"]
mod tests;
