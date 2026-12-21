// SPDX-License-Identifier: BUSL-1.1

//! The system-time ordinal an array write stamps on its tile versions.
//!
//! Every array tile version is keyed by `(hilbert_prefix, ordinal)`. The
//! ordinal comes from the clock documents, edges and timeseries batches stamp
//! from, so one system-time cut splits array versions as it splits every
//! other engine's.
//!
//! The base ordinal is the Calvin transaction's, else the one the write's
//! WAL record carries (`ApplyScope::replicated_ordinal`): the replicated
//! entry's leader assigned it, or the local append reserved it, and replay
//! reads it from the record header. A Calvin epoch apply with neither
//! takes the last ordinal of the epoch's millisecond, which every replica
//! derives alike. Any other apply
//! takes a fresh ordinal of the shared clock, above every cut the clock
//! folded in. The base is raised one above the newest version the array
//! holds under the write's placement vShard when that version sits at or
//! above it, so a new version always sorts after every version of its cell.
//! A cell's versions all sit under its placement, and one placement's writes
//! apply in the same order on every replica, so every replica raises alike.
//! The stamp folds into the shared clock.
//!
//! The cells a RESTORE re-issued (`crate::wal::ArrayRestoreRedo`) carry the
//! backed-up stamp of every version, and the stamp of every version the
//! resolve set again. The install keeps each carried stamp, so an `AS OF`
//! read after the restore sees what it saw before the backup, and every
//! replica and replay installs the same versions. The highest carried stamp
//! folds into the shared clock.

use nodedb_array::types::ArrayId;

use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::core_loop::bitemporal_time::raised_above;
use crate::engine::array::wal::{ArrayDeleteCell, ArrayPutCell};

impl CoreLoop {
    /// The system-time ordinal one write to `array_id` placed on `placement`
    /// stamps on every cell it lands (see the module doc).
    ///
    /// `Err` when the array is not open on this core.
    pub(in crate::data::executor) fn array_version_ordinal(
        &self,
        array_id: &ArrayId,
        placement: u32,
    ) -> crate::Result<i64> {
        let newest = self
            .array_engine
            .store(array_id)?
            .newest_version_stamp_at(placement);
        let base = match (
            self.apply_scope.calvin_txn_ordinal,
            self.apply_scope.replicated_ordinal,
            self.epoch_system_ms,
        ) {
            (Some(ordinal), _, _) | (None, Some(ordinal), _) => ordinal,
            (None, None, Some(epoch_ms)) => nodedb_types::ms_to_ordinal_upper(epoch_ms),
            (None, None, None) => self.hlc.next_ordinal(),
        };
        let ordinal = raised_above(base, newest);
        self.observe_bitemporal_ordinal(ordinal);
        Ok(ordinal)
    }

    /// Fold the newest version `array_id` holds into the shared clock, so a
    /// cut taken after the array opens covers every stored version. Called
    /// once a store opens. An array not open folds nothing.
    pub(in crate::data::executor) fn fold_array_versions(&self, array_id: &ArrayId) {
        if let Some(newest) = self
            .array_engine
            .store(array_id)
            .ok()
            .and_then(|store| store.newest_version_stamp())
        {
            self.observe_bitemporal_ordinal(newest);
        }
    }

    /// Fold the highest stamp of restored `puts` and `deletes` into the
    /// shared clock, so a later write stamps above every restored version.
    /// Each restored version keeps its carried stamp (see the module doc).
    pub(in crate::data::executor) fn fold_restored_array_stamps(
        &self,
        puts: &[ArrayPutCell],
        deletes: &[ArrayDeleteCell],
    ) {
        let highest = puts
            .iter()
            .map(|cell| cell.system_from_ms)
            .chain(deletes.iter().map(|cell| cell.system_from_ms))
            .max();
        if let Some(highest) = highest {
            self.observe_bitemporal_ordinal(highest);
        }
    }

    /// Stamp every put cell of a write placed on `placement` with this
    /// write's ordinal. Returns the ordinal.
    pub(in crate::data::executor) fn stamp_array_puts(
        &self,
        array_id: &ArrayId,
        placement: u32,
        cells: &mut [ArrayPutCell],
    ) -> crate::Result<i64> {
        let ordinal = self.array_version_ordinal(array_id, placement)?;
        for cell in cells {
            cell.system_from_ms = ordinal;
        }
        Ok(ordinal)
    }

    /// Stamp every tombstone or erasure of a write placed on `placement`
    /// with this write's ordinal. Returns the ordinal.
    pub(in crate::data::executor) fn stamp_array_deletes(
        &self,
        array_id: &ArrayId,
        placement: u32,
        cells: &mut [ArrayDeleteCell],
    ) -> crate::Result<i64> {
        let ordinal = self.array_version_ordinal(array_id, placement)?;
        for cell in cells {
            cell.system_from_ms = ordinal;
        }
        Ok(ordinal)
    }
}

#[cfg(test)]
#[path = "version_stamp_tests.rs"]
mod tests;
