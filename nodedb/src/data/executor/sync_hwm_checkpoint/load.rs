// SPDX-License-Identifier: BUSL-1.1

//! The sync idempotency-gate checkpoint load path: decode the published state
//! file whole and install both gate maps before WAL replay merges on top.

use tracing::info;

use super::format::{SYNC_HWM_CKPT_FORMAT_VERSION, SyncHwmCheckpointFile};
use super::paths::{sync_hwm_ckpt_dir, sync_hwm_ckpt_state_path};
use crate::data::executor::checkpoint_decode_error::{CheckpointDecodeError, checkpoint_exists};
use crate::data::executor::core_loop::CoreLoop;
use crate::types::Lsn;

impl CoreLoop {
    /// Load the sync gate from disk on startup, BEFORE WAL replay.
    ///
    /// Reads this core's own checkpoint directory only
    /// (`{data_dir}/sync-hwm-ckpt/core-{core_id}/`) — the gate maps are per-core
    /// state and were never shared.
    ///
    /// Replay then MERGES the `SyncSeqAdvance` records above this state into the
    /// restored maps with the same max-wins rule that built them, so no floor is
    /// needed: a record already folded in re-folds to the same value. The maps
    /// this installs are exactly what a truncated WAL can no longer rebuild.
    pub fn load_sync_hwm_checkpoint(&mut self) -> crate::Result<()> {
        let ckpt_dir = sync_hwm_ckpt_dir(&self.data_dir, self.core_id);
        let path = sync_hwm_ckpt_state_path(&ckpt_dir);
        if !checkpoint_exists(&path)? {
            return Ok(());
        }

        // A present-but-corrupt checkpoint is fail-stop, not skip-and-replay:
        // the WAL below this generation's durable LSN may already be gone, so
        // silently restoring nothing here would boot with a gate this build
        // can never recover.
        let bytes = nodedb_wal::segment::read_checkpoint_framed(&path).map_err(|source| {
            CheckpointDecodeError::ReadFile {
                path: path.clone(),
                source,
            }
        })?;
        let file = zerompk::from_msgpack::<SyncHwmCheckpointFile>(&bytes).map_err(|source| {
            CheckpointDecodeError::MsgpackDecode {
                path: path.clone(),
                source,
            }
        })?;
        if file.format_version != SYNC_HWM_CKPT_FORMAT_VERSION {
            return Err(CheckpointDecodeError::FormatVersion {
                path: path.clone(),
                found: file.format_version,
                expected: SYNC_HWM_CKPT_FORMAT_VERSION,
            }
            .into());
        }

        let streams = file.hwm.len();
        let producers = file.epoch_floor.len();
        for (producer_id, stream_id, seq) in file.hwm {
            self.sync_hwm.insert((producer_id, stream_id), seq);
        }
        for (producer_id, epoch) in file.epoch_floor {
            self.producer_epoch_floor.insert(producer_id, epoch);
        }
        self.floors.sync_hwm_durable_lsn = Lsn::new(file.durable_through_lsn);

        info!(
            core = self.core_id,
            streams,
            producers,
            durable_through_lsn = file.durable_through_lsn,
            "sync HWM checkpoint restored"
        );
        Ok(())
    }
}

#[cfg(test)]
#[path = "load_tests.rs"]
mod tests;
