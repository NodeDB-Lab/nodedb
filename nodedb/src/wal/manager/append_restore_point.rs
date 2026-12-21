// SPDX-License-Identifier: BUSL-1.1

use nodedb_wal::record::{RecordType, RestorePointPayload};

use super::appender::WalAppender;
use super::core::WalManager;
use crate::types::{DatabaseId, Lsn, TenantId, VShardId};

impl WalAppender<'_> {
    /// Append one group's place at a cluster restore point. The record
    /// carries the point's HLC as its commit HLC: a restore to an earlier
    /// point drops it with every other write after that point.
    pub fn append_restore_point(&self, point: &RestorePointPayload) -> crate::Result<Lsn> {
        self.with_commit_hlc(point.hlc).append_record(
            RecordType::RestorePoint,
            TenantId::new(0),
            VShardId::new(0),
            DatabaseId::DEFAULT,
            &point.to_bytes(),
        )
    }
}

impl WalManager {
    /// Seal the active segment, so the archiver uploads every record
    /// appended so far: a restore point is usable once its records are
    /// archived.
    pub fn seal_active_segment(&self) -> crate::Result<()> {
        let mut wal = self.wal.lock().unwrap_or_else(|p| p.into_inner());
        wal.seal_active_segment()
            .map_err(|e| self.map_wal_write_error(e))
    }
}

#[cfg(test)]
#[path = "append_restore_point_tests.rs"]
mod tests;
