// SPDX-License-Identifier: BUSL-1.1

use tracing::info;

use super::core::WalManager;
use crate::types::Lsn;

/// Snapshot of active WAL truncation floor holds and retained tail size.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct WalFloorStats {
    /// Number of active floor holds (guarded holds plus checkpoint holds).
    pub hold_count: usize,
    /// Lowest LSN pinned by any active floor hold, or `0` when none is held.
    pub lowest_lsn: u64,
    /// LSN span from `lowest_lsn` to `next_lsn` (`0` when no hold is active).
    pub lag_lsns: u64,
    /// Total size in bytes of WAL segments containing LSNs at or above `lowest_lsn` (`0` when no hold is active).
    pub retained_bytes: u64,
}

impl WalManager {
    /// Truncate old WAL segments that are fully below the checkpoint LSN.
    ///
    /// Deletes sealed segment files whose records are all below `checkpoint_lsn`.
    /// The active segment is never deleted. Safe to call only after a checkpoint
    /// has been confirmed — all engines have flushed their dirty pages.
    pub fn truncate_before(
        &self,
        checkpoint_lsn: Lsn,
    ) -> crate::Result<nodedb_wal::segment::TruncateResult> {
        // A held floor keeps every record a holder reads back at boot.
        let bound = self.floor_holds.clamp(checkpoint_lsn);
        if bound < checkpoint_lsn {
            tracing::debug!(
                checkpoint_lsn = checkpoint_lsn.as_u64(),
                held_lsn = bound.as_u64(),
                "WAL truncation held below the checkpoint"
            );
        }
        let wal = self.wal.lock().unwrap_or_else(|p| p.into_inner());
        let result = wal
            .truncate_before(bound.as_u64())
            .map_err(crate::Error::Wal)?;

        if result.segments_deleted > 0 {
            info!(
                checkpoint_lsn = checkpoint_lsn.as_u64(),
                segments_deleted = result.segments_deleted,
                bytes_reclaimed = result.bytes_reclaimed,
                "WAL truncated"
            );
        }

        Ok(result)
    }

    /// Flush all buffered records to disk (group commit / fsync).
    pub fn sync(&self) -> crate::Result<()> {
        let mut wal = self.wal.lock().unwrap_or_else(|p| p.into_inner());
        wal.sync().map_err(|e| self.map_wal_write_error(e))
    }

    /// Next LSN that will be assigned.
    pub fn next_lsn(&self) -> Lsn {
        let wal = self.wal.lock().unwrap_or_else(|p| p.into_inner());
        Lsn::new(wal.next_lsn())
    }

    /// The largest payload one record takes. Every splitter sizes its
    /// records to it.
    pub fn max_payload(&self) -> usize {
        let wal = self.wal.lock().unwrap_or_else(|p| p.into_inner());
        wal.max_payload()
    }

    /// Total WAL size on disk across all segments.
    pub fn total_size_bytes(&self) -> crate::Result<u64> {
        let wal = self.wal.lock().unwrap_or_else(|p| p.into_inner());
        wal.total_size_bytes().map_err(crate::Error::Wal)
    }

    /// List all WAL segment metadata (for monitoring).
    pub fn list_segments(&self) -> crate::Result<Vec<nodedb_wal::segment::SegmentMeta>> {
        let wal = self.wal.lock().unwrap_or_else(|p| p.into_inner());
        wal.list_segments().map_err(crate::Error::Wal)
    }

    /// Every segment on disk plus the writer's active `first_lsn`, read under
    /// one lock. A segment below the active `first_lsn` was sealed (fsynced)
    /// by the roll that installed the active writer, and its file handle is
    /// closed.
    pub fn segments_with_active(
        &self,
    ) -> crate::Result<(Vec<nodedb_wal::segment::SegmentMeta>, u64)> {
        let wal = self.wal.lock().unwrap_or_else(|p| p.into_inner());
        let segments = wal.list_segments().map_err(crate::Error::Wal)?;
        Ok((segments, wal.active_segment_first_lsn()))
    }

    /// Active WAL floor holds, LSN lag, and bytes of segments retained by the floor.
    pub fn wal_floor_stats(&self) -> WalFloorStats {
        let Some(lowest) = self.floor_holds.lowest() else {
            return WalFloorStats::default();
        };
        let hold_count = self.floor_holds.active_count().max(1);
        let lowest_lsn = lowest.as_u64();
        let wal = self.wal.lock().unwrap_or_else(|p| p.into_inner());
        let lag_lsns = wal.next_lsn().saturating_sub(lowest_lsn);
        let segments = wal.list_segments().unwrap_or_default();
        let retained_bytes = segments
            .iter()
            .enumerate()
            .filter(|(i, _)| {
                segments.get(i + 1).map_or(u64::MAX, |next| next.first_lsn) > lowest_lsn
            })
            .map(|(_, seg)| seg.file_size)
            .sum();
        WalFloorStats {
            hold_count,
            lowest_lsn,
            lag_lsns,
            retained_bytes,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::{DatabaseId, TenantId, VShardId};
    use crate::wal::manager::NO_APPLY_KEY;

    #[test]
    fn next_lsn_continues_after_reopen() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("wal_dir");

        {
            let wal = WalManager::open_for_testing(&path).unwrap();
            wal.appender(NO_APPLY_KEY)
                .with_event_source(crate::event::EventSource::User)
                .append_put(
                    TenantId::new(1),
                    VShardId::new(0),
                    DatabaseId::DEFAULT,
                    b"a",
                )
                .unwrap();
            wal.appender(NO_APPLY_KEY)
                .with_event_source(crate::event::EventSource::User)
                .append_put(
                    TenantId::new(1),
                    VShardId::new(0),
                    DatabaseId::DEFAULT,
                    b"b",
                )
                .unwrap();
            wal.sync().unwrap();
        }

        // The sync's time anchor took LSN 3.
        let wal = WalManager::open_for_testing(&path).unwrap();
        assert_eq!(wal.next_lsn(), Lsn::new(4));

        let lsn = wal
            .appender(NO_APPLY_KEY)
            .with_event_source(crate::event::EventSource::User)
            .append_put(
                TenantId::new(1),
                VShardId::new(0),
                DatabaseId::DEFAULT,
                b"c",
            )
            .unwrap();
        assert_eq!(lsn, Lsn::new(4));
    }

    #[test]
    fn truncate_reclaims_space() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("wal_dir");

        let wal = WalManager::open_for_testing(&path).unwrap();

        let t = TenantId::new(1);
        let v = VShardId::new(0);
        let db = DatabaseId::DEFAULT;

        for i in 0..10u32 {
            wal.appender(NO_APPLY_KEY)
                .with_event_source(crate::event::EventSource::User)
                .append_put(t, v, db, format!("val-{i}").as_bytes())
                .unwrap();
        }
        wal.sync().unwrap();

        let result = wal.truncate_before(Lsn::new(5)).unwrap();
        assert_eq!(result.segments_deleted, 0);

        let records = wal.replay().unwrap();
        assert_eq!(records.len(), 10);
    }

    #[test]
    fn total_size_and_list_segments() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("wal_dir");

        let wal = WalManager::open_for_testing(&path).unwrap();
        wal.appender(NO_APPLY_KEY)
            .with_event_source(crate::event::EventSource::User)
            .append_put(
                TenantId::new(1),
                VShardId::new(0),
                DatabaseId::DEFAULT,
                b"data",
            )
            .unwrap();
        wal.sync().unwrap();

        let size = wal.total_size_bytes().unwrap();
        assert!(size > 0);

        let segments = wal.list_segments().unwrap();
        assert_eq!(segments.len(), 1);
    }

    #[cfg(feature = "failpoints")]
    #[test]
    fn sync_out_of_space_flips_wal_read_only() {
        let dir = tempfile::tempdir().unwrap();
        let wal = WalManager::open_for_testing(&dir.path().join("wal_dir")).unwrap();
        wal.appender(NO_APPLY_KEY)
            .with_event_source(crate::event::EventSource::User)
            .append_put(
                TenantId::new(1),
                VShardId::new(0),
                DatabaseId::DEFAULT,
                b"data",
            )
            .unwrap();

        let _fail = crate::fail_point::FailGuard::fail("wal::flush_out_of_space", "device full");
        let err = wal.sync().expect_err("sync must surface OutOfSpace");
        assert!(matches!(
            err,
            crate::Error::Wal(nodedb_wal::WalError::OutOfSpace { .. })
        ));
        assert!(wal.is_read_only());
    }

    #[test]
    fn wal_floor_stats_tracks_holds_and_retained_bytes() {
        let dir = tempfile::tempdir().unwrap();
        let wal = WalManager::open_for_testing(&dir.path().join("wal_dir")).unwrap();
        let t = TenantId::new(1);
        let v = VShardId::new(0);
        let db = DatabaseId::DEFAULT;

        for i in 0..4u32 {
            wal.appender(NO_APPLY_KEY)
                .with_event_source(crate::event::EventSource::User)
                .append_put(t, v, db, format!("val-{i}").as_bytes())
                .unwrap();
        }
        wal.sync().unwrap();

        assert_eq!(wal.wal_floor_stats(), WalFloorStats::default());

        let hold = wal.floor_holds().hold(Lsn::new(1));
        let stats = wal.wal_floor_stats();
        assert_eq!(stats.hold_count, 1);
        assert_eq!(stats.lowest_lsn, 1);
        assert_eq!(stats.lag_lsns, wal.next_lsn().as_u64() - 1);
        assert_eq!(stats.retained_bytes, wal.total_size_bytes().unwrap());
        assert!(stats.retained_bytes > 0);

        drop(hold);
        assert_eq!(wal.wal_floor_stats(), WalFloorStats::default());
    }
}
