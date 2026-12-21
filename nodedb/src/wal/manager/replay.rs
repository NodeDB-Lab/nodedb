// SPDX-License-Identifier: BUSL-1.1

use nodedb_wal::WalRecord;
use tracing::info;

use super::core::WalManager;
use crate::types::Lsn;

impl WalManager {
    /// Validate each WAL segment for startup integrity.
    ///
    /// Returns `Err` if any non-empty segment contains no valid WAL records —
    /// a reliable signal that the segment was corrupted (wrong magic, truncated
    /// header, etc.) rather than simply rolled over empty. The newest segment
    /// passes when it holds only what a crash leaves behind: zeros, or a torn
    /// first record.
    ///
    /// This check is intentionally strict: a segment file with content that
    /// does not parse as WAL records is treated as fatal corruption, not as an
    /// empty WAL. The WAL replay path is lenient (stops at the first invalid
    /// record) — this method is the complementary hard check run at startup.
    ///
    /// A segment whose records are in a WAL format this build cannot read is
    /// reported as a version gap rather than as corruption. Its answer is to
    /// start the store with the build that wrote the segment, or to re-create
    /// the data directory; corruption calls for repair.
    pub fn validate_for_startup(&self) -> crate::Result<()> {
        let segments =
            nodedb_wal::segment::discover_segments(&self.wal_dir).map_err(crate::Error::Wal)?;

        for (idx, seg) in segments.iter().enumerate() {
            let file_len = std::fs::metadata(&seg.path).map(|m| m.len()).unwrap_or(0);

            if file_len == 0 {
                continue;
            }
            if file_len == nodedb_wal::preamble::PREAMBLE_SIZE as u64 {
                use std::io::Read as _;
                let mut bytes = [0u8; nodedb_wal::preamble::PREAMBLE_SIZE];
                let mut file = std::fs::File::open(&seg.path).map_err(|error| {
                    crate::Error::SegmentCorrupted {
                        detail: format!("read WAL preamble '{}': {error}", seg.path.display()),
                    }
                })?;
                file.read_exact(&mut bytes)
                    .map_err(|error| crate::Error::SegmentCorrupted {
                        detail: format!("read WAL preamble '{}': {error}", seg.path.display()),
                    })?;
                nodedb_wal::preamble::SegmentPreamble::from_bytes(
                    &bytes,
                    &nodedb_wal::preamble::WAL_PREAMBLE_MAGIC,
                )
                .map_err(crate::Error::Wal)?;
                continue;
            }

            let info = nodedb_wal::recovery::recover(&seg.path).map_err(|error| match error {
                nodedb_wal::error::WalError::SegmentFormatVersion {
                    path,
                    version,
                    supported,
                } => crate::Error::VersionCompat {
                    detail: version_gap_detail(&path, version, supported),
                },
                other => crate::Error::Wal(other),
            })?;

            if info.end_offset == 0 {
                // This check covers only segments without a preamble. A
                // segment that opens with one reports its end at the end of the
                // preamble, never at 0, even when no record follows it.
                //
                // A crash can leave the newest segment holding only zeros or a
                // torn first record, and the next boot resumes that file.
                // Refusing it would refuse every later boot too. Any other
                // content, or any older segment without a record, is
                // corruption: replay would skip whatever it held.
                if idx + 1 == segments.len()
                    && nodedb_wal::holds_only_crash_residue(&seg.path).map_err(crate::Error::Wal)?
                {
                    continue;
                }
                return Err(crate::Error::SegmentCorrupted {
                    detail: format!(
                        "WAL segment '{}' is non-empty ({file_len} bytes) but contains no valid \
                         WAL records — the segment appears to be corrupted",
                        seg.path.display()
                    ),
                });
            }
        }

        Ok(())
    }

    /// Drop every record named by a `WriteAborted` marker in the same stream.
    ///
    /// A forward write record is appended before the Data Plane decides whether
    /// to accept the write, so a refusal always arrives with the record already
    /// in the log. Every replay stream this manager hands out is filtered here,
    /// at its source, rather than re-checked inside each engine's replay arm:
    /// the predicate is the record header's LSN and nothing else, so a per-arm
    /// gate would be dozens of identical checks and the first one forgotten
    /// silently resurrects that engine's refused writes.
    ///
    /// Requires the whole stream in hand — the abort marker is always at a
    /// HIGHER LSN than the record it names, so a streaming filter could not see
    /// it in time. The paginated `replay_*_limit` readers below therefore
    /// cannot use this and gate at their own call site.
    fn without_aborted_writes(records: Vec<WalRecord>) -> crate::Result<Vec<WalRecord>> {
        let filters = nodedb_wal::extract_replay_filters(&records).map_err(crate::Error::Wal)?;
        if filters.aborted.is_empty() {
            return Ok(records);
        }
        let before = records.len();
        let kept = nodedb_wal::drop_aborted_records(records, &filters.aborted);
        info!(
            dropped = before - kept.len(),
            "WAL replay excluded records for writes the engine refused"
        );
        Ok(kept)
    }

    /// Record every time anchor in `records` and drop the anchors from the
    /// stream. Anchors are commit-time metadata, and no engine replays them.
    ///
    /// The paginated readers keep anchors in their pages: a page of only
    /// anchors otherwise reads as empty while `has_more` is set.
    fn without_time_anchors(&self, mut records: Vec<WalRecord>) -> crate::Result<Vec<WalRecord>> {
        self.time_anchors
            .absorb_replayed(&records)
            .map_err(crate::Error::Wal)?;
        records.retain(|record| {
            nodedb_wal::record::RecordType::from_raw(record.logical_record_type())
                != Some(nodedb_wal::record::RecordType::TimeAnchor)
        });
        Ok(records)
    }

    /// Anchor every record recovered at open that no persisted anchor covers.
    /// Boot calls this once after [`Self::replay`].
    pub fn anchor_recovered_tail(&self) {
        self.time_anchors
            .cover_recovered(self.recovered_through().as_u64());
    }

    /// Replay all committed records from the WAL.
    ///
    /// Payloads come back as plaintext: the manager's key ring is handed to the
    /// replay driver, which decrypts each record inside the WAL layer. Every
    /// record type is encrypted when a key is configured, so replaying without
    /// the ring would hand ciphertext to every engine's decoder.
    ///
    /// Records naming a refused write are excluded — see
    /// [`Self::without_aborted_writes`].
    pub fn replay(&self) -> crate::Result<Vec<WalRecord>> {
        let records = nodedb_wal::segmented::replay_all_segments(
            &self.wal_dir,
            self.encryption_ring.as_ref(),
        )
        .map_err(crate::Error::Wal)?;
        let records = self.without_time_anchors(records)?;
        let records = Self::without_aborted_writes(records)?;
        info!(records = records.len(), "WAL replay complete");
        Ok(records)
    }

    /// Replay every committed record from the WAL, refused writes included.
    ///
    /// For the change-position ledger only. A refused forward record still
    /// names the write's origin: the write journals its rows as group parts
    /// and an abort marker, and every event rebuilt from those parts names
    /// the origin LSN. The ledger must position that LSN, so it reads the
    /// forward record the filtered [`Self::replay`] drops.
    pub fn replay_with_refused(&self) -> crate::Result<Vec<WalRecord>> {
        let records = nodedb_wal::segmented::replay_all_segments(
            &self.wal_dir,
            self.encryption_ring.as_ref(),
        )
        .map_err(crate::Error::Wal)?;
        self.without_time_anchors(records)
    }

    /// Replay committed records from the WAL starting at `from_lsn`.
    ///
    /// A `from_lsn` below the earliest LSN the WAL still retains fails with
    /// [`nodedb_wal::WalError::ReplayBelowRetainedFloor`] rather than returning
    /// the shorter suffix that survived truncation. A caller recovering from a
    /// persisted position must treat that as unrecoverable: the records it is
    /// asking for are gone, and a short answer is indistinguishable from a
    /// complete one. The same applies to [`Self::replay_mmap_from`],
    /// [`Self::replay_from_limit`], and [`Self::replay_mmap_from_limit`].
    pub fn replay_from(&self, from_lsn: Lsn) -> crate::Result<Vec<WalRecord>> {
        let records = {
            let wal = self.wal.lock().unwrap_or_else(|p| p.into_inner());
            wal.replay_from(from_lsn.as_u64())
                .map_err(crate::Error::Wal)?
        };
        let records = self.without_time_anchors(records)?;
        Self::without_aborted_writes(records)
    }

    /// Replay WAL records from `from_lsn` using mmap (tier-2 catchup).
    pub fn replay_mmap_from(&self, from_lsn: Lsn) -> crate::Result<Vec<WalRecord>> {
        let records = nodedb_wal::mmap_reader::replay_segments_mmap(
            self.wal_dir(),
            from_lsn.as_u64(),
            self.encryption_ring.as_ref(),
        )
        .map_err(crate::Error::Wal)?;
        let records = self.without_time_anchors(records)?;
        Self::without_aborted_writes(records)
    }

    /// Paginated mmap replay: reads at most `max_records` from `from_lsn`.
    ///
    /// **Note:** Uses mmap, which cannot see data written via O_DIRECT to the
    /// active segment. Use `replay_from_limit` for the catch-up task instead.
    pub fn replay_mmap_from_limit(
        &self,
        from_lsn: Lsn,
        max_records: usize,
    ) -> crate::Result<(Vec<WalRecord>, bool)> {
        nodedb_wal::mmap_reader::replay_segments_mmap_limit(
            self.wal_dir(),
            from_lsn.as_u64(),
            max_records,
            self.encryption_ring.as_ref(),
        )
        .map_err(crate::Error::Wal)
    }

    /// Paginated sequential replay: reads at most `max_records` from `from_lsn`.
    ///
    /// Unlike [`Self::replay`] / [`Self::replay_from`], the page is NOT filtered
    /// for refused writes: a page can end between a forward record and the
    /// abort marker that names it, so the filter has to run where the caller
    /// decides what to do with the page.
    pub fn replay_from_limit(
        &self,
        from_lsn: Lsn,
        max_records: usize,
    ) -> crate::Result<(Vec<WalRecord>, bool)> {
        nodedb_wal::segmented::replay_from_limit_dir(
            self.wal_dir(),
            from_lsn.as_u64(),
            max_records,
            self.encryption_ring.as_ref(),
        )
        .map_err(crate::Error::Wal)
    }
}

/// The operator-facing text for a store whose records are in a WAL format this
/// build cannot read.
///
/// One text, because the same store is refused from two places: the open fails
/// on the newest segment, and startup validation finds the gap in any segment
/// behind it. It names the segment, both versions, and the actions that exist.
/// No WAL format migration tool exists, so naming one would send an operator
/// looking for something they cannot find.
pub(crate) fn version_gap_detail(path: &str, version: u16, supported: u16) -> String {
    format!(
        "WAL segment '{path}' holds records in WAL format version {version}; this build reads \
         version {supported}. Start the store with the build that wrote that segment, or re-create \
         the data directory and load the data again"
    )
}

#[cfg(test)]
#[path = "replay_tests.rs"]
mod tests;
