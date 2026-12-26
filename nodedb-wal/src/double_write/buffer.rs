// SPDX-License-Identifier: Apache-2.0

//! The double-write buffer file and its write path.

use std::fs::{File, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};

#[cfg(target_os = "linux")]
use std::os::unix::fs::OpenOptionsExt as _;

use crate::align::{AlignedBuf, DEFAULT_ALIGNMENT, is_aligned};
use crate::error::{Result, WalError};
use crate::record::{HEADER_SIZE, WalRecord};

use super::layout::{
    DWB_CAPACITY, DWB_HEADER_FIELDS, DWB_HEADER_STRIDE, DWB_MAGIC, DWB_SLOT_RECORD_MAX,
    DWB_SLOT_STRIDE, SlotPrefix, slot_offset,
};
use super::metrics;
use super::mode::DwbMode;
use super::raw_io::{
    full_capacity_slice, full_capacity_slice_mut, pread_exact, pwrite_all, zero_tail,
};
use super::staging::StagedRing;
use super::status::{DwbMirror, DwbSkipReason};

/// Double-write buffer file.
pub struct DoubleWriteBuffer {
    pub(super) file: File,
    path: PathBuf,
    pub(super) mode: DwbMode,
    /// Current write position (circular, wraps at DWB_CAPACITY).
    write_pos: u32,
    /// Number of valid records in the buffer.
    count: u32,
    /// Sequence number the next slot write will carry. Resolved lazily on the
    /// first write so that read-only openers (recovery) never pay for the
    /// ring scan it needs.
    next_seq: Option<u64>,
    /// Whether there are deferred writes that haven't been fsynced.
    pub(super) dirty: bool,
    /// Slot images staged since the last flush. Allocated on the first
    /// staged record.
    stage: Option<StagedRing>,
    /// Slots written to disk by this buffer since it was opened.
    slots_written: u64,
    /// Aligned header block (Direct mode only). Written on `flush()`.
    header_buf: Option<AlignedBuf>,
}

impl std::fmt::Debug for DoubleWriteBuffer {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DoubleWriteBuffer")
            .field("path", &self.path)
            .field("mode", &self.mode)
            .field("write_pos", &self.write_pos)
            .field("count", &self.count)
            .finish()
    }
}

impl DoubleWriteBuffer {
    /// Open or create the double-write buffer file in the requested I/O mode.
    ///
    /// Callers that want the DWB disabled must not call this at all;
    /// `DwbMode::Off` returns [`WalError::DwbOffNotOpenable`].
    pub fn open(path: &Path, mode: DwbMode) -> Result<Self> {
        if mode == DwbMode::Off {
            return Err(WalError::DwbOffNotOpenable);
        }

        let mut opts = OpenOptions::new();
        opts.read(true).write(true).create(true).truncate(false);
        #[cfg(target_os = "linux")]
        if mode == DwbMode::Direct {
            opts.custom_flags(libc::O_DIRECT);
        }

        let file = opts.open(path).map_err(|e| {
            tracing::warn!(path = %path.display(), error = %e, mode = ?mode, "failed to open double-write buffer");
            WalError::Io(e)
        })?;
        Self::from_file(file, path, mode)
    }

    /// Wrap an open buffer file in `mode` and read its header.
    pub(super) fn from_file(file: File, path: &Path, mode: DwbMode) -> Result<Self> {
        let header_buf = if mode == DwbMode::Direct {
            Some(AlignedBuf::new(DWB_HEADER_STRIDE, DEFAULT_ALIGNMENT)?)
        } else {
            None
        };

        let mut dwb = Self {
            file,
            path: path.to_path_buf(),
            mode,
            write_pos: 0,
            count: 0,
            next_seq: None,
            dirty: false,
            stage: None,
            slots_written: 0,
            header_buf,
        };

        // Try to read existing header (first DWB_HEADER_FIELDS bytes of block 0).
        let file_len = dwb.file.metadata().map_err(WalError::Io)?.len();
        if file_len >= DWB_HEADER_STRIDE as u64 {
            let header = match dwb.mode {
                DwbMode::Off => return Err(WalError::DwbOffNotOpenable),
                DwbMode::Buffered => {
                    let mut block = [0u8; DWB_HEADER_STRIDE];
                    dwb.file.seek(SeekFrom::Start(0)).map_err(WalError::Io)?;
                    dwb.file.read_exact(&mut block).map_err(WalError::Io)?;
                    parse_header(&block)
                }
                DwbMode::Direct => {
                    let Some(buf) = dwb.header_buf.as_mut() else {
                        return Err(WalError::AlignmentViolation {
                            context: "DWB Direct mode without an aligned header buffer",
                            required: DWB_HEADER_STRIDE,
                            actual: 0,
                        });
                    };
                    let slice = full_capacity_slice_mut(buf);
                    debug_assert_eq!(slice.len(), DWB_HEADER_STRIDE);
                    pread_exact(&dwb.file, slice, 0)?;
                    parse_header(slice)
                }
            };
            if let Some((count, write_pos)) = header {
                dwb.count = count;
                dwb.write_pos = write_pos;
            }
        }

        Ok(dwb)
    }

    /// I/O mode this buffer was opened with.
    pub fn mode(&self) -> DwbMode {
        self.mode
    }

    /// Path to the double-write buffer file.
    pub fn path(&self) -> &Path {
        &self.path
    }

    /// Write a WAL record to the double-write buffer before WAL append.
    ///
    /// The record is written at the current circular position and the file
    /// is fsynced immediately. Use `write_record_deferred` + `flush` for
    /// batch mode (multiple records per fsync).
    pub fn write_record(&mut self, record: &WalRecord) -> Result<DwbMirror> {
        let mirrored = self.write_record_deferred(record)?;
        self.flush()?;
        Ok(mirrored)
    }

    /// Stage a WAL record in its ring slot without any disk write.
    ///
    /// The slot image stays in memory until `flush()` writes it and fsyncs
    /// the file. Use this in batch mode: stage all records in a group commit
    /// batch, then call `flush()` once. A flush writes at most
    /// `DWB_CAPACITY` slots, however many records it covers.
    ///
    /// Returns [`DwbMirror::Skipped`] for a record that cannot be mirrored, so
    /// the caller can account for the lost protection instead of assuming the
    /// record is covered.
    pub fn write_record_deferred(&mut self, record: &WalRecord) -> Result<DwbMirror> {
        // Crash injection: a DWB slot write that fails on a healthy WAL. The
        // append it belongs to must still succeed, degraded but observable.
        nodedb_types::fail_point_err!("wal::dwb_write_failure", |detail: String| WalError::Io(
            std::io::Error::other(format!("failpoint wal::dwb_write_failure: {detail}"))
        ));

        let total_size = HEADER_SIZE + record.payload.len();

        // A record spanning several slots could not be validated by a single
        // slot's CRC, which is what recovery relies on. Report the gap rather
        // than leaving the caller believing the record is protected.
        if total_size > DWB_SLOT_RECORD_MAX {
            return Ok(DwbMirror::Skipped(DwbSkipReason::RecordTooLarge {
                size: total_size,
                max: DWB_SLOT_RECORD_MAX,
            }));
        }

        if self.mode == DwbMode::Off {
            return Err(WalError::DwbOffNotOpenable);
        }

        let seq = self.take_slot_seq()?;
        let prefix = SlotPrefix { seq, total_size }.encode();
        let header_bytes = record.header.to_bytes();

        let stage = match self.stage.take() {
            Some(stage) => stage,
            None => StagedRing::new()?,
        };
        let stage = self.stage.insert(stage);
        let image = stage.cleared_image(self.write_pos);
        image.write(&prefix);
        image.write(&header_bytes);
        image.write(&record.payload);
        stage.mark_staged();

        self.write_pos = self.write_pos.wrapping_add(1);
        self.count = self.count.saturating_add(1).min(DWB_CAPACITY as u32);
        self.dirty = true;

        Ok(DwbMirror::Mirrored)
    }

    /// Records staged since the last flush whose slots will reach disk at
    /// the next flush. At most `DWB_CAPACITY`.
    pub fn staged_slots(&self) -> u32 {
        self.stage.as_ref().map_or(0, StagedRing::surviving)
    }

    /// Slots this buffer wrote to disk since it was opened.
    pub fn slots_written(&self) -> u64 {
        self.slots_written
    }

    /// Write the staged slots that survive in the ring, oldest first, with
    /// no fsync. Returns the number of slots written.
    ///
    /// `flush()` calls this before writing the header. A caller that must
    /// tell a failed slot write from a failed fsync calls it first.
    pub fn write_staged(&mut self) -> Result<u32> {
        let Some(stage) = self.stage.as_mut() else {
            return Ok(0);
        };
        let surviving = stage.surviving();
        let first = self.write_pos.wrapping_sub(surviving);
        for step in 0..surviving {
            let idx = first.wrapping_add(step);
            let offset = slot_offset(idx);
            let image = stage.image_mut(idx);
            let bytes = match self.mode {
                DwbMode::Off => return Err(WalError::DwbOffNotOpenable),
                DwbMode::Buffered => image.as_slice(),
                DwbMode::Direct => {
                    // Zero the tail so the full aligned slot does not leak an
                    // earlier image's bytes. Only surviving slots pay for it.
                    zero_tail(image);
                    let slice = full_capacity_slice(image);
                    debug_assert_eq!(slice.len(), DWB_SLOT_STRIDE);
                    debug_assert!(is_aligned(offset as usize, DEFAULT_ALIGNMENT));
                    slice
                }
            };
            pwrite_all(&self.file, bytes, offset)?;
            metrics::add_bytes_written(bytes.len() as u64);
            self.slots_written = self.slots_written.saturating_add(1);
        }
        stage.clear();
        Ok(surviving)
    }

    /// Write the staged slots and the DWB header, then fsync the file.
    ///
    /// Must be called after one or more `write_record_deferred` calls to make
    /// the records durable. The single fsync covers all deferred writes since
    /// the last flush — amortizing the cost across the group commit batch.
    pub fn flush(&mut self) -> Result<()> {
        if !self.dirty {
            return Ok(());
        }

        self.write_staged()?;

        let mut header = [0u8; DWB_HEADER_FIELDS];
        header[0..4].copy_from_slice(&DWB_MAGIC.to_le_bytes());
        header[4..8].copy_from_slice(&self.count.to_le_bytes());
        header[8..12].copy_from_slice(&self.write_pos.to_le_bytes());

        match self.mode {
            DwbMode::Off => return Err(WalError::DwbOffNotOpenable),
            DwbMode::Buffered => {
                self.file.seek(SeekFrom::Start(0)).map_err(WalError::Io)?;
                self.file.write_all(&header).map_err(WalError::Io)?;
                metrics::add_bytes_written(header.len() as u64);
            }
            DwbMode::Direct => {
                let Some(buf) = self.header_buf.as_mut() else {
                    return Err(WalError::AlignmentViolation {
                        context: "DWB Direct mode without an aligned header buffer",
                        required: DWB_HEADER_STRIDE,
                        actual: 0,
                    });
                };
                buf.clear();
                buf.write(&header);
                zero_tail(buf);
                let slice = full_capacity_slice(buf);
                debug_assert_eq!(slice.len(), DWB_HEADER_STRIDE);
                pwrite_all(&self.file, slice, 0)?;
                metrics::add_bytes_written(slice.len() as u64);
            }
        }

        self.file.sync_all().map_err(WalError::Io)?;
        self.dirty = false;

        Ok(())
    }

    /// Sequence number for the slot about to be written.
    ///
    /// The first call outranks every sequence number still readable in the
    /// ring. A crash can leave the file header behind the slots it describes,
    /// so the slots themselves — not the header — decide where the sequence
    /// resumes; otherwise a reused number would let a stale copy tie with the
    /// record that replaced it.
    fn take_slot_seq(&mut self) -> Result<u64> {
        let seq = match self.next_seq {
            Some(seq) => seq,
            None => super::recover::scan_max_seq(self)?.saturating_add(1),
        };
        self.next_seq = Some(seq.saturating_add(1));
        Ok(seq)
    }
}

fn parse_header(block: &[u8]) -> Option<(u32, u32)> {
    let magic = u32::from_le_bytes(block.get(0..4)?.try_into().ok()?);
    if magic != DWB_MAGIC {
        return None;
    }
    let count = u32::from_le_bytes(block.get(4..8)?.try_into().ok()?);
    let write_pos = u32::from_le_bytes(block.get(8..12)?.try_into().ok()?);
    Some((count, write_pos))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::double_write::metrics::wal_dwb_bytes_written_total;
    use crate::record::{RecordType, WalRecordArgs};

    fn open_buffered(path: &Path) -> DoubleWriteBuffer {
        DoubleWriteBuffer::open(path, DwbMode::Buffered).unwrap()
    }

    fn record(lsn: u64, payload: &[u8]) -> WalRecord {
        WalRecord::new(WalRecordArgs {
            record_type: RecordType::Put as u32,
            lsn,
            tenant_id: 1,
            vshard_id: 0,
            database_id: 0,
            payload: payload.to_vec(),
            encryption_key: None,
            preamble_bytes: None,
        })
        .unwrap()
    }

    fn mirror(dwb: &mut DoubleWriteBuffer, rec: &WalRecord) {
        assert_eq!(dwb.write_record(rec).unwrap(), DwbMirror::Mirrored);
    }

    fn mirror_deferred(dwb: &mut DoubleWriteBuffer, rec: &WalRecord) {
        assert_eq!(dwb.write_record_deferred(rec).unwrap(), DwbMirror::Mirrored);
    }

    #[test]
    fn write_and_recover() {
        let dir = tempfile::tempdir().unwrap();
        let mut dwb = open_buffered(&dir.path().join("test.dwb"));

        mirror(&mut dwb, &record(42, b"hello double-write"));

        let rec = dwb.recover_record(42).unwrap().expect("recoverable");
        assert_eq!(rec.header.lsn, 42);
        assert_eq!(rec.payload, b"hello double-write");
    }

    #[test]
    fn recover_nonexistent_returns_none() {
        let dir = tempfile::tempdir().unwrap();
        let mut dwb = open_buffered(&dir.path().join("test2.dwb"));
        assert!(dwb.recover_record(999).unwrap().is_none());
    }

    #[test]
    fn survives_reopen() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("reopen.dwb");

        {
            let mut dwb = open_buffered(&path);
            mirror(&mut dwb, &record(7, b"durable"));
        }

        let mut dwb = open_buffered(&path);
        let recovered = dwb.recover_record(7).unwrap().expect("recoverable");
        assert_eq!(recovered.payload, b"durable");
    }

    #[test]
    fn batch_deferred_writes_and_flush() {
        let dir = tempfile::tempdir().unwrap();
        let mut dwb = open_buffered(&dir.path().join("batch.dwb"));

        for lsn in 1..=5u64 {
            mirror_deferred(&mut dwb, &record(lsn, format!("batch-{lsn}").as_bytes()));
        }

        assert!(dwb.dirty);
        dwb.flush().unwrap();
        assert!(!dwb.dirty);

        for lsn in 1..=5u64 {
            let recovered = dwb.recover_record(lsn).unwrap().expect("recoverable");
            assert_eq!(recovered.payload, format!("batch-{lsn}").into_bytes());
        }
    }

    #[test]
    fn flush_is_idempotent() {
        let dir = tempfile::tempdir().unwrap();
        let mut dwb = open_buffered(&dir.path().join("idem.dwb"));

        dwb.flush().unwrap();
        assert!(!dwb.dirty);

        mirror_deferred(&mut dwb, &record(1, b"data"));
        dwb.flush().unwrap();
        dwb.flush().unwrap();
        assert!(!dwb.dirty);
    }

    #[test]
    fn oversized_record_is_reported_as_skipped() {
        let dir = tempfile::tempdir().unwrap();
        let mut dwb = open_buffered(&dir.path().join("oversized.dwb"));

        let payload = vec![0xabu8; DWB_SLOT_RECORD_MAX];
        let outcome = dwb.write_record_deferred(&record(11, &payload)).unwrap();

        assert_eq!(
            outcome,
            DwbMirror::Skipped(DwbSkipReason::RecordTooLarge {
                size: HEADER_SIZE + payload.len(),
                max: DWB_SLOT_RECORD_MAX,
            })
        );
        assert!(dwb.recover_record(11).unwrap().is_none());
    }

    /// More records than the ring holds within one flush write exactly one
    /// ring of slots, and the ring keeps the newest records.
    #[test]
    fn flush_writes_at_most_one_ring_of_slots() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("ring.dwb");
        let mut dwb = open_buffered(&path);

        let total = DWB_CAPACITY as u64 * 3 + 7;
        for lsn in 1..=total {
            mirror_deferred(&mut dwb, &record(lsn, format!("rec-{lsn}").as_bytes()));
        }
        assert_eq!(dwb.slots_written(), 0, "staging writes nothing to disk");
        assert_eq!(dwb.staged_slots(), DWB_CAPACITY as u32);
        dwb.flush().unwrap();
        assert_eq!(dwb.slots_written(), DWB_CAPACITY as u64);
        assert_eq!(dwb.staged_slots(), 0);

        let mut reopened = open_buffered(&path);
        let newest_lost = total - DWB_CAPACITY as u64;
        for lsn in (newest_lost + 1)..=total {
            let recovered = reopened.recover_record(lsn).unwrap().expect("recoverable");
            assert_eq!(recovered.payload, format!("rec-{lsn}").into_bytes());
        }
        assert!(reopened.recover_record(newest_lost).unwrap().is_none());
    }

    #[test]
    fn flush_writes_one_slot_per_record_below_capacity() {
        let dir = tempfile::tempdir().unwrap();
        let mut dwb = open_buffered(&dir.path().join("few.dwb"));

        for lsn in 1..=10u64 {
            mirror_deferred(&mut dwb, &record(lsn, b"few"));
        }
        dwb.flush().unwrap();
        assert_eq!(dwb.slots_written(), 10);

        mirror_deferred(&mut dwb, &record(11, b"next batch"));
        dwb.flush().unwrap();
        assert_eq!(dwb.slots_written(), 11);
        assert!(dwb.recover_record(11).unwrap().is_some());
    }

    /// A staged record is not on disk until the flush, and is recoverable
    /// from the file once the flush returns.
    #[test]
    fn staged_record_is_recoverable_only_after_flush() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("staged.dwb");
        let mut dwb = open_buffered(&path);

        mirror_deferred(&mut dwb, &record(21, b"torn in the wal"));
        assert!(open_buffered(&path).recover_record(21).unwrap().is_none());

        dwb.flush().unwrap();
        let recovered = open_buffered(&path)
            .recover_record(21)
            .unwrap()
            .expect("recoverable after flush");
        assert_eq!(recovered.payload, b"torn in the wal");
    }

    #[test]
    fn bytes_written_counter_increments() {
        let dir = tempfile::tempdir().unwrap();
        let before = wal_dwb_bytes_written_total();

        let mut dwb = open_buffered(&dir.path().join("counter.dwb"));
        mirror(&mut dwb, &record(1, b"counted"));

        assert!(wal_dwb_bytes_written_total() > before);
    }

    #[test]
    fn reopen_preserves_count_and_write_pos() {
        let dir = tempfile::tempdir().unwrap();
        let buffered_path = dir.path().join("reopen_meta_buf.dwb");
        {
            let mut dwb = open_buffered(&buffered_path);
            for lsn in 1..=3u64 {
                mirror_deferred(&mut dwb, &record(lsn, b"buf"));
            }
            dwb.flush().unwrap();
        }
        let reopened = open_buffered(&buffered_path);
        assert_eq!(reopened.count, 3);
        assert_eq!(reopened.write_pos, 3);

        let direct_path = dir.path().join("reopen_meta_direct.dwb");
        {
            let mut dwb = match DoubleWriteBuffer::open(&direct_path, DwbMode::Direct) {
                Ok(d) => d,
                Err(_) => return, // O_DIRECT unsupported on this filesystem; skip.
            };
            for lsn in 1..=3u64 {
                mirror_deferred(&mut dwb, &record(lsn, b"direct"));
            }
            dwb.flush().unwrap();
        }
        let reopened_direct = DoubleWriteBuffer::open(&direct_path, DwbMode::Direct).unwrap();
        assert_eq!(reopened_direct.count, 3);
        assert_eq!(reopened_direct.write_pos, 3);
    }
}
