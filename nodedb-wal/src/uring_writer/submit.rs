// SPDX-License-Identifier: Apache-2.0

//! Write and fsync submission for [`UringWriter`].

use std::os::unix::io::AsRawFd;

use io_uring::{IoUring, opcode, types};

use crate::error::{Result, WalError};
use crate::record::one_shot_record_buffer;
use crate::writer::durability::DurabilityState;
use crate::writer::flush::classify_write_error;

use super::core::UringWriter;

const WRITE_USER_DATA: u64 = 0x01;
const FSYNC_USER_DATA: u64 = 0x02;
const CANCEL_USER_DATA: u64 = 0x03;

impl UringWriter {
    /// Submit the buffered data via io_uring write + fsync, and wait for completion.
    ///
    /// This is the group commit point: all records appended since the last
    /// `submit_and_sync()` become durable after this returns.
    ///
    /// An empty buffer alone does not mean there is nothing to do: the write
    /// CQE clears the buffer before the fsync is even submitted, so a batch
    /// whose fsync failed leaves the writer empty-buffered with its records
    /// still only in the page cache. The fsync is skipped only when nothing
    /// is outstanding.
    pub fn submit_and_sync(&mut self) -> Result<()> {
        self.durability.check()?;

        if self.durability.should_skip_sync(self.buffer.is_empty()) {
            return Ok(());
        }
        self.submit_and_wait_write()?;
        self.submit_and_wait_fsync()?;
        Ok(())
    }

    /// Submit the buffered batch and wait until all of it is written.
    ///
    /// ## O_DIRECT alignment invariant
    ///
    /// When `use_direct_io` is true, the batch is first padded out to the
    /// alignment boundary with a framed `Noop` record (see
    /// [`crate::record::padding`]) and submitted via `as_aligned_slice`.
    /// `file_offset` MUST advance by the padded length, not the unpadded
    /// buffer content length. Advancing by the unpadded length leaves the
    /// next submission's offset unaligned, and the kernel rejects the
    /// write with `-EINVAL`. Mirrors `WalWriter::flush_buffer`.
    pub(super) fn submit_and_wait_write(&mut self) -> Result<()> {
        if self.buffer.is_empty() {
            return Ok(());
        }

        let data = if self.config.use_direct_io {
            crate::record::pad_buffer_to_alignment(
                &mut self.buffer,
                self.config.alignment,
                "io_uring write buffer has no room for its alignment padding record",
            )?;
            self.buffer.as_aligned_slice()
        } else {
            self.buffer.as_slice()
        };
        let fd = types::Fd(self.file.as_raw_fd());
        let written = data.len() as u64;
        if let Err(err) = write_all_at(
            &mut self.ring,
            &mut self.durability,
            fd,
            data,
            self.file_offset,
        ) {
            // A poisoned write can still be in the kernel: the batch buffer
            // keeps its memory for good, as the one-shot buffer does.
            if self.durability.check().is_err() {
                self.buffer.leak_allocation();
            }
            return Err(err);
        }
        self.buffer.clear();
        self.note_written(written);
        Ok(())
    }

    /// Write one framed record to the file by itself, after the buffered
    /// batch. See [`crate::record::padding`] for the framing.
    ///
    /// On failure `file_offset` is unchanged, so the next write lands at the
    /// same offset and covers any partial bytes.
    pub(super) fn write_alone(&mut self, header: &[u8], payload: &[u8]) -> Result<()> {
        self.submit_and_wait_write()?;
        let one_shot = one_shot_record_buffer(
            header,
            payload,
            self.config.alignment,
            self.config.use_direct_io,
        )?;
        let fd = types::Fd(self.file.as_raw_fd());
        match write_all_at(
            &mut self.ring,
            &mut self.durability,
            fd,
            one_shot.as_slice(),
            self.file_offset,
        ) {
            Ok(()) => {
                self.note_written(one_shot.len() as u64);
                Ok(())
            }
            Err(err) => {
                // If an in-flight write could not be drained/cancelled, leak
                // the temporary buffer rather than risk kernel use-after-free.
                if self.durability.check().is_err() {
                    std::mem::forget(one_shot);
                }
                Err(err)
            }
        }
    }

    /// Advance the tail past `len` written bytes.
    ///
    /// The bytes are in the file but not yet fsynced, so a later
    /// `submit_and_sync` still owes an fsync.
    fn note_written(&mut self, len: u64) {
        self.file_offset += len;
        self.durability.record_flush();
    }

    /// Submit an fsync SQE and wait for the CQE.
    ///
    /// A reported failure poisons the writer — see [`WalError::DurabilityLost`].
    fn submit_and_wait_fsync(&mut self) -> Result<()> {
        // Crash injection: the kernel reports a writeback error at the fsync.
        #[cfg(feature = "failpoints")]
        if let Some(detail) = nodedb_types::fail_point::eval_fail(
            nodedb_types::fail_point::FailScope::Any,
            "wal::fsync_failure",
        ) {
            return Err(self.durability.poison(format!(
                "io_uring fsync failed: failpoint wal::fsync_failure: {detail}"
            )));
        }

        let fd = types::Fd(self.file.as_raw_fd());
        let fsync_op = opcode::Fsync::new(fd).build().user_data(FSYNC_USER_DATA);

        // SAFETY: the fsync SQE references no memory.
        unsafe {
            self.ring
                .submission()
                .push(&fsync_op)
                .map_err(|_| WalError::Io(std::io::Error::other("io_uring SQ full")))?;
        }

        let cqe = match wait_for_cqe(&mut self.ring, FSYNC_USER_DATA) {
            Ok(cqe) => cqe,
            Err(err) => {
                let _ = drain_or_cancel_in_flight(&mut self.ring, FSYNC_USER_DATA);
                return Err(self
                    .durability
                    .poison(format!("io_uring fsync submit failed: {err}")));
            }
        };

        // A negative fsync result is the kernel reporting the writeback error
        // it will never report again; the dirty pages are already gone.
        if cqe.result() < 0 {
            let err = std::io::Error::from_raw_os_error(-cqe.result());
            return Err(self
                .durability
                .poison(format!("io_uring fsync failed: {err}")));
        }

        self.durability.record_sync_ok();
        Ok(())
    }
}

/// The write site named in an out-of-space report.
const WRITE_SITE: &str = "WAL segment append (io_uring)";

/// Retry `submit_and_wait(1)` while interrupted by `EINTR`.
fn submit_and_wait_retry(ring: &mut IoUring) -> std::io::Result<usize> {
    loop {
        match ring.submit_and_wait(1) {
            Ok(n) => return Ok(n),
            Err(e) if e.kind() == std::io::ErrorKind::Interrupted => continue,
            Err(e) => return Err(e),
        }
    }
}

/// Submit what is queued and wait until the CQE with `user_data` arrives.
///
/// Only that CQE ends the wait. A signal can end the kernel's wait after it
/// took the SQE. `io_uring_enter` then returns the submitted count, not
/// `EINTR`, with no completion ready.
fn wait_for_cqe(ring: &mut IoUring, user_data: u64) -> std::io::Result<io_uring::cqueue::Entry> {
    wait_for_cqe_with(ring, user_data, submit_and_wait_retry)
}

/// [`wait_for_cqe`] over `enter`, the call that submits and waits.
fn wait_for_cqe_with(
    ring: &mut IoUring,
    user_data: u64,
    mut enter: impl FnMut(&mut IoUring) -> std::io::Result<usize>,
) -> std::io::Result<io_uring::cqueue::Entry> {
    loop {
        enter(ring)?;
        if let Some(cqe) = take_cqe(ring, user_data) {
            return Ok(cqe);
        }
    }
}

/// Drain completions until the CQE with `user_data` is returned.
fn take_cqe(ring: &mut IoUring, user_data: u64) -> Option<io_uring::cqueue::Entry> {
    let mut cq = ring.completion();
    cq.find(|cqe| cqe.user_data() == user_data)
}

/// Ensure any submitted SQE with `user_data` has completed or been cancelled
/// before the caller drops buffers referenced by that SQE.
///
/// Returns `true` if the target CQE was observed, `false` if cancellation or
/// draining failed. An SQE still in the submission ring is `false`: a later
/// submit hands it to the kernel, so its buffer stays referenced.
fn drain_or_cancel_in_flight(ring: &mut IoUring, user_data: u64) -> bool {
    if take_cqe(ring, user_data).is_some() {
        return true;
    }
    if !ring.submission().is_empty() {
        return false;
    }
    // SQE is in-flight in the kernel: request async cancel and wait for the
    // target CQE so the kernel releases any buffer pointer before we return.
    let cancel_op = opcode::AsyncCancel::new(user_data)
        .build()
        .user_data(CANCEL_USER_DATA);
    // SAFETY: AsyncCancel references no user-space memory.
    let _ = unsafe { ring.submission().push(&cancel_op) };
    loop {
        if submit_and_wait_retry(ring).is_err() {
            return false;
        }
        if take_cqe(ring, user_data).is_some() {
            return true;
        }
    }
}

/// Write all of `data` at `offset` through `ring`, resubmitting the rest of a
/// short write. A full device is [`WalError::OutOfSpace`].
fn write_all_at(
    ring: &mut IoUring,
    durability: &mut DurabilityState,
    fd: types::Fd,
    data: &[u8],
    offset: u64,
) -> Result<()> {
    let mut done = 0usize;
    while done < data.len() {
        let rest = &data[done..];
        let at = offset + done as u64;

        // Fault injection: the kernel reports a full device for this write.
        #[cfg(feature = "failpoints")]
        if nodedb_types::fail_point::eval_fail(
            nodedb_types::fail_point::FailScope::Any,
            "wal::flush_out_of_space",
        )
        .is_some()
        {
            return Err(classify_write_error(
                std::io::Error::from_raw_os_error(libc::ENOSPC),
                WRITE_SITE,
                at,
                rest.len() as u64,
            ));
        }

        let len = u32::try_from(rest.len()).map_err(|_| {
            WalError::Io(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                "io_uring WAL write is longer than u32::MAX bytes",
            ))
        })?;
        let write_op = opcode::Write::new(fd, rest.as_ptr(), len)
            .offset(at)
            .build()
            .user_data(WRITE_USER_DATA);

        // SAFETY: write_op holds a raw pointer into `data`, which outlives
        // this function. `wait_for_cqe` returns only with the CQE. On
        // error, `drain_or_cancel_in_flight` waits for completion or
        // cancellation, the writer is poisoned, and the caller leaks the
        // buffer behind `data` so the kernel never reads freed memory.
        unsafe {
            ring.submission()
                .push(&write_op)
                .map_err(|_| WalError::Io(std::io::Error::other("io_uring SQ full")))?;
        }

        // Fault injection: the submit call itself fails, the SQE still queued.
        #[cfg(feature = "failpoints")]
        let completed = match nodedb_types::fail_point::eval_fail(
            nodedb_types::fail_point::FailScope::Any,
            "wal::uring_submit_error",
        ) {
            Some(detail) => Err(std::io::Error::other(detail)),
            None => wait_for_cqe(ring, WRITE_USER_DATA),
        };
        #[cfg(not(feature = "failpoints"))]
        let completed = wait_for_cqe(ring, WRITE_USER_DATA);
        let cqe = match completed {
            Ok(cqe) => cqe,
            Err(err) => {
                let drained = drain_or_cancel_in_flight(ring, WRITE_USER_DATA);
                return Err(durability.poison(format!(
                    "io_uring write submit failed (drained={drained}): {err}"
                )));
            }
        };

        let result = cqe.result();
        if result < 0 {
            return Err(classify_write_error(
                std::io::Error::from_raw_os_error(-result),
                WRITE_SITE,
                at,
                rest.len() as u64,
            ));
        }
        if result == 0 {
            // A zero-length write makes no progress; resubmitting would
            // spin forever.
            return Err(WalError::Io(std::io::Error::new(
                std::io::ErrorKind::WriteZero,
                "io_uring WAL write made no progress",
            )));
        }
        done += result as usize;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn drain_or_cancel_in_flight_reaps_submitted_nop_cqe() {
        let mut ring = IoUring::new(8).unwrap();
        let nop = opcode::Nop::new().build().user_data(WRITE_USER_DATA);
        // SAFETY: Nop references no memory.
        unsafe {
            ring.submission().push(&nop).unwrap();
        }
        // Submit without waiting so the CQE becomes available in-flight.
        ring.submit().unwrap();
        assert!(drain_or_cancel_in_flight(&mut ring, WRITE_USER_DATA));
    }

    #[test]
    fn a_wait_that_ends_with_no_completion_runs_again() {
        let mut ring = IoUring::new(8).unwrap();
        let nop = opcode::Nop::new().build().user_data(WRITE_USER_DATA);
        // SAFETY: Nop references no memory.
        unsafe {
            ring.submission().push(&nop).unwrap();
        }
        let mut calls = 0;
        let cqe = wait_for_cqe_with(&mut ring, WRITE_USER_DATA, |ring| {
            calls += 1;
            if calls == 1 {
                return Ok(1);
            }
            submit_and_wait_retry(ring)
        })
        .unwrap();
        assert_eq!(cqe.user_data(), WRITE_USER_DATA);
        assert_eq!(calls, 2);
    }

    #[test]
    fn drain_or_cancel_in_flight_refuses_an_sqe_still_queued() {
        let mut ring = IoUring::new(8).unwrap();
        let nop = opcode::Nop::new().build().user_data(WRITE_USER_DATA);
        // SAFETY: Nop references no memory.
        unsafe {
            ring.submission().push(&nop).unwrap();
        }
        assert!(
            !drain_or_cancel_in_flight(&mut ring, WRITE_USER_DATA),
            "a queued SQE is handed to the kernel by the next submit"
        );
    }

    #[test]
    fn drain_or_cancel_in_flight_cancels_a_pending_read() {
        let mut fds = [0i32; 2];
        // SAFETY: `fds` holds room for the two descriptors pipe() returns.
        assert_eq!(unsafe { libc::pipe(fds.as_mut_ptr()) }, 0);
        let mut ring = IoUring::new(8).unwrap();
        let mut buf = [0u8; 8];
        // Nothing is written to the pipe, so the read stays pending.
        let read = opcode::Read::new(types::Fd(fds[0]), buf.as_mut_ptr(), buf.len() as u32)
            .build()
            .user_data(WRITE_USER_DATA);
        // SAFETY: `buf` outlives the read: the drain waits for its CQE.
        unsafe {
            ring.submission().push(&read).unwrap();
        }
        ring.submit().unwrap();
        assert!(drain_or_cancel_in_flight(&mut ring, WRITE_USER_DATA));
        // SAFETY: both descriptors came from pipe() above.
        unsafe {
            libc::close(fds[0]);
            libc::close(fds[1]);
        }
    }

    #[test]
    fn write_all_at_reports_error_on_invalid_fd() {
        let mut ring = IoUring::new(8).unwrap();
        let mut durability = DurabilityState::new();
        let err = write_all_at(&mut ring, &mut durability, types::Fd(-1), b"hello", 0).unwrap_err();
        assert!(matches!(err, WalError::Io(_)), "{err:?}");
    }

    /// A submit error poisons the writer and leaks the batch buffer, so a
    /// write the kernel can still read from never sees freed memory.
    #[cfg(feature = "failpoints")]
    #[test]
    fn a_failed_batch_submit_poisons_and_leaks_the_buffer() {
        let dir = tempfile::tempdir().unwrap();
        let mut writer =
            UringWriter::open_without_direct_io(&dir.path().join("submit.wal")).unwrap();
        writer
            .append(crate::record::RecordType::Put as u32, 1, 0, 0, b"batch")
            .unwrap();
        let _fail =
            nodedb_types::fail_point::FailGuard::fail("wal::uring_submit_error", "submit refused");
        assert!(writer.submit_and_sync().is_err());
        assert_eq!(writer.buffer.capacity(), 0, "the batch buffer is leaked");
        assert!(writer.submit_and_sync().is_err(), "the writer is poisoned");
    }
}
