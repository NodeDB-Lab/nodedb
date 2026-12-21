// SPDX-License-Identifier: BUSL-1.1

use std::sync::OnceLock;
use std::sync::atomic::{AtomicBool, Ordering};

use tracing::error;

use super::core::WalManager;

impl WalManager {
    /// Whether the WAL has entered read-only mode due to an out-of-space or
    /// durability error. Once tripped, it remains read-only until restart.
    pub fn is_read_only(&self) -> bool {
        self.read_only.load(Ordering::Acquire)
    }

    /// Detail of the first error that tripped WAL read-only mode, if tripped.
    pub fn read_only_detail(&self) -> Option<String> {
        self.read_only_detail.get().cloned()
    }

    /// Trip the WAL read-only latch. Idempotent; only the first detail wins.
    pub(super) fn trip_read_only(&self, detail: String) {
        latch_read_only(&self.read_only, &self.read_only_detail, detail);
    }

    /// Trip the WAL read-only latch in integration tests.
    #[doc(hidden)]
    pub fn trip_read_only_for_testing(&self, detail: impl Into<String>) {
        self.trip_read_only(detail.into());
    }

    pub(super) fn read_only_error(&self) -> crate::Error {
        crate::Error::WalReadOnly {
            detail: self
                .read_only_detail()
                .unwrap_or_else(|| "WAL is read-only until restart".to_owned()),
        }
    }

    pub(crate) fn check_writable(&self) -> crate::Result<()> {
        if self.is_read_only() {
            return Err(self.read_only_error());
        }
        Ok(())
    }

    pub(super) fn map_wal_write_error(&self, err: nodedb_wal::WalError) -> crate::Error {
        record_terminal_wal_error(&self.read_only, &self.read_only_detail, &err);
        crate::Error::Wal(err)
    }
}

pub(super) fn is_terminal_wal_error(err: &nodedb_wal::WalError) -> bool {
    match err {
        nodedb_wal::WalError::OutOfSpace { .. }
        | nodedb_wal::WalError::DurabilityLost { .. }
        | nodedb_wal::WalError::Sealed => true,
        nodedb_wal::WalError::Io(io_err) => io_err.raw_os_error() == Some(libc::ENOSPC),
        nodedb_wal::WalError::RollCleanupFailed { roll, cleanup, .. } => {
            is_terminal_wal_error(roll) || is_terminal_wal_error(cleanup)
        }
        _ => false,
    }
}

pub(super) fn latch_read_only(
    read_only: &AtomicBool,
    read_only_detail: &OnceLock<String>,
    detail: String,
) {
    if read_only_detail.set(detail).is_ok()
        && let Some(recorded) = read_only_detail.get()
    {
        error!(detail = %recorded, "WAL entered read-only mode until restart");
    }
    read_only.store(true, Ordering::Release);
}

pub(super) fn record_terminal_wal_error(
    read_only: &AtomicBool,
    read_only_detail: &OnceLock<String>,
    err: &nodedb_wal::WalError,
) {
    if is_terminal_wal_error(err) {
        latch_read_only(read_only, read_only_detail, err.to_string());
    }
}

#[cfg(test)]
#[path = "read_only_tests.rs"]
mod tests;
