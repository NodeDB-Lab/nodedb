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
mod tests {
    use super::*;
    use crate::types::{DatabaseId, TenantId, VShardId};
    use crate::wal::manager::NO_APPLY_KEY;

    #[test]
    fn trip_read_only_blocks_subsequent_appends_without_minting_lsns() {
        let dir = tempfile::tempdir().expect("tempdir");
        let wal = WalManager::open_for_testing(&dir.path().join("wal")).expect("open wal");
        assert!(!wal.is_read_only());
        assert!(wal.read_only_detail().is_none());

        let t = TenantId::new(1);
        let v = VShardId::new(0);
        let db = DatabaseId::DEFAULT;
        wal.appender(NO_APPLY_KEY)
            .with_event_source(crate::event::EventSource::User)
            .append_put(t, v, db, b"seed")
            .expect("initial append");
        let before_lsn = wal.next_lsn();

        wal.trip_read_only("simulated ENOSPC".to_owned());
        assert!(wal.is_read_only());
        assert_eq!(wal.read_only_detail().as_deref(), Some("simulated ENOSPC"));

        // A second trip keeps the original detail.
        wal.trip_read_only("later detail".to_owned());
        assert_eq!(wal.read_only_detail().as_deref(), Some("simulated ENOSPC"));

        let err = wal
            .appender(NO_APPLY_KEY)
            .with_event_source(crate::event::EventSource::User)
            .append_put(t, v, db, b"small")
            .expect_err("read-only WAL must refuse append_put");
        assert!(
            matches!(err, crate::Error::WalReadOnly { ref detail } if detail == "simulated ENOSPC"),
            "unexpected error: {err:?}"
        );
        assert_eq!(
            wal.next_lsn(),
            before_lsn,
            "rejected append must not mint an LSN"
        );

        let err = wal
            .appender(NO_APPLY_KEY)
            .with_event_source(crate::event::EventSource::User)
            .append_contiguous(t, v, db, 64, |_| {
                panic!("append_contiguous closure must not run after read-only trip")
            })
            .expect_err("read-only WAL must refuse append_contiguous");
        assert!(matches!(err, crate::Error::WalReadOnly { .. }));
        assert_eq!(wal.next_lsn(), before_lsn);
    }

    #[test]
    fn terminal_wal_errors_trip_read_only_while_non_terminal_do_not() {
        let dir = tempfile::tempdir().expect("tempdir");
        let wal = WalManager::open_for_testing(&dir.path().join("wal")).expect("open wal");

        let non_terminal =
            wal.map_wal_write_error(nodedb_wal::WalError::PayloadTooLarge { size: 10, max: 5 });
        assert!(matches!(non_terminal, crate::Error::Wal(_)));
        assert!(!wal.is_read_only());

        for (idx, err) in [
            nodedb_wal::WalError::OutOfSpace { context: "test" },
            nodedb_wal::WalError::DurabilityLost {
                detail: "fsync".into(),
            },
            nodedb_wal::WalError::Sealed,
            nodedb_wal::WalError::Io(std::io::Error::from_raw_os_error(libc::ENOSPC)),
            nodedb_wal::WalError::RollCleanupFailed {
                path: "seg".into(),
                roll: Box::new(nodedb_wal::WalError::OutOfSpace { context: "roll" }),
                cleanup: Box::new(nodedb_wal::WalError::Sealed),
            },
        ]
        .into_iter()
        .enumerate()
        {
            let wal = WalManager::open_for_testing(&dir.path().join(format!("wal-{idx}")))
                .expect("open wal");
            let mapped = wal.map_wal_write_error(err);
            assert!(matches!(mapped, crate::Error::Wal(_)));
            assert!(wal.is_read_only(), "terminal error must trip read_only");
            assert!(wal.read_only_detail().is_some());
        }
    }

    #[cfg(feature = "failpoints")]
    #[test]
    fn out_of_space_flips_read_only_and_blocks_small_append_into_remaining_buffer() {
        use nodedb_types::config::tuning::WalTuning;

        let dir = tempfile::tempdir().expect("tempdir");
        let tuning = WalTuning {
            write_buffer_size: 4096,
            alignment: 4096,
            dwb_capacity: 64,
            direct_io: false,
        };
        let wal =
            WalManager::open_with_tuning(&dir.path().join("wal"), 0, &tuning).expect("open wal");

        let t = TenantId::new(1);
        let v = VShardId::new(0);
        let db = DatabaseId::DEFAULT;
        let payload = vec![b'x'; 512];

        let fail_guard =
            crate::fail_point::FailGuard::fail("wal::flush_out_of_space", "device full");
        let mut accepted = 0usize;
        let lsn_at_trip = loop {
            let before = wal.next_lsn();
            match wal
                .appender(NO_APPLY_KEY)
                .with_event_source(crate::event::EventSource::User)
                .append_put(t, v, db, &payload)
            {
                Ok(_) => accepted += 1,
                Err(crate::Error::Wal(nodedb_wal::WalError::OutOfSpace { .. })) => {
                    assert_eq!(
                        wal.next_lsn(),
                        before,
                        "rejected OutOfSpace append must not mint an LSN"
                    );
                    break before;
                }
                Err(other) => panic!("expected Wal(OutOfSpace), got {other:?}"),
            }
            assert!(accepted < 1000, "buffer never filled to trigger OutOfSpace");
        };

        assert!(wal.is_read_only());
        assert!(wal.read_only_detail().is_some());

        // A tiny payload would fit in the un-flushed buffer's remaining bytes,
        // so without the read-only latch it would succeed even with ENOSPC active
        // or after the transient guard drops. Both must fail immediately with WalReadOnly.
        let while_full = wal
            .appender(NO_APPLY_KEY)
            .with_event_source(crate::event::EventSource::User)
            .append_put(t, v, db, b"tiny")
            .expect_err("small append must fail once WAL is read-only");
        assert!(
            matches!(while_full, crate::Error::WalReadOnly { .. }),
            "expected WalReadOnly while fault active, got {while_full:?}"
        );
        assert_eq!(wal.next_lsn(), lsn_at_trip);

        drop(fail_guard);

        let after_drop = wal
            .appender(NO_APPLY_KEY)
            .with_event_source(crate::event::EventSource::User)
            .append_put(t, v, db, b"tiny")
            .expect_err("read-only latch must hold until restart");
        assert!(
            matches!(after_drop, crate::Error::WalReadOnly { .. }),
            "expected WalReadOnly after guard drop, got {after_drop:?}"
        );
        assert_eq!(wal.next_lsn(), lsn_at_trip);
    }
}
