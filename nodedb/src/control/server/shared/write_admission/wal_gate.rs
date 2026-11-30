// SPDX-License-Identifier: BUSL-1.1

//! Write-admission gate for a WAL latched read-only after an out-of-space or
//! durability failure.
//!
//! Reads and already-ordered follower applies do not consult this gate so
//! committed data stays readable while new writes fail fast at admission until
//! restart.

use crate::control::state::SharedState;

/// Refuse a write when this node's WAL has latched read-only until restart.
pub(crate) fn check_wal_writable(state: &SharedState) -> crate::Result<()> {
    state.wal.check_writable()
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use nodedb_types::error::sqlstate;

    use super::*;
    use crate::bridge::dispatch::Dispatcher;
    use crate::wal::WalManager;

    fn state() -> (Arc<SharedState>, tempfile::TempDir) {
        let dir = tempfile::tempdir().expect("tempdir");
        let wal = Arc::new(
            WalManager::open_for_testing(&dir.path().join("wal-gate.wal")).expect("open wal"),
        );
        let (dispatcher, _sides) = Dispatcher::new(1, 64);
        let state = SharedState::new(dispatcher, wal).expect("shared state");
        (state, dir)
    }

    #[test]
    fn writable_wal_passes_gate() {
        let (state, _dir) = state();
        assert!(check_wal_writable(&state).is_ok());
    }

    #[test]
    fn tripped_wal_returns_typed_error_with_disk_full_sqlstate() {
        let (state, _dir) = state();
        state
            .wal
            .trip_read_only_for_testing("WAL write failed: no space left on device");

        let err = check_wal_writable(&state).expect_err("read-only WAL must fail admission");
        assert!(
            matches!(
                &err,
                crate::Error::WalReadOnly { detail } if detail == "WAL write failed: no space left on device"
            ),
            "unexpected error: {err:?}"
        );
        let (_, state_code, _) = crate::control::server::pgwire::types::error_to_sqlstate(&err);
        assert_eq!(state_code, sqlstate::DISK_FULL);
    }
}
