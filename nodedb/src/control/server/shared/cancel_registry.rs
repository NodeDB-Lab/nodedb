// SPDX-License-Identifier: BUSL-1.1

//! Per-backend cooperative query cancellation registry.
//!
//! Shared between the pgwire listener (which intercepts 16-byte
//! `CancelRequest` packets), `pg_cancel_backend(pid)`, and active query
//! handlers (which hold a [`QueryCancelGuard`] and scope `ACTIVE_CANCEL_FLAG`).

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, RwLock};

/// Entry stored for one connected pgwire backend.
#[derive(Debug)]
struct BackendCancelEntry {
    secret_key: i32,
    user: String,
    active_flag: Option<Arc<AtomicBool>>,
}

/// Outcome of an authenticated `pg_cancel_backend(pid)` request.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CancelByUserOutcome {
    /// Matching backend was found and authorized. Flag was set if a query was active.
    Cancelled,
    /// No backend with `pid` is registered.
    NotFound,
    /// Caller lacks permission to cancel a backend owned by another user.
    PermissionDenied,
}

/// Registry mapping backend `pid` to its cancel secret, owning user, and
/// active query cancellation flag.
#[derive(Debug, Default)]
pub struct CancelRegistry {
    backends: RwLock<HashMap<i32, BackendCancelEntry>>,
}

impl CancelRegistry {
    /// Create an empty registry.
    pub fn new() -> Self {
        Self {
            backends: RwLock::new(HashMap::new()),
        }
    }

    /// Register a newly authenticated backend.
    pub fn register(&self, pid: i32, secret_key: i32, user: String) {
        let mut map = self.backends.write().unwrap_or_else(|p| p.into_inner());
        map.insert(
            pid,
            BackendCancelEntry {
                secret_key,
                user,
                active_flag: None,
            },
        );
    }

    /// Unregister a disconnected backend and trip any active query flag.
    pub fn unregister(&self, pid: i32) {
        let removed = {
            let mut map = self.backends.write().unwrap_or_else(|p| p.into_inner());
            map.remove(&pid)
        };
        if let Some(entry) = removed
            && let Some(flag) = entry.active_flag
        {
            flag.store(true, Ordering::Relaxed);
        }
    }

    /// Register an active query for `pid` and return its cancellation flag and
    /// RAII guard that clears the flag when the query finishes or unwinds.
    pub fn start_query(&self, pid: i32) -> (Arc<AtomicBool>, QueryCancelGuard<'_>) {
        let flag = Arc::new(AtomicBool::new(false));
        {
            let mut map = self.backends.write().unwrap_or_else(|p| p.into_inner());
            if let Some(entry) = map.get_mut(&pid) {
                entry.active_flag = Some(Arc::clone(&flag));
            }
        }
        let guard = QueryCancelGuard {
            registry: self,
            pid,
            flag: Arc::clone(&flag),
        };
        (flag, guard)
    }

    /// Trip the active query flag for `pid` when `secret_key` matches.
    ///
    /// Returns `true` when `pid` and `secret_key` matched a registered backend.
    pub fn cancel_by_secret(&self, pid: i32, secret_key: i32) -> bool {
        let map = self.backends.read().unwrap_or_else(|p| p.into_inner());
        let Some(entry) = map.get(&pid) else {
            return false;
        };
        if entry.secret_key != secret_key {
            return false;
        }
        if let Some(flag) = &entry.active_flag {
            flag.store(true, Ordering::Relaxed);
        }
        true
    }

    /// Trip the active query flag for `pid` when `caller_user` owns it or
    /// holds superuser privileges.
    pub fn cancel_by_user(
        &self,
        pid: i32,
        caller_user: &str,
        is_superuser: bool,
    ) -> CancelByUserOutcome {
        let map = self.backends.read().unwrap_or_else(|p| p.into_inner());
        let Some(entry) = map.get(&pid) else {
            return CancelByUserOutcome::NotFound;
        };
        if !is_superuser && entry.user != caller_user {
            return CancelByUserOutcome::PermissionDenied;
        }
        if let Some(flag) = &entry.active_flag {
            flag.store(true, Ordering::Relaxed);
        }
        CancelByUserOutcome::Cancelled
    }
}

/// RAII guard that clears a backend's active cancel flag on drop.
pub struct QueryCancelGuard<'a> {
    registry: &'a CancelRegistry,
    pid: i32,
    flag: Arc<AtomicBool>,
}

impl Drop for QueryCancelGuard<'_> {
    fn drop(&mut self) {
        let mut map = self
            .registry
            .backends
            .write()
            .unwrap_or_else(|p| p.into_inner());
        if let Some(entry) = map.get_mut(&self.pid)
            && entry
                .active_flag
                .as_ref()
                .is_some_and(|current| Arc::ptr_eq(current, &self.flag))
        {
            entry.active_flag = None;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn wrong_secret_is_noop() {
        let reg = CancelRegistry::new();
        reg.register(42, 1234, "alice".into());
        let (flag, _guard) = reg.start_query(42);
        assert!(!reg.cancel_by_secret(42, 9999));
        assert!(!flag.load(Ordering::Relaxed));
        assert!(reg.cancel_by_secret(42, 1234));
        assert!(flag.load(Ordering::Relaxed));
    }

    #[test]
    fn non_superuser_cannot_cancel_another_user() {
        let reg = CancelRegistry::new();
        reg.register(10, 111, "alice".into());
        let (flag, _guard) = reg.start_query(10);
        assert_eq!(
            reg.cancel_by_user(10, "bob", false),
            CancelByUserOutcome::PermissionDenied
        );
        assert!(!flag.load(Ordering::Relaxed));
    }

    #[test]
    fn superuser_can_cancel_another_user() {
        let reg = CancelRegistry::new();
        reg.register(11, 222, "alice".into());
        let (flag, _guard) = reg.start_query(11);
        assert_eq!(
            reg.cancel_by_user(11, "admin", true),
            CancelByUserOutcome::Cancelled
        );
        assert!(flag.load(Ordering::Relaxed));
    }

    #[test]
    fn owner_can_cancel_own_query() {
        let reg = CancelRegistry::new();
        reg.register(12, 333, "alice".into());
        let (flag, _guard) = reg.start_query(12);
        assert_eq!(
            reg.cancel_by_user(12, "alice", false),
            CancelByUserOutcome::Cancelled
        );
        assert!(flag.load(Ordering::Relaxed));
    }

    #[test]
    fn guard_clears_active_flag_on_drop() {
        let reg = CancelRegistry::new();
        reg.register(13, 444, "alice".into());
        let flag = {
            let (flag, _guard) = reg.start_query(13);
            flag
        };
        assert!(reg.cancel_by_secret(13, 444));
        assert!(!flag.load(Ordering::Relaxed));
    }

    #[test]
    fn unregister_trips_active_flag() {
        let reg = CancelRegistry::new();
        reg.register(14, 555, "alice".into());
        let (flag, _guard) = reg.start_query(14);
        reg.unregister(14);
        assert!(flag.load(Ordering::Relaxed));
        assert_eq!(
            reg.cancel_by_user(14, "admin", true),
            CancelByUserOutcome::NotFound
        );
    }
}
