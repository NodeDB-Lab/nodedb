// SPDX-License-Identifier: BUSL-1.1

//! The system-time ordinal every KV write stamps.
//!
//! An apply scope gives every write of one statement, transaction install,
//! or replayed record one ordinal, so a read at any cut sees all of its rows
//! or none. The Data Plane opens a scope around each such apply. A scope
//! opened with a fixed ordinal (a Calvin transaction's, or the one a
//! replicated entry's leader assigned) stamps it on every replica. A scope
//! opened without one draws a fresh ordinal of the shared clock at its first
//! write. A write outside every scope draws a fresh ordinal per engine call.
//! A scope opened inside an open scope joins it, except that a fixed ordinal
//! replaces a drawn one: the outermost fixed ordinal wins.

use std::sync::Arc;

use nodedb_types::OrdinalClock;

use super::KvEngine;

/// The apply scope a KV write belongs to.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum KvWriteScope {
    /// No apply scope is open.
    #[default]
    Closed,
    /// An apply scope with no fixed ordinal is open. `Some` once its first
    /// write drew one.
    Drawn(Option<i64>),
    /// An apply scope with a fixed ordinal is open.
    Fixed(i64),
}

/// What [`KvEngine::close_write_scope`] restores. Returned by
/// [`KvEngine::open_write_scope`].
#[must_use = "pass the guard back to close_write_scope"]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct KvWriteScopeGuard {
    /// The scope to restore, `None` when the open joined the enclosing scope.
    restore: Option<KvWriteScope>,
}

/// The apply scope a suspended apply left open, its drawn ordinal
/// included. Returned by [`KvEngine::suspend_write_scope`]. The guards of
/// the scopes stay with whoever opened them.
#[must_use = "pass the suspended scope back to resume_write_scope"]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct SuspendedKvScope {
    scope: KvWriteScope,
}

impl KvEngine {
    /// The apply scope the next write belongs to.
    #[cfg(test)]
    pub(crate) fn current_write_scope(&self) -> KvWriteScope {
        self.write_scope
    }

    /// Take whatever apply scope is open out of the engine, an enclosing
    /// one included. The engine stands with no scope open until
    /// [`KvEngine::resume_write_scope`], so a write meanwhile draws its own
    /// ordinal. No guard closes here: a guard has no drop logic.
    pub(crate) fn suspend_write_scope(&mut self) -> SuspendedKvScope {
        SuspendedKvScope {
            scope: std::mem::take(&mut self.write_scope),
        }
    }

    /// Put `suspended` back as it stood, its drawn ordinal included. The
    /// guards that opened it close it.
    pub(crate) fn resume_write_scope(&mut self, suspended: SuspendedKvScope) {
        self.write_scope = suspended.scope;
    }

    /// Share the Data Plane core's system-time clock. Every ordinal a write
    /// draws comes from it, and every restored or fixed ordinal folds into it.
    pub fn attach_clock(&mut self, clock: Arc<OrdinalClock>) {
        self.clock = clock;
    }

    /// Open an apply scope. `fixed` names the ordinal every write of the
    /// scope stamps. With `None` the scope joins an enclosing open scope, or
    /// draws one ordinal at its first write. A fixed ordinal folds into the
    /// clock, so a later local write stamps above it.
    pub fn open_write_scope(&mut self, fixed: Option<i64>) -> KvWriteScopeGuard {
        let prior = self.write_scope;
        let next = match (fixed, prior) {
            (_, KvWriteScope::Fixed(_)) | (None, KvWriteScope::Drawn(_)) => {
                return KvWriteScopeGuard { restore: None };
            }
            (Some(ordinal), KvWriteScope::Closed | KvWriteScope::Drawn(_)) => {
                self.clock.update_from_remote(ordinal);
                KvWriteScope::Fixed(ordinal)
            }
            (None, KvWriteScope::Closed) => KvWriteScope::Drawn(None),
        };
        self.write_scope = next;
        KvWriteScopeGuard {
            restore: Some(prior),
        }
    }

    /// Close the scope `guard` opened.
    pub fn close_write_scope(&mut self, guard: KvWriteScopeGuard) {
        if let Some(prior) = guard.restore {
            self.write_scope = prior;
        }
    }

    /// The ordinal the next write stamps. Inside an open scope every call
    /// answers the same ordinal.
    pub(in crate::engine::kv) fn write_ordinal(&mut self) -> i64 {
        match self.write_scope {
            KvWriteScope::Fixed(ordinal) | KvWriteScope::Drawn(Some(ordinal)) => ordinal,
            KvWriteScope::Drawn(None) => {
                let ordinal = self.clock.next_ordinal();
                self.write_scope = KvWriteScope::Drawn(Some(ordinal));
                ordinal
            }
            KvWriteScope::Closed => self.clock.next_ordinal(),
        }
    }

    /// Fold an ordinal a stored version carries into the clock, so a later
    /// write stamps above it.
    pub(in crate::engine::kv) fn observe_ordinal(&self, ordinal: i64) {
        self.clock.update_from_remote(ordinal);
    }
}

#[cfg(test)]
#[path = "write_scope_tests.rs"]
mod tests;
