// SPDX-License-Identifier: BUSL-1.1

//! The journal window of a task that gives the core back before it ends.
//!
//! A journalled task runs with the sparse and edge stores deferred and its
//! events held (see `super::write_set_journal`). A task that leaves the core
//! part way takes its window with it: [`CoreLoop::suspend_journal`] lifts the
//! deferral and empties the journal slots, so a task that runs meanwhile
//! commits durably, sends its events directly, and opens its own journal.
//! The window returns as it stood once `check_journal_resume` passes
//! (`restore_journal`), as `CoreLoop::enter_install` returns it.
//!
//! A window leaves only with every commit of it persisted. A deferred commit
//! left behind becomes durable with the next task's commit, or falls to a
//! seal meant for another task. Either refusal seals both stores and
//! fail-stops the core.

use super::CoreLoop;
use super::fail_stop::FailStopCause;
use super::held_events::HeldEvents;
use super::write_set_journal::RunningJournal;

/// A journal window out of the core: the journal slots and which stores
/// deferred.
pub(in crate::data::executor) struct SuspendedJournal {
    running: Option<RunningJournal>,
    held_events: Option<HeldEvents>,
    sparse_deferred: bool,
    edge_deferred: bool,
}

/// Why a journal window cannot leave or return to the core.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub(crate) enum JournalSuspendError {
    /// A store holds a deferred commit no durable commit persisted.
    #[error("the {store} store holds a deferred commit that no durable commit persisted")]
    Unpersisted { store: &'static str },
    /// Another task's journal window is open on the core.
    #[error("another task's journal window is open on the core")]
    Occupied,
}

impl CoreLoop {
    /// Whether a journal window is open on the core: a journal slot holds a
    /// task's journal, or a store defers.
    pub(in crate::data::executor) fn has_journal_window(&self) -> bool {
        self.write_set_journal.running.is_some()
            || self.write_set_journal.held_events.is_some()
            || self.sparse.db().is_deferred()
            || self.edge_store.db().is_deferred()
    }

    /// Take the journal window out of the core. The stores stop deferring,
    /// and the journal slots are empty until the window returns.
    pub(in crate::data::executor) fn suspend_journal(
        &mut self,
    ) -> Result<SuspendedJournal, JournalSuspendError> {
        if let Some(store) = self.unpersisted_store() {
            return Err(self.leak_journal_window(JournalSuspendError::Unpersisted { store }));
        }
        // `defer` raises both flags, and only a resolve lowers the
        // unresolved one. A deferred store is therefore unresolved, and
        // `defer` on resume restores both flags. A store that is not
        // deferred stays as it is.
        let sparse_deferred = self.sparse.db().is_deferred();
        if sparse_deferred {
            self.sparse.db().resume();
            self.sparse.db().resolve_journal();
        }
        let edge_deferred = self.edge_store.db().is_deferred();
        if edge_deferred {
            self.edge_store.db().resume();
            self.edge_store.db().resolve_journal();
        }
        Ok(SuspendedJournal {
            running: self.write_set_journal.running.take(),
            held_events: self.write_set_journal.held_events.take(),
            sparse_deferred,
            edge_deferred,
        })
    }

    /// Whether a journal window can return: the core holds no other window,
    /// and every commit since the suspend is persisted. A refusal seals both
    /// stores and fail-stops the core.
    pub(super) fn check_journal_resume(&mut self) -> Result<(), JournalSuspendError> {
        if self.has_journal_window() {
            return Err(self.leak_journal_window(JournalSuspendError::Occupied));
        }
        if let Some(store) = self.unpersisted_store() {
            return Err(self.leak_journal_window(JournalSuspendError::Unpersisted { store }));
        }
        Ok(())
    }

    /// Put `suspended` back. [`Self::check_journal_resume`] passed.
    pub(super) fn restore_journal(&mut self, suspended: SuspendedJournal) {
        if suspended.sparse_deferred {
            self.sparse.db().defer();
        }
        if suspended.edge_deferred {
            self.edge_store.db().defer();
        }
        self.write_set_journal.running = suspended.running;
        self.write_set_journal.held_events = suspended.held_events;
    }

    /// The first store that holds an unpersisted deferred commit.
    fn unpersisted_store(&self) -> Option<&'static str> {
        if self.sparse.db().has_unpersisted() {
            Some("sparse")
        } else if self.edge_store.db().has_unpersisted() {
            Some("edge")
        } else {
            None
        }
    }

    /// Seal both stores and stop the core: `error` leaks one task's window
    /// into another's. The seal keeps a leaked commit off disk, a normal
    /// close included.
    fn leak_journal_window(&mut self, error: JournalSuspendError) -> JournalSuspendError {
        self.sparse.db().seal();
        self.edge_store.db().seal();
        self.fail_stop_core(FailStopCause::JournalWindowLeaked, &error.to_string());
        error
    }
}

#[cfg(test)]
#[path = "journal_context_tests.rs"]
mod tests;
