// SPDX-License-Identifier: BUSL-1.1

//! The ambient core state a batched install holds for its whole run, out
//! of the core and back.
//!
//! While its arms run, an install keeps state on the core that every write
//! reads: its apply scope, the task's record scope, its KV write scope,
//! its record stamp, and the task's journal window. The KV write scope
//! leaves whole, an enclosing scope the install joined included.
//! [`CoreLoop::leave_install`] takes all of it out and leaves the core as
//! it stands between tasks. [`CoreLoop::enter_install`] puts it back.

use crate::data::executor::handlers::transaction::redo_apply::RedoApplyScope;
use crate::engine::kv::engine::SuspendedKvScope;

use super::CoreLoop;
use super::apply_scope::ApplyScope;
use super::journal_context::{JournalSuspendError, SuspendedJournal};
use super::write_note::RecordStamps;

/// An install's ambient core state, out of the core.
pub(in crate::data::executor) struct InstallContext {
    /// The arms' apply scope. `None` once the arms ran.
    scope: Option<RedoApplyScope>,
    /// The record scope the task's apply set: its ordinals, its journaled
    /// flag, and the version keys it forces.
    apply_scope: ApplyScope,
    /// Whatever KV write scope is open: the install's, or one an enclosing
    /// apply opened around it, as a Calvin slice opens its fixed ordinal.
    /// The guards stay with whoever opened the scopes.
    kv: SuspendedKvScope,
    /// The stamp each write of the record takes.
    stamps: RecordStamps,
    /// The task's journal window, empty when the task opened none.
    journal: SuspendedJournal,
}

/// Why an install's ambient state cannot return to the core, with the state
/// it holds. The core fail-stopped.
pub(in crate::data::executor) struct InstallEnterRefused {
    pub(in crate::data::executor) error: JournalSuspendError,
    pub(in crate::data::executor) context: Box<InstallContext>,
}

impl CoreLoop {
    /// Take the install's ambient state out of the core: its apply scope,
    /// the task's record scope, every open KV write scope, its record
    /// stamp, and the task's journal window. The core then stands as it
    /// stands between tasks. `Err` when the journal window cannot leave:
    /// nothing moved, and the core fail-stopped.
    pub(in crate::data::executor) fn leave_install(
        &mut self,
    ) -> Result<InstallContext, JournalSuspendError> {
        let journal = self.suspend_journal()?;
        Ok(InstallContext {
            scope: self.redo_apply.scope.take(),
            apply_scope: std::mem::take(&mut self.apply_scope),
            kv: self.kv_engine.suspend_write_scope(),
            stamps: std::mem::take(&mut self.record_stamps),
            journal,
        })
    }

    /// Put `context` back as it stood at [`Self::leave_install`]. `Err`
    /// when the journal window cannot return: the core holds another
    /// window, or a commit since the leave is unpersisted. Nothing moved,
    /// the core fail-stopped, and the refusal carries `context` back.
    pub(in crate::data::executor) fn enter_install(
        &mut self,
        context: InstallContext,
    ) -> Result<(), InstallEnterRefused> {
        if let Err(error) = self.check_journal_resume() {
            return Err(InstallEnterRefused {
                error,
                context: Box::new(context),
            });
        }
        let InstallContext {
            scope,
            apply_scope,
            kv,
            stamps,
            journal,
        } = context;
        self.restore_journal(journal);
        self.redo_apply.scope = scope;
        self.apply_scope = apply_scope;
        self.kv_engine.resume_write_scope(kv);
        self.record_stamps.absorb(stamps);
        Ok(())
    }
}

#[cfg(test)]
#[path = "install_context_tests.rs"]
mod tests;
