// SPDX-License-Identifier: BUSL-1.1

//! Lock guard for the shared `AuditLog` that exports recorded entries after it unlocks.

use std::ops::{Deref, DerefMut};
use std::sync::{Arc, Mutex, MutexGuard};

use super::entry::AuditEntry;
use super::export_sink::AuditExportSink;
use super::log::AuditLog;

/// Exclusive access to the shared `AuditLog`.
///
/// On drop it moves the entries recorded meanwhile out of the log.
/// Fields drop in declaration order, so the lock releases before `export` runs.
/// So export never runs under the audit lock.
/// An entry recorded under a plain `Mutex::lock` is exported by the next drop of this guard.
pub struct AuditLogGuard<'a> {
    guard: MutexGuard<'a, AuditLog>,
    export: PendingExport,
}

/// Entries waiting for export. Its drop hands them to the sink.
#[derive(Default)]
struct PendingExport {
    entries: Vec<AuditEntry>,
    sink: Option<Arc<dyn AuditExportSink>>,
}

impl Drop for PendingExport {
    fn drop(&mut self) {
        if let Some(sink) = self.sink.take() {
            for entry in self.entries.drain(..) {
                sink.export(entry);
            }
        }
    }
}

/// Lock `audit`. A poisoned lock still yields the log, because dropping a security event is worse.
pub fn lock_audit_log(audit: &Mutex<AuditLog>) -> AuditLogGuard<'_> {
    let guard = match audit.lock() {
        Ok(guard) => guard,
        Err(poisoned) => {
            tracing::warn!("audit log mutex poisoned, recovering");
            poisoned.into_inner()
        }
    };
    AuditLogGuard {
        guard,
        export: PendingExport::default(),
    }
}

impl Deref for AuditLogGuard<'_> {
    type Target = AuditLog;

    fn deref(&self) -> &AuditLog {
        &self.guard
    }
}

impl DerefMut for AuditLogGuard<'_> {
    fn deref_mut(&mut self) -> &mut AuditLog {
        &mut self.guard
    }
}

impl Drop for AuditLogGuard<'_> {
    fn drop(&mut self) {
        let (entries, sink) = self.guard.take_export_pending();
        self.export = PendingExport { entries, sink };
    }
}

#[cfg(test)]
#[path = "guard_tests.rs"]
mod tests;
