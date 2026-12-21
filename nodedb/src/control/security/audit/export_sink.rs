// SPDX-License-Identifier: BUSL-1.1

//! Export target every recorded audit entry is handed to, whichever path recorded it.

use super::entry::AuditEntry;
use crate::control::security::siem::SiemExporter;

/// Export target for recorded audit entries.
///
/// `AuditLog` copies an entry for export only while [`Self::is_active`] holds.
/// So an inactive sink costs one check per entry and no clone.
/// The copies reach [`Self::export`] after the audit lock is released.
pub trait AuditExportSink: Send + Sync {
    /// Whether the sink takes entries now.
    fn is_active(&self) -> bool;
    /// Take one recorded entry.
    fn export(&self, entry: AuditEntry);
}

impl AuditExportSink for SiemExporter {
    fn is_active(&self) -> bool {
        self.is_configured()
    }

    fn export(&self, entry: AuditEntry) {
        if entry.event.is_auth_event() {
            self.push_auth(entry);
        } else {
            self.push_audit(entry);
        }
    }
}

#[cfg(test)]
#[path = "export_sink_tests.rs"]
mod tests;
