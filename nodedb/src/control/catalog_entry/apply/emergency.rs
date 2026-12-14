// SPDX-License-Identifier: BUSL-1.1

//! Apply the emergency lockdown catalog entries to `SystemCatalog` redb.

use crate::control::security::catalog::SystemCatalog;
use crate::control::security::catalog::emergency::StoredEmergencyLockdown;

/// Apply a `PutEmergencyLockdown` entry.
pub fn put(
    reason: &str,
    set_by: &str,
    set_at_ms: u64,
    catalog: &SystemCatalog,
) -> crate::Result<()> {
    catalog.put_emergency_lockdown(&StoredEmergencyLockdown {
        reason: reason.to_string(),
        set_by: set_by.to_string(),
        set_at_ms,
    })
}

/// Apply a `ClearEmergencyLockdown` entry.
pub fn clear(catalog: &SystemCatalog) -> crate::Result<()> {
    catalog.clear_emergency_lockdown()
}
