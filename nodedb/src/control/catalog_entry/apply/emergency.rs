// SPDX-License-Identifier: BUSL-1.1

//! Apply the emergency lockdown catalog entries to `SystemCatalog` redb.

use crate::control::catalog_entry::entry::CatalogEntry;
use crate::control::security::catalog::SystemCatalog;
use crate::control::security::catalog::emergency::{StoredEmergencyLockdown, StoredRecoveryKey};

/// Apply an emergency or ban list entry: a lockdown, a recovery key or a
/// blacklist row.
pub fn apply(entry: &CatalogEntry, catalog: &SystemCatalog) -> crate::Result<()> {
    match entry {
        CatalogEntry::PutEmergencyLockdown {
            reason,
            set_by,
            set_at_ms,
        } => put(reason, set_by, *set_at_ms, catalog),
        CatalogEntry::ClearEmergencyLockdown => clear(catalog),
        CatalogEntry::PutRecoveryKey {
            hash,
            set_by,
            set_at_ms,
        } => put_recovery_key(hash, set_by, *set_at_ms, catalog),
        CatalogEntry::ClearRecoveryKey => clear_recovery_key(catalog),
        CatalogEntry::PutBlacklistEntry {
            key,
            kind,
            reason,
            created_by,
            created_at,
            expires_at,
            ..
        } => {
            catalog.put_blacklist_entry(&crate::control::security::catalog::StoredBlacklistEntry {
                key: key.clone(),
                kind: kind.clone(),
                reason: reason.clone(),
                created_by: created_by.clone(),
                created_at: *created_at,
                expires_at: *expires_at,
            })
        }
        CatalogEntry::DeleteBlacklistEntry { key } => {
            catalog.delete_blacklist_entry(key).map(|_| ())
        }
        other => Err(crate::Error::Internal {
            detail: format!("emergency apply: not an emergency entry: {}", other.kind()),
        }),
    }
}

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

/// Apply a `PutRecoveryKey` entry.
pub fn put_recovery_key(
    hash: &str,
    set_by: &str,
    set_at_ms: u64,
    catalog: &SystemCatalog,
) -> crate::Result<()> {
    catalog.put_recovery_key(&StoredRecoveryKey {
        hash: hash.to_string(),
        set_by: set_by.to_string(),
        set_at_ms,
    })
}

/// Apply a `ClearRecoveryKey` entry.
pub fn clear_recovery_key(catalog: &SystemCatalog) -> crate::Result<()> {
    catalog.clear_recovery_key()
}
