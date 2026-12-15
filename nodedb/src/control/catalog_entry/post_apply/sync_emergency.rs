// SPDX-License-Identifier: BUSL-1.1

//! Synchronous in-memory updates for the emergency lockdown, recovery key and
//! ban list entries.

use std::sync::Arc;

use crate::control::catalog_entry::entry::CatalogEntry;
use crate::control::state::SharedState;

/// Apply an emergency or ban list entry to this node's in-memory state.
pub(super) fn apply(entry: &CatalogEntry, shared: &Arc<SharedState>) {
    match entry {
        CatalogEntry::PutEmergencyLockdown {
            reason,
            set_by,
            set_at_ms,
        } => {
            shared
                .emergency
                .install_persistent(reason, set_by, *set_at_ms);
        }
        CatalogEntry::ClearEmergencyLockdown => {
            shared.emergency.unlock();
        }
        CatalogEntry::PutRecoveryKey { .. } | CatalogEntry::ClearRecoveryKey => {
            // no-op: the key is read from the catalog row at each unlock.
        }
        CatalogEntry::PutBlacklistEntry {
            key,
            kind,
            reason,
            created_by,
            created_at,
            expires_at,
            kill_sessions,
        } => {
            use crate::control::security::blacklist::store::BlacklistEntry;
            use crate::control::security::sessions::KillReason;
            shared.blacklist.install(BlacklistEntry {
                key: key.clone(),
                kind: kind.clone(),
                reason: reason.clone(),
                created_by: created_by.clone(),
                created_at: *created_at,
                expires_at: *expires_at,
            });
            if *kill_sessions {
                if let Some(user_id) = key.strip_prefix("user:") {
                    shared
                        .session_registry
                        .kill_sessions_for_blacklisted_user(user_id, KillReason::AdminKill);
                } else {
                    shared
                        .session_registry
                        .kill_sessions_for_ip(KillReason::AdminKill, |ip| {
                            shared.blacklist.check_ip(ip).is_some()
                        });
                }
            }
        }
        CatalogEntry::DeleteBlacklistEntry { key } => {
            shared.blacklist.forget(key);
        }
        _ => {}
    }
}
