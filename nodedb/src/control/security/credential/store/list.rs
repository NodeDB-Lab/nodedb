// SPDX-License-Identifier: BUSL-1.1

//! Read-only accessors: list users, check emptiness, expose the
//! underlying `SystemCatalog`.

use std::collections::HashMap;

use super::super::super::buses::SessionInvalidationReason;
use super::super::super::catalog::SystemCatalog;
use super::super::record::{UserRecord, validate_stored_user_credentials};
use super::core::{CredentialStore, read_lock, write_lock};

impl CredentialStore {
    /// List all active users with full details (for SHOW USERS).
    pub fn list_user_details(&self) -> Vec<UserRecord> {
        let users = read_lock(&self.users);
        users.values().filter(|u| u.is_active).cloned().collect()
    }

    /// List ALL user records (active and inactive). Used by the
    /// recovery verifier for a complete redb↔memory comparison.
    pub fn list_all_user_details(&self) -> Vec<UserRecord> {
        let users = read_lock(&self.users);
        users.values().cloned().collect()
    }

    /// Reload all users from the given catalog into the in-memory cache.
    /// Used by the recovery verifier repair path and by a metadata image
    /// install.
    ///
    /// The next user id never moves down. It rises to the catalog's counter
    /// and past every loaded user id, so a user the catalog gained never
    /// shares an id with the next local `CREATE USER`.
    pub fn reload_from_catalog(&self, catalog: &SystemCatalog) -> crate::Result<()> {
        let stored_users = catalog.load_all_users()?;
        let mut floor = catalog.load_next_user_id()?;
        let mut replacement = HashMap::with_capacity(stored_users.len());
        for stored in stored_users {
            validate_stored_user_credentials(&stored, &self.argon2_config)?;
            floor = floor.max(stored.user_id.saturating_add(1));
            let record = UserRecord::from_stored(stored);
            replacement.insert(record.username.clone(), record);
        }

        let changes = {
            let mut users = write_lock(&self.users);
            let changes = reload_changes(&users, &replacement);
            *users = replacement;
            changes
        };
        {
            let mut next = write_lock(&self.next_user_id);
            *next = (*next).max(floor);
        }
        // Applied once the new records are visible, as a replicated apply does.
        // A node that catches up through an image applies no user entry, so a
        // revoke inside the image takes effect here.
        for dropped in changes.dropped {
            self.end_sessions_on_hard_revoke(dropped, &SessionInvalidationReason::UserDropped);
            self.announce_user_gone(dropped);
        }
        for changed in changes.changed {
            self.bump_version(changed.user_id);
            self.publish_user_mutation(
                changed.user_id,
                changed.is_active,
                Some(SessionInvalidationReason::RoleAltered),
            );
        }
        Ok(())
    }

    /// List all active usernames.
    pub fn list_users(&self) -> Vec<String> {
        let users = read_lock(&self.users);
        users
            .values()
            .filter(|u| u.is_active)
            .map(|u| u.username.clone())
            .collect()
    }

    /// Check if any users exist.
    pub fn is_empty(&self) -> bool {
        read_lock(&self.users).is_empty()
    }

    /// Access the underlying system catalog (for API key persistence
    /// and other subsystems that piggyback on the same redb).
    pub fn catalog(&self) -> &SystemCatalog {
        &self.catalog
    }
}

/// What a catalog reload changes for open sessions.
struct ReloadChanges {
    /// Users the reload removes. A same-name user under a new id counts: the
    /// old id's sessions must not inherit the new user.
    dropped: Vec<u64>,
    /// Users whose record the reload changes.
    changed: Vec<ChangedUser>,
}

struct ChangedUser {
    user_id: u64,
    is_active: bool,
}

fn reload_changes(
    before: &HashMap<String, UserRecord>,
    after: &HashMap<String, UserRecord>,
) -> ReloadChanges {
    let mut changes = ReloadChanges {
        dropped: Vec::new(),
        changed: Vec::new(),
    };
    for old in before.values() {
        match after.get(&old.username) {
            Some(new) if new.user_id == old.user_id => {
                if new.is_active != old.is_active
                    || new.updated_at != old.updated_at
                    || new.roles != old.roles
                {
                    changes.changed.push(ChangedUser {
                        user_id: new.user_id,
                        is_active: new.is_active,
                    });
                }
            }
            Some(_) | None => changes.dropped.push(old.user_id),
        }
    }
    changes
}

#[cfg(test)]
#[path = "list_tests.rs"]
mod tests;
