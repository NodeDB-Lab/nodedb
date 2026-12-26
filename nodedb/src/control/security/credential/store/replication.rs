// SPDX-License-Identifier: BUSL-1.1

//! Cluster replication hooks for [`CredentialStore`].
//!
//! Powers the `CatalogEntry::PutUser` / `DropUser` pipeline.
//! Every method here is called from a specific point in the
//! replicated-DDL flow:
//!
//! - [`CredentialStore::prepare_user`] builds a complete
//!   [`StoredUser`] with fresh Argon2 hash + SCRAM salt +
//!   `user_id`, without touching the in-memory map or redb. The
//!   leader calls this before proposing the entry through raft.
//! - [`CredentialStore::prepare_user_update`] overlays changes on
//!   an existing user for `ALTER USER SET PASSWORD / SET ROLE`.
//! - [`CredentialStore::install_replicated_user`] upserts a
//!   `StoredUser` (computed on another node) into the in-memory
//!   cache, bumping `next_user_id` to stay ahead of replicated ids.
//! - [`CredentialStore::install_replicated_drop`] removes the
//!   in-memory record for `CatalogEntry::DropUser`.
//!
//! Password hashing + scram salt generation must happen on the
//! leader because followers cannot reproduce a random salt;
//! followers accept the leader's fully-computed `StoredUser`
//! verbatim.

use crate::types::TenantId;

use super::super::super::buses::SessionInvalidationReason;
use super::super::super::catalog::StoredUser;
use super::super::super::identity::Role;
use super::super::record::UserRecord;
use super::core::{CredentialStore, read_lock, write_lock};

impl CredentialStore {
    /// Build a `StoredUser` ready for replication via
    /// `CatalogEntry::PutUser`. Allocates a user_id, hashes the
    /// password (Argon2 + SCRAM salt), but does NOT insert
    /// into the in-memory map or write to redb — the applier does
    /// that on every node after the raft commit.
    pub fn prepare_user(
        &self,
        username: &str,
        password: &str,
        tenant_id: TenantId,
        roles: Vec<Role>,
    ) -> crate::Result<StoredUser> {
        if read_lock(&self.users).contains_key(username) {
            return Err(crate::Error::BadRequest {
                detail: format!("user '{username}' already exists"),
            });
        }
        self.prepare_new_user(username, password, tenant_id, roles)
    }

    /// Build a service-account `StoredUser` ready for replication via
    /// `CatalogEntry::PutUser`.
    pub fn prepare_service_account(
        &self,
        name: &str,
        tenant_id: TenantId,
        roles: Vec<Role>,
        accessible_databases: Vec<nodedb_types::id::DatabaseId>,
    ) -> crate::Result<StoredUser> {
        if read_lock(&self.users).contains_key(name) {
            return Err(crate::Error::BadRequest {
                detail: format!("user or service account '{name}' already exists"),
            });
        }
        self.prepare_new_service_account(name, tenant_id, roles, accessible_databases)
    }

    /// Build the updated `StoredUser` of committed service account `name`
    /// restricted to `databases`.
    pub fn prepare_service_account_databases(
        &self,
        name: &str,
        databases: Vec<nodedb_types::id::DatabaseId>,
    ) -> crate::Result<StoredUser> {
        let base = self.existing_active(name)?;
        self.prepare_service_account_databases_from(base, databases)
    }

    /// Build an updated `StoredUser` from committed user `username` with a
    /// new password and/or role set.
    pub fn prepare_user_update(
        &self,
        username: &str,
        new_password: Option<&str>,
        new_roles: Option<Vec<Role>>,
    ) -> crate::Result<StoredUser> {
        let base = self.existing_active(username)?;
        self.prepare_user_update_from(base, new_password, new_roles)
    }

    /// Build an updated `StoredUser` that sets `must_change_password`.
    pub fn prepare_set_must_change_password(
        &self,
        username: &str,
        required: bool,
    ) -> crate::Result<StoredUser> {
        let base = self.existing_active(username)?;
        Ok(self.prepare_set_must_change_password_from(base, required))
    }

    /// Build an updated `StoredUser` that sets `password_expires_at`.
    /// Pass `expires_at = 0` for "NEVER EXPIRES".
    pub fn prepare_set_password_expires_at(
        &self,
        username: &str,
        expires_at: u64,
    ) -> crate::Result<StoredUser> {
        let base = self.existing_active(username)?;
        Ok(self.prepare_set_password_expires_at_from(base, expires_at))
    }

    /// Build an updated `StoredUser` that sets `default_database_id`.
    pub fn prepare_set_default_database(
        &self,
        username: &str,
        database_id: u64,
    ) -> crate::Result<StoredUser> {
        let base = self.existing_active(username)?;
        Ok(self.prepare_set_default_database_from(base, database_id))
    }

    /// Install a replicated `StoredUser` into the in-memory cache and
    /// trigger bus publishes.
    ///
    /// `invalidation` carries the reason that the Raft proposer attached to
    /// the log entry (e.g. `RoleGranted`, `UserDropped`).  Pass `None` for
    /// plain `CREATE USER` entries where no open sessions exist.
    ///
    /// Uses poison-free cache locks, so a panic in a prior caller cannot stall
    /// Raft cache publication.
    pub fn install_replicated_user(
        &self,
        stored: &StoredUser,
        invalidation: Option<super::super::super::buses::SessionInvalidationReason>,
    ) {
        let record = UserRecord::from_stored(stored.clone());

        // Bump next_user_id to stay ahead of replicated ids.
        {
            let mut next = write_lock(&self.next_user_id);
            let min_next = stored.user_id.saturating_add(1);
            if min_next > *next {
                *next = min_next;
            }
        }

        // Redb was committed by the catalog applier (or the single-node
        // caller) before this cache installation. Do not write it again: a
        // second write would mutate `updated_at` and could overwrite a
        // conditional catalog-apply failure. Publish invalidation only after
        // the new cache value is visible to observers.
        let replaced = {
            let mut users = write_lock(&self.users);
            users.insert(stored.username.clone(), record)
        };
        let user_id = stored.user_id;
        // A bootstrap superuser can hold another id on this node. Its sessions
        // here opened under that id, so the change reaches them too.
        if let Some(local_id) = replaced.map(|r| r.user_id).filter(|id| *id != user_id) {
            self.bump_version(local_id);
            self.publish_user_mutation(local_id, stored.is_active, invalidation.clone());
        }
        self.bump_version(user_id);
        self.publish_user_mutation(user_id, stored.is_active, invalidation);
    }

    /// Remove a replicated dropped user from the in-memory cache and end its
    /// sessions.
    ///
    /// The catalog applier owns the redb delete: `apply::user::delete` runs ahead
    /// of this post-apply, and its error halts the applier at this entry. This
    /// step does no I/O, so it has no error to raise.
    pub fn install_replicated_drop(&self, username: &str) {
        let record = {
            let mut users = write_lock(&self.users);
            users.remove(username)
        };
        if let Some(record) = record {
            self.end_sessions_on_hard_revoke(
                record.user_id,
                &SessionInvalidationReason::UserDropped,
            );
            self.announce_user_gone(record.user_id);
        }
    }
}

#[cfg(test)]
#[path = "replication_tests.rs"]
mod tests;
