// SPDX-License-Identifier: BUSL-1.1

//! In-place edits of one auth user record.

use std::time::{SystemTime, UNIX_EPOCH};

use super::{AuthUserRecord, AuthUserStore};
use crate::control::security::catalog::StoredAuthUser;

impl AuthUserStore {
    /// Edit the durable record of `id` and cache the result. Returns whether
    /// the record exists.
    ///
    /// The stored row is the base, so a replicated change the cache does not
    /// hold yet survives.
    pub(crate) fn update_with(
        &self,
        id: &str,
        edit: impl FnOnce(&mut AuthUserRecord),
    ) -> crate::Result<bool> {
        let mut users = self.users.write();
        let cached = users.get(id).cloned();
        let stored = match &self.catalog {
            Some(catalog) => catalog.rewrite_auth_user(id, |row| {
                let mut record = row.as_ref().map(AuthUserRecord::from_stored)?;
                edit(&mut record);
                Some(record.to_stored())
            })?,
            None => cached.map(|mut record| {
                edit(&mut record);
                record.to_stored()
            }),
        };
        let Some(stored) = stored else {
            return Ok(false);
        };
        users.insert(id.to_string(), AuthUserRecord::from_stored(&stored));
        Ok(true)
    }

    /// [`Self::update_with`] that creates the record from `init` when there is
    /// none. Returns the record written.
    pub(crate) fn update_or_insert_with(
        &self,
        id: &str,
        init: impl FnOnce() -> AuthUserRecord,
        edit: impl FnOnce(&mut AuthUserRecord),
    ) -> crate::Result<StoredAuthUser> {
        let mut users = self.users.write();
        let cached = users.get(id).cloned();
        let plan = |row: Option<StoredAuthUser>| {
            let mut record = row
                .as_ref()
                .map(AuthUserRecord::from_stored)
                .or(cached)
                .unwrap_or_else(init);
            edit(&mut record);
            record.to_stored()
        };
        let stored = match &self.catalog {
            Some(catalog) => {
                let mut written = None;
                catalog.rewrite_auth_user(id, |row| {
                    let stored = plan(row);
                    written = Some(stored.clone());
                    Some(stored)
                })?;
                written.ok_or_else(|| crate::Error::Internal {
                    detail: format!("auth user '{id}' rewrite planned no row"),
                })?
            }
            None => plan(None),
        };
        users.insert(id.to_string(), AuthUserRecord::from_stored(&stored));
        Ok(stored)
    }

    /// Update the `last_seen` timestamp for a user.
    pub fn touch(&self, id: &str) -> crate::Result<()> {
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_secs();
        // A failed timestamp write does not fail the request.
        let _ = self.update_with(id, |user| user.last_seen = now);
        Ok(())
    }
}
