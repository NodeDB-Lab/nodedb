// SPDX-License-Identifier: BUSL-1.1

//! Auth user catalog operations (redb persistence for JIT-provisioned users).

use super::types::{AUTH_USERS, StoredAuthUser, SystemCatalog, catalog_err};
use redb::{ReadableDatabase, ReadableTable};

impl SystemCatalog {
    /// Insert or update a JIT-provisioned auth user.
    pub fn put_auth_user(&self, user: &StoredAuthUser) -> crate::Result<()> {
        let bytes =
            zerompk::to_msgpack_vec(user).map_err(|e| catalog_err("serialize auth user", e))?;
        let write_txn = self
            .db
            .begin_write()
            .map_err(|e| catalog_err("auth_users write txn", e))?;
        {
            let mut table = write_txn
                .open_table(AUTH_USERS)
                .map_err(|e| catalog_err("open auth_users", e))?;
            table
                .insert(user.id.as_str(), bytes.as_slice())
                .map_err(|e| catalog_err("insert auth user", e))?;
        }
        write_txn
            .commit()
            .map_err(|e| catalog_err("auth_users commit", e))?;
        Ok(())
    }

    /// Rewrite one auth user in a single write transaction.
    ///
    /// `plan` gets the stored row and returns the row to write, or `None` to
    /// write nothing. No other write lands between the read and the insert.
    pub fn rewrite_auth_user(
        &self,
        id: &str,
        plan: impl FnOnce(Option<StoredAuthUser>) -> Option<StoredAuthUser>,
    ) -> crate::Result<Option<StoredAuthUser>> {
        let write_txn = self
            .db
            .begin_write()
            .map_err(|e| catalog_err("auth_users write txn", e))?;
        let planned = {
            let mut table = write_txn
                .open_table(AUTH_USERS)
                .map_err(|e| catalog_err("open auth_users", e))?;
            let stored = match table.get(id).map_err(|e| catalog_err("get auth user", e))? {
                Some(val) => Some(
                    zerompk::from_msgpack::<StoredAuthUser>(val.value())
                        .map_err(|e| catalog_err("deserialize auth user", e))?,
                ),
                None => None,
            };
            let planned = plan(stored);
            if let Some(user) = &planned {
                let bytes = zerompk::to_msgpack_vec(user)
                    .map_err(|e| catalog_err("serialize auth user", e))?;
                table
                    .insert(id, bytes.as_slice())
                    .map_err(|e| catalog_err("insert auth user", e))?;
            }
            planned
        };
        write_txn
            .commit()
            .map_err(|e| catalog_err("auth_users commit", e))?;
        Ok(planned)
    }

    /// Get a single auth user by ID.
    pub fn get_auth_user(&self, id: &str) -> crate::Result<Option<StoredAuthUser>> {
        let read_txn = self
            .db
            .begin_read()
            .map_err(|e| catalog_err("auth_users read txn", e))?;
        let table = read_txn
            .open_table(AUTH_USERS)
            .map_err(|e| catalog_err("open auth_users", e))?;
        match table.get(id).map_err(|e| catalog_err("get auth user", e))? {
            Some(val) => {
                let user: StoredAuthUser = zerompk::from_msgpack(val.value())
                    .map_err(|e| catalog_err("deserialize auth user", e))?;
                Ok(Some(user))
            }
            None => Ok(None),
        }
    }

    /// Delete a JIT-provisioned auth user by ID.
    pub fn delete_auth_user(&self, id: &str) -> crate::Result<bool> {
        let write_txn = self
            .db
            .begin_write()
            .map_err(|e| catalog_err("auth_users write txn", e))?;
        let removed = {
            let mut table = write_txn
                .open_table(AUTH_USERS)
                .map_err(|e| catalog_err("open auth_users", e))?;
            table
                .remove(id)
                .map_err(|e| catalog_err("remove auth user", e))?
                .is_some()
        };
        write_txn
            .commit()
            .map_err(|e| catalog_err("auth_users commit", e))?;
        Ok(removed)
    }

    /// Load all JIT-provisioned auth users.
    pub fn load_all_auth_users(&self) -> crate::Result<Vec<StoredAuthUser>> {
        let read_txn = self
            .db
            .begin_read()
            .map_err(|e| catalog_err("auth_users read txn", e))?;
        let table = read_txn
            .open_table(AUTH_USERS)
            .map_err(|e| catalog_err("open auth_users", e))?;
        let mut users = Vec::new();
        let range = table
            .range(..)
            .map_err(|e| catalog_err("range auth_users", e))?;
        for item in range {
            let (key, value) = item.map_err(|e| catalog_err("read auth user", e))?;
            let user = zerompk::from_msgpack::<StoredAuthUser>(value.value())
                .map_err(|e| catalog_err(&format!("deserialize auth user '{}'", key.value()), e))?;
            users.push(user);
        }
        Ok(users)
    }
}

#[cfg(test)]
#[path = "auth_users_tests.rs"]
mod tests;
