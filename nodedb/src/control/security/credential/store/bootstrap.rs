// SPDX-License-Identifier: BUSL-1.1

//! Durable bootstrap of the configured superuser.

use rand::RngExt;

use crate::control::security::identity::Role;
use crate::control::security::time::now_secs;
use crate::types::TenantId;

use super::super::hash::{
    compute_scram_salted_password, generate_scram_salt, hash_password_argon2,
};
use super::super::record::UserRecord;
use super::core::{
    CredentialStore, PasswordPrincipal, read_lock, validate_password_assignment, write_lock,
};

impl CredentialStore {
    /// Bootstrap the configured superuser with password credentials.
    ///
    /// Existing regular users retain their stable identity while their password
    /// material is replaced. Service accounts cannot be promoted into an
    /// interactive superuser.
    pub fn bootstrap_superuser(&self, username: &str, password: &str) -> crate::Result<()> {
        let (observed_user_id, principal) = {
            let users = read_lock(&self.users);
            match users.get(username) {
                Some(record) => (
                    Some(record.user_id),
                    PasswordPrincipal::Existing {
                        is_service_account: record.is_service_account,
                    },
                ),
                None => (None, PasswordPrincipal::New),
            }
        };
        validate_password_assignment(password, principal)?;

        let salt = generate_scram_salt()?;
        let scram_salted_password = compute_scram_salted_password(password, &salt);
        let password_hash = hash_password_argon2(password, &self.argon2_config)?;

        let mut users = write_lock(&self.users);

        if observed_user_id.is_some() && !users.contains_key(username) {
            return Err(changed_during_bootstrap(username));
        }
        if observed_user_id.is_none() && users.contains_key(username) {
            return Err(changed_during_bootstrap(username));
        }

        if let Some(existing) = users.get(username) {
            if Some(existing.user_id) != observed_user_id {
                return Err(changed_during_bootstrap(username));
            }
            validate_password_assignment(
                password,
                PasswordPrincipal::Existing {
                    is_service_account: existing.is_service_account,
                },
            )?;

            let mut candidate = existing.clone();
            candidate.password_hash = password_hash;
            candidate.scram_salt = salt;
            candidate.scram_salted_password = scram_salted_password;
            candidate.is_superuser = true;
            candidate.is_active = true;
            candidate.must_change_password = false;
            candidate.password_changed_at = now_secs();
            if !candidate.roles.contains(&Role::Superuser) {
                candidate.roles.push(Role::Superuser);
            }
            self.persist_user(&mut candidate)?;
            users.insert(username.to_string(), candidate);
        } else {
            let mut next_user_id = write_lock(&self.next_user_id);
            let user_id = (*next_user_id).max(self.catalog.load_next_user_id()?);
            let following_user_id = user_id.checked_add(1).ok_or_else(|| crate::Error::Config {
                detail: "user ID space exhausted".into(),
            })?;
            let now = now_secs();
            let mut record = UserRecord {
                user_id,
                username: username.to_string(),
                tenant_id: TenantId::new(0),
                password_hash,
                scram_salt: salt,
                scram_salted_password,
                roles: vec![Role::Superuser],
                is_superuser: true,
                is_active: true,
                is_service_account: false,
                created_at: now,
                updated_at: now,
                password_expires_at: self.compute_expiry(),
                must_change_password: false,
                password_changed_at: now,
                default_database_id: 0,
                accessible_databases: vec![],
                superuser_since: 0,
            };
            self.persist_new_user_with_next_id(&mut record, following_user_id)?;
            *next_user_id = following_user_id;
            users.insert(username.to_string(), record);
        }

        Ok(())
    }

    /// Materialize the configured trust-mode superuser as a durable identity.
    ///
    /// The generated secret is deliberately never returned or logged. It only
    /// supplies structurally valid password and SCRAM material so the principal
    /// remains catalog-valid if the node restarts. Password-mode bootstrap
    /// replaces that material before password listeners start.
    pub fn bootstrap_trust_superuser(&self, username: &str) -> crate::Result<()> {
        let mut configured_name = write_lock(&self.trust_superuser_name);
        if let Some(existing_name) = configured_name.as_deref()
            && existing_name != username
        {
            return Err(crate::Error::Config {
                detail: format!(
                    "trust superuser is already configured as '{existing_name}', not '{username}'"
                ),
            });
        }

        let observed_user_id = {
            let users = read_lock(&self.users);
            match users.get(username) {
                Some(record) if record.is_service_account => {
                    return Err(service_account_bootstrap_error(username));
                }
                Some(record) => Some(record.user_id),
                None => None,
            }
        };

        if let Some(observed_user_id) = observed_user_id {
            let mut users = write_lock(&self.users);
            let existing = users
                .get(username)
                .ok_or_else(|| changed_during_bootstrap(username))?;
            if existing.user_id != observed_user_id {
                return Err(changed_during_bootstrap(username));
            }
            if existing.is_service_account {
                return Err(service_account_bootstrap_error(username));
            }

            let role_missing = !existing.roles.contains(&Role::Superuser);
            if existing.is_active && existing.is_superuser && !role_missing {
                *configured_name = Some(username.to_string());
                return Ok(());
            }
            let mut candidate = existing.clone();
            candidate.is_active = true;
            candidate.is_superuser = true;
            if role_missing {
                candidate.roles.push(Role::Superuser);
            }
            self.persist_user(&mut candidate)?;
            users.insert(username.to_string(), candidate);
            *configured_name = Some(username.to_string());
            return Ok(());
        }

        let secret = generate_internal_trust_secret();
        let salt = generate_scram_salt()?;
        let scram_salted_password = compute_scram_salted_password(&secret, &salt);
        let password_hash = hash_password_argon2(&secret, &self.argon2_config)?;

        let mut users = write_lock(&self.users);
        if users.contains_key(username) {
            return Err(changed_during_bootstrap(username));
        }

        let mut next_user_id = write_lock(&self.next_user_id);
        let user_id = (*next_user_id).max(self.catalog.load_next_user_id()?);
        let following_user_id = user_id.checked_add(1).ok_or_else(|| crate::Error::Config {
            detail: "user ID space exhausted".into(),
        })?;
        let now = now_secs();
        let mut record = UserRecord {
            user_id,
            username: username.to_string(),
            tenant_id: TenantId::new(1),
            password_hash,
            scram_salt: salt,
            scram_salted_password,
            roles: vec![Role::Superuser],
            is_superuser: true,
            is_active: true,
            is_service_account: false,
            created_at: now,
            updated_at: now,
            password_expires_at: 0,
            must_change_password: false,
            password_changed_at: now,
            default_database_id: 0,
            accessible_databases: vec![],
            superuser_since: 0,
        };
        self.persist_new_user_with_next_id(&mut record, following_user_id)?;
        *next_user_id = following_user_id;
        users.insert(username.to_string(), record);
        *configured_name = Some(username.to_string());
        Ok(())
    }

    /// Return the durable principal configured for trust-mode auto-authentication.
    pub fn configured_trust_superuser(&self) -> crate::Result<Option<String>> {
        Ok(read_lock(&self.trust_superuser_name).clone())
    }
}

fn generate_internal_trust_secret() -> String {
    const ALPHABET: &[u8] = b"abcdefghijkmnopqrstuvwxyzABCDEFGHJKLMNPQRSTUVWXYZ23456789";
    let mut rng = rand::rng();
    (0..48)
        .map(|_| ALPHABET[rng.random_range(0..ALPHABET.len())] as char)
        .collect()
}

fn changed_during_bootstrap(username: &str) -> crate::Error {
    crate::Error::BadRequest {
        detail: format!("user '{username}' changed while credentials were being prepared"),
    }
}

fn service_account_bootstrap_error(username: &str) -> crate::Error {
    crate::Error::BadRequest {
        detail: format!("cannot bootstrap service account '{username}' as superuser"),
    }
}

#[cfg(test)]
#[path = "bootstrap_tests.rs"]
mod tests;
