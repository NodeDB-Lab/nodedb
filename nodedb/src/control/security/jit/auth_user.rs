// SPDX-License-Identifier: BUSL-1.1

//! JIT-provisioned auth user store: in-memory cache + redb persistence.
//!
//! Manages `_system.auth_users` records for externally-authenticated users.
//! Users are auto-created on first JWT authentication when JIT provisioning
//! is enabled. No passwords stored — these users authenticate exclusively
//! via external providers (JWT/OIDC).

use std::collections::HashMap;
use std::time::{SystemTime, UNIX_EPOCH};

use parking_lot::RwLock;

use tracing::info;

use crate::control::security::auth_context::AuthStatus;
use crate::control::security::catalog::{StoredAuthUser, SystemCatalog};

/// Provider label used when storing local/escalated accounts in `_system.auth_users`.
pub const LOCAL_PROVIDER: &str = "local";

/// Canonical namespaced key `(tenant_id, provider_or_local, subject_id)`.
///
/// Encodes the byte length of the provider before `provider` so URL issuers or
/// subjects containing `:` cannot collide across tenant or provider boundaries.
pub fn namespaced_auth_user_key(
    tenant_id: u64,
    provider_or_local: &str,
    subject_id: &str,
) -> String {
    let provider = if provider_or_local.is_empty() {
        LOCAL_PROVIDER
    } else {
        provider_or_local
    };
    format!("{tenant_id}:{}:{provider}:{subject_id}", provider.len())
}

/// Extract `(tenant_id, provider, subject_id)` from a canonical key.
pub fn parse_namespaced_key(key: &str) -> Option<(u64, &str, &str)> {
    let (tenant_str, rest) = key.split_once(':')?;
    let tenant_id: u64 = tenant_str.parse().ok()?;
    let (len_str, after_len) = rest.split_once(':')?;
    let prov_len: usize = len_str.parse().ok()?;
    let provider = after_len.get(..prov_len)?;
    let tail = after_len.get(prov_len..)?;
    let subject_id = tail.strip_prefix(':')?;
    Some((tenant_id, provider, subject_id))
}

/// In-memory auth user record.
#[derive(Debug, Clone)]
pub struct AuthUserRecord {
    /// Unique identifier (from JWT `sub` or `user_id` claim).
    pub id: String,
    /// Username (display name).
    pub username: String,
    /// Email address.
    pub email: String,
    /// Tenant this user belongs to.
    pub tenant_id: u64,
    /// Identity provider name.
    pub provider: String,
    /// First authentication timestamp.
    pub first_seen: u64,
    /// Most recent authentication timestamp.
    pub last_seen: u64,
    /// Whether this user is active.
    pub is_active: bool,
    /// Account status.
    pub status: AuthStatus,
    /// External-only (no local password).
    pub is_external: bool,
    /// Last synced JWT claims.
    pub synced_claims: HashMap<String, String>,
    /// How many times auto-escalation has suspended this account.
    pub escalation_suspensions: u32,
}

impl AuthUserRecord {
    pub fn from_stored(s: &StoredAuthUser) -> Self {
        let status = AuthStatus::from_claim_str(&s.status);
        Self {
            id: s.id.clone(),
            username: s.username.clone(),
            email: s.email.clone(),
            tenant_id: s.tenant_id,
            provider: s.provider.clone(),
            first_seen: s.first_seen,
            last_seen: s.last_seen,
            is_active: s.is_active && status.is_active_for_session(),
            status,
            is_external: s.is_external,
            synced_claims: s.synced_claims.clone(),
            escalation_suspensions: s.escalation_suspensions,
        }
    }

    pub fn to_stored(&self) -> StoredAuthUser {
        StoredAuthUser {
            id: self.id.clone(),
            username: self.username.clone(),
            email: self.email.clone(),
            tenant_id: self.tenant_id,
            provider: self.provider.clone(),
            first_seen: self.first_seen,
            last_seen: self.last_seen,
            is_active: self.is_active,
            status: self.status.to_string(),
            is_external: self.is_external,
            synced_claims: self.synced_claims.clone(),
            escalation_suspensions: self.escalation_suspensions,
        }
    }
}

/// An auto-escalation verdict to install on an auth-user record.
pub struct EscalationVerdict {
    /// Namespaced auth-user key `(tenant_id, provider_or_local, subject_id)`.
    pub user_id: String,
    /// Username, used when the record has to be created.
    pub username: String,
    /// Tenant, used when the record has to be created.
    pub tenant_id: crate::types::TenantId,
    /// Provider or `"local"`, used when the record has to be created.
    pub provider: String,
    /// Status the account is moved to.
    pub status: AuthStatus,
    /// Durable suspension count backing the ban ladder.
    pub suspensions: u32,
}

/// Thread-safe auth user store.
pub struct AuthUserStore {
    /// id → AuthUserRecord.
    users: RwLock<HashMap<String, AuthUserRecord>>,
    /// Optional catalog for persistence.
    catalog: Option<SystemCatalog>,
}

impl AuthUserStore {
    /// Create an in-memory-only store (for tests).
    pub fn new() -> Self {
        Self {
            users: RwLock::new(HashMap::new()),
            catalog: None,
        }
    }

    /// Open a persistent store, loading from redb.
    pub fn open(catalog: SystemCatalog) -> crate::Result<Self> {
        let stored = catalog.load_all_auth_users()?;
        let mut users = HashMap::with_capacity(stored.len());
        for s in &stored {
            let record = AuthUserRecord::from_stored(s);
            users.insert(record.id.clone(), record);
        }

        if !users.is_empty() {
            info!(count = users.len(), "auth users loaded from catalog");
        }

        Ok(Self {
            users: RwLock::new(users),
            catalog: Some(catalog),
        })
    }

    /// Replace the in-memory records with the catalog's auth users.
    pub fn reload_from_catalog(&self, catalog: &SystemCatalog) -> crate::Result<()> {
        let users: HashMap<String, AuthUserRecord> = catalog
            .load_all_auth_users()?
            .iter()
            .map(|s| {
                let record = AuthUserRecord::from_stored(s);
                (record.id.clone(), record)
            })
            .collect();
        *self.users.write() = users;
        Ok(())
    }

    /// Get an auth user by canonical key or raw ID.
    pub fn get(&self, id: &str) -> Option<AuthUserRecord> {
        let users = self.users.read();
        users.get(id).cloned()
    }

    /// Get an auth user by `(tenant_id, provider_or_local, subject_id)`.
    pub fn get_for(
        &self,
        tenant_id: u64,
        provider_or_local: &str,
        subject_id: &str,
    ) -> Option<AuthUserRecord> {
        let key = namespaced_auth_user_key(tenant_id, provider_or_local, subject_id);
        self.get(&key)
    }

    /// Check if an auth user exists and is active.
    pub fn is_active(&self, id: &str) -> bool {
        self.users.read().get(id).is_some_and(|u| u.is_active)
    }

    /// Check if the namespaced auth user exists and is active.
    pub fn is_active_for(&self, tenant_id: u64, provider_or_local: &str, subject_id: &str) -> bool {
        let key = namespaced_auth_user_key(tenant_id, provider_or_local, subject_id);
        self.is_active(&key)
    }

    /// Get the status of an auth user. Returns `None` if user doesn't exist.
    pub fn get_status(&self, id: &str) -> Option<AuthStatus> {
        self.users.read().get(id).map(|u| u.status)
    }

    /// Get the status of an auth user by `(tenant_id, provider_or_local, subject_id)`.
    pub fn get_status_for(
        &self,
        tenant_id: u64,
        provider_or_local: &str,
        subject_id: &str,
    ) -> Option<AuthStatus> {
        let key = namespaced_auth_user_key(tenant_id, provider_or_local, subject_id);
        self.get_status(&key)
    }

    /// Create or update an auth user record.
    pub fn upsert(&self, record: AuthUserRecord) -> crate::Result<()> {
        if let Some(ref catalog) = self.catalog {
            catalog.put_auth_user(&record.to_stored())?;
        }
        let mut users = self.users.write();
        users.insert(record.id.clone(), record);
        Ok(())
    }

    /// Install a record replicated from another node: update the in-memory
    /// cache only. The redb row was already written by the catalog applier,
    /// so re-writing it here is a redundant second write.
    pub fn install_replicated(&self, stored: &StoredAuthUser) {
        let record = AuthUserRecord::from_stored(stored);
        let mut users = self.users.write();
        users.insert(record.id.clone(), record);
    }

    /// Remove a replicated record deleted by another node from the in-memory cache.
    pub fn remove_replicated(&self, id: &str) {
        self.users.write().remove(id);
    }

    /// Install an auto-escalation verdict, creating the record if this account
    /// has never had one — an escalated account must be refusable on the next
    /// request whether or not it was JIT-provisioned. Returns the persisted
    /// form so the caller can replicate it.
    pub fn apply_escalation(&self, verdict: EscalationVerdict) -> crate::Result<StoredAuthUser> {
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_secs();

        let provider = if verdict.provider.is_empty() {
            LOCAL_PROVIDER.to_string()
        } else {
            verdict.provider
        };
        let is_external = provider != LOCAL_PROVIDER;

        let mut users = self.users.write();
        let record = users
            .entry(verdict.user_id.clone())
            .or_insert_with(|| AuthUserRecord {
                id: verdict.user_id.clone(),
                username: verdict.username,
                email: String::new(),
                tenant_id: verdict.tenant_id.as_u64(),
                provider,
                first_seen: now,
                last_seen: now,
                is_active: true,
                status: AuthStatus::Active,
                is_external,
                synced_claims: HashMap::new(),
                escalation_suspensions: 0,
            });

        record.status = verdict.status;
        record.is_active = verdict.status.is_active_for_session();
        record.escalation_suspensions = record.escalation_suspensions.max(verdict.suspensions);

        let stored = record.to_stored();
        if let Some(ref catalog) = self.catalog {
            catalog.put_auth_user(&stored)?;
        }
        info!(
            user_id = %stored.id,
            status = %verdict.status,
            suspensions = stored.escalation_suspensions,
            "auth user escalated"
        );
        Ok(stored)
    }

    /// Update the `last_seen` timestamp for a user.
    pub fn touch(&self, id: &str) -> crate::Result<()> {
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_secs();

        let mut users = self.users.write();
        if let Some(user) = users.get_mut(id) {
            user.last_seen = now;
            if let Some(ref catalog) = self.catalog {
                let _ = catalog.put_auth_user(&user.to_stored());
            }
        }
        Ok(())
    }

    /// Build a `StoredAuthUser` deactivated for Metadata Raft proposal, without mutating local state.
    pub fn prepare_deactivate(&self, identifier: &str) -> crate::Result<Option<StoredAuthUser>> {
        let users = self.users.read();
        let Some(key) = resolve_key_locked(&users, identifier)? else {
            return Ok(None);
        };
        let mut updated = users
            .get(&key)
            .cloned()
            .ok_or_else(|| crate::Error::Internal {
                detail: format!("resolved auth user '{key}' disappeared under read lock"),
            })?;
        updated.is_active = false;
        updated.status = AuthStatus::Suspended;
        Ok(Some(updated.to_stored()))
    }

    /// Build a `StoredAuthUser` with updated status for Metadata Raft proposal, without mutating local state.
    pub fn prepare_set_status(
        &self,
        identifier: &str,
        status: AuthStatus,
    ) -> crate::Result<Option<StoredAuthUser>> {
        let users = self.users.read();
        let Some(key) = resolve_key_locked(&users, identifier)? else {
            return Ok(None);
        };
        let mut updated = users
            .get(&key)
            .cloned()
            .ok_or_else(|| crate::Error::Internal {
                detail: format!("resolved auth user '{key}' disappeared under read lock"),
            })?;
        updated.status = status;
        updated.is_active = status.is_active_for_session();
        Ok(Some(updated.to_stored()))
    }

    /// Canonical IDs of inactive users older than `inactive_before_secs`, for replicated purge.
    pub fn purge_candidates(&self, inactive_before_secs: u64) -> Vec<String> {
        let users = self.users.read();
        users
            .values()
            .filter(|u| !u.is_active && u.last_seen < inactive_before_secs)
            .map(|u| u.id.clone())
            .collect()
    }

    /// Deactivate a user (blocks even with valid JWT).
    pub fn deactivate(&self, id: &str) -> crate::Result<bool> {
        let mut users = self.users.write();
        if let Some(user) = users.get_mut(id) {
            user.is_active = false;
            user.status = AuthStatus::Suspended;
            if let Some(ref catalog) = self.catalog {
                catalog.put_auth_user(&user.to_stored())?;
            }
            info!(user_id = %id, "auth user deactivated");
            Ok(true)
        } else {
            Ok(false)
        }
    }

    /// Set the status of an auth user.
    pub fn set_status(&self, id: &str, status: AuthStatus) -> crate::Result<bool> {
        let mut users = self.users.write();
        if let Some(user) = users.get_mut(id) {
            user.status = status;
            user.is_active = status.is_active_for_session();
            if let Some(ref catalog) = self.catalog {
                catalog.put_auth_user(&user.to_stored())?;
            }
            info!(user_id = %id, status = %status, "auth user status changed");
            Ok(true)
        } else {
            Ok(false)
        }
    }

    /// List all auth users, optionally filtered by active status.
    pub fn list(&self, active_only: bool) -> Vec<AuthUserRecord> {
        let users = self.users.read();
        users
            .values()
            .filter(|u| !active_only || u.is_active)
            .cloned()
            .collect()
    }

    /// Purge inactive users older than the given threshold.
    /// Returns the number of purged records.
    pub fn purge_inactive(&self, inactive_before_secs: u64) -> crate::Result<usize> {
        let to_purge: Vec<String> = {
            let users = self.users.read();
            users
                .values()
                .filter(|u| !u.is_active && u.last_seen < inactive_before_secs)
                .map(|u| u.id.clone())
                .collect()
        };

        let count = to_purge.len();
        if count > 0 {
            let mut users = self.users.write();
            for id in &to_purge {
                users.remove(id);
                if let Some(ref catalog) = self.catalog {
                    let _ = catalog.delete_auth_user(id);
                }
            }
            info!(purged = count, "inactive auth users purged");
        }

        Ok(count)
    }

    /// Total user count.
    pub fn count(&self) -> usize {
        let users = self.users.read();
        users.len()
    }

    /// Access the catalog (for shared use).
    pub fn catalog(&self) -> Option<&SystemCatalog> {
        self.catalog.as_ref()
    }
}

fn resolve_key_locked(
    users: &HashMap<String, AuthUserRecord>,
    identifier: &str,
) -> crate::Result<Option<String>> {
    if users.contains_key(identifier) {
        return Ok(Some(identifier.to_string()));
    }
    let matches: Vec<&str> = users
        .values()
        .filter(|record| {
            parse_namespaced_key(&record.id).is_some_and(|(_, _, subj)| subj == identifier)
                || record.username == identifier
        })
        .map(|record| record.id.as_str())
        .collect();
    match matches.len() {
        0 => Ok(None),
        1 => Ok(Some(matches[0].to_string())),
        _ => Err(crate::Error::BadRequest {
            detail: format!(
                "auth user '{identifier}' is ambiguous across tenants or providers; specify the full key from SHOW AUTH USERS"
            ),
        }),
    }
}

impl Default for AuthUserStore {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use std::panic::{AssertUnwindSafe, catch_unwind};

    use super::*;

    fn test_user(id: &str) -> AuthUserRecord {
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_secs();
        AuthUserRecord {
            id: id.into(),
            username: format!("user_{id}"),
            email: format!("{id}@example.com"),
            tenant_id: 1,
            provider: "test".into(),
            first_seen: now,
            last_seen: now,
            is_active: true,
            status: AuthStatus::Active,
            is_external: true,
            synced_claims: HashMap::new(),
            escalation_suspensions: 0,
        }
    }

    #[test]
    fn upsert_and_get() {
        let store = AuthUserStore::new();
        store.upsert(test_user("u1")).unwrap();
        let user = store.get("u1").unwrap();
        assert_eq!(user.username, "user_u1");
        assert!(user.is_active);
    }

    #[test]
    fn deactivate_blocks_user() {
        let store = AuthUserStore::new();
        store.upsert(test_user("u1")).unwrap();
        assert!(store.is_active("u1"));

        store.deactivate("u1").unwrap();
        assert!(!store.is_active("u1"));
        assert_eq!(store.get_status("u1"), Some(AuthStatus::Suspended));
    }

    #[test]
    fn set_status() {
        let store = AuthUserStore::new();
        store.upsert(test_user("u1")).unwrap();

        store.set_status("u1", AuthStatus::ReadOnly).unwrap();
        assert_eq!(store.get_status("u1"), Some(AuthStatus::ReadOnly));
        assert!(store.is_active("u1")); // ReadOnly is still "active"

        store.set_status("u1", AuthStatus::Banned).unwrap();
        assert!(!store.is_active("u1"));
    }

    #[test]
    fn list_filters_active() {
        let store = AuthUserStore::new();
        store.upsert(test_user("u1")).unwrap();
        store.upsert(test_user("u2")).unwrap();
        store.deactivate("u2").unwrap();

        assert_eq!(store.list(true).len(), 1);
        assert_eq!(store.list(false).len(), 2);
    }

    #[test]
    fn auth_user_state_remains_enforced_after_panic_while_write_locked() {
        let store = AuthUserStore::new();
        store.upsert(test_user("existing")).unwrap();
        store.set_status("existing", AuthStatus::Banned).unwrap();

        let panic_result = catch_unwind(AssertUnwindSafe(|| {
            let _users = store.users.write();
            panic!("simulated interrupted JIT auth-user update");
        }));
        assert!(panic_result.is_err());

        // The existing denied status remains authoritative after the panic.
        assert_eq!(store.get_status("existing"), Some(AuthStatus::Banned));
        assert!(!store.is_active("existing"));

        // The cache remains mutable and readable for later authenticated users.
        store.upsert(test_user("later")).unwrap();
        store.set_status("later", AuthStatus::ReadOnly).unwrap();
        assert_eq!(store.get_status("later"), Some(AuthStatus::ReadOnly));
        assert!(store.get("later").is_some());
        assert!(store.is_active("later"));
    }

    #[test]
    fn nonexistent_user_returns_none() {
        let store = AuthUserStore::new();
        assert!(store.get("nonexistent").is_none());
        assert!(!store.is_active("nonexistent"));
    }

    #[test]
    fn namespaced_key_roundtrips_with_colons_in_provider_and_subject() {
        let provider = "https://idp.example.com:8443/v1";
        let subject = "urn:user:42:sub";
        let key = namespaced_auth_user_key(7, provider, subject);
        assert_eq!(parse_namespaced_key(&key), Some((7, provider, subject)));
        assert_eq!(
            parse_namespaced_key(&namespaced_auth_user_key(1, "", "42")),
            Some((1, LOCAL_PROVIDER, "42"))
        );
    }

    #[test]
    fn namespaced_users_never_collide_across_tenants_or_providers() {
        let store = AuthUserStore::new();
        let mut t1_idp_a = test_user(&namespaced_auth_user_key(1, "idp-a", "42"));
        t1_idp_a.tenant_id = 1;
        t1_idp_a.provider = "idp-a".into();
        let mut t2_idp_a = test_user(&namespaced_auth_user_key(2, "idp-a", "42"));
        t2_idp_a.tenant_id = 2;
        t2_idp_a.provider = "idp-a".into();
        let mut t1_local = test_user(&namespaced_auth_user_key(1, LOCAL_PROVIDER, "42"));
        t1_local.tenant_id = 1;
        t1_local.provider = LOCAL_PROVIDER.into();
        t1_local.is_external = false;

        store.upsert(t1_idp_a).unwrap();
        store.upsert(t2_idp_a).unwrap();
        store.upsert(t1_local).unwrap();

        let k1 = namespaced_auth_user_key(1, "idp-a", "42");
        store.deactivate(&k1).unwrap();

        assert_eq!(
            store.get_status_for(1, "idp-a", "42"),
            Some(AuthStatus::Suspended)
        );
        assert!(!store.is_active_for(1, "idp-a", "42"));
        assert_eq!(
            store.get_status_for(2, "idp-a", "42"),
            Some(AuthStatus::Active)
        );
        assert!(store.is_active_for(2, "idp-a", "42"));
        assert_eq!(
            store.get_status_for(1, LOCAL_PROVIDER, "42"),
            Some(AuthStatus::Active)
        );
        assert!(store.is_active_for(1, LOCAL_PROVIDER, "42"));
    }

    #[test]
    fn prepare_mutations_do_not_mutate_local_and_reject_ambiguous_subject() {
        let store = AuthUserStore::new();
        let k1 = namespaced_auth_user_key(1, "idp-a", "shared-sub");
        let mut u1 = test_user(&k1);
        u1.username = "alice".into();
        u1.last_seen = 100;
        store.upsert(u1).unwrap();

        // Unique subject resolves and prepares without mutating in-memory state.
        let prepared = store.prepare_deactivate("shared-sub").unwrap().unwrap();
        assert_eq!(prepared.id, k1);
        assert!(!prepared.is_active);
        assert_eq!(prepared.status, AuthStatus::Suspended.to_string());
        assert!(store.is_active(&k1));

        let prepared_status = store
            .prepare_set_status("alice", AuthStatus::ReadOnly)
            .unwrap()
            .unwrap();
        assert_eq!(prepared_status.status, AuthStatus::ReadOnly.to_string());
        assert_eq!(store.get_status(&k1), Some(AuthStatus::Active));

        // Adding another tenant/provider user with same subject makes bare subject ambiguous.
        let k2 = namespaced_auth_user_key(2, "idp-b", "shared-sub");
        let mut u2 = test_user(&k2);
        u2.tenant_id = 2;
        u2.username = "alice-t2".into();
        u2.is_active = false;
        u2.status = AuthStatus::Suspended;
        u2.last_seen = 50;
        store.upsert(u2).unwrap();

        let err = store.prepare_deactivate("shared-sub").unwrap_err();
        assert!(matches!(err, crate::Error::BadRequest { .. }));
        // Full canonical key remains unambiguous.
        assert!(store.prepare_deactivate(&k1).unwrap().is_some());
        assert_eq!(store.purge_candidates(80), vec![k2]);
    }

    #[test]
    fn from_stored_fails_closed_on_unknown_and_pending_statuses() {
        for (raw, expected_status) in [
            ("unknown_corrupt", AuthStatus::Suspended),
            ("", AuthStatus::Suspended),
            ("pending_verification", AuthStatus::PendingVerification),
            ("pending_deletion", AuthStatus::PendingDeletion),
        ] {
            let stored = StoredAuthUser {
                id: "u_bad".into(),
                username: "bad".into(),
                email: String::new(),
                tenant_id: 1,
                provider: "idp".into(),
                first_seen: 0,
                last_seen: 0,
                is_active: true,
                status: raw.into(),
                is_external: true,
                synced_claims: HashMap::new(),
                escalation_suspensions: 0,
            };
            let record = AuthUserRecord::from_stored(&stored);
            assert_eq!(record.status, expected_status);
            assert!(!record.is_active);
        }
    }
}
