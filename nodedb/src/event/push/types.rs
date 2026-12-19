// SPDX-License-Identifier: BUSL-1.1

//! Push notification provider domain types and in-memory registry.

use std::collections::{HashMap, HashSet};

use nodedb_types::DatabaseId;
use parking_lot::RwLock;

/// Default provider identifier for Firebase Cloud Messaging.
pub const FCM_PROVIDER_NAME: &str = "fcm";

/// Key identifying a push provider row in the catalog and in-memory registry.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct PushProviderKey {
    pub database_id: DatabaseId,
    pub tenant_id: u64,
    pub provider: String,
}

impl PushProviderKey {
    pub fn fcm(database_id: DatabaseId, tenant_id: u64) -> Self {
        Self {
            database_id,
            tenant_id,
            provider: FCM_PROVIDER_NAME.to_string(),
        }
    }

    pub fn catalog_key(&self) -> String {
        format!(
            "{}:{}:{}",
            self.database_id.as_u64(),
            self.tenant_id,
            self.provider
        )
    }
}

/// Encrypted FCM provider configuration persisted in Raft/redb.
///
/// Never holds a plaintext private key or OAuth token.
#[derive(Debug, Clone, PartialEq, Eq, zerompk::ToMessagePack, zerompk::FromMessagePack)]
#[msgpack(map)]
pub struct EncryptedFcmProvider {
    pub database_id: DatabaseId,
    pub tenant_id: u64,
    pub provider: String,
    pub project_id: String,
    pub client_email: String,
    pub private_key_id: String,
    pub sealed_private_key_pem: Vec<u8>,
    pub updated_at_ms: i64,
}

impl EncryptedFcmProvider {
    pub fn key(&self) -> PushProviderKey {
        PushProviderKey {
            database_id: self.database_id,
            tenant_id: self.tenant_id,
            provider: self.provider.clone(),
        }
    }

    pub fn to_view(&self, health: ProviderHealth) -> FcmProviderView {
        FcmProviderView {
            database_id: self.database_id,
            tenant_id: self.tenant_id,
            provider: self.provider.clone(),
            project_id: self.project_id.clone(),
            client_email: self.client_email.clone(),
            private_key_id: self.private_key_id.clone(),
            updated_at_ms: self.updated_at_ms,
            last_ok_at_ms: health.last_ok_at_ms,
            last_error: health.last_error,
        }
    }
}

/// Volatile per-provider delivery/auth health (not persisted in Raft/redb).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ProviderHealth {
    pub last_ok_at_ms: Option<i64>,
    pub last_error: Option<String>,
}

/// Redacted view of an FCM provider suitable for SQL/HTTP responses.
///
/// Never includes `sealed_private_key_pem`, plaintext private keys, or tokens.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
pub struct FcmProviderView {
    pub database_id: DatabaseId,
    pub tenant_id: u64,
    pub provider: String,
    pub project_id: String,
    pub client_email: String,
    pub private_key_id: String,
    pub updated_at_ms: i64,
    pub last_ok_at_ms: Option<i64>,
    pub last_error: Option<String>,
}

#[derive(Debug, Default)]
struct RegistryInner {
    providers: HashMap<PushProviderKey, EncryptedFcmProvider>,
    health: HashMap<PushProviderKey, ProviderHealth>,
    provisioned_scopes: HashSet<(u64, u64)>,
}

type UserRegistrationLocks =
    HashMap<(DatabaseId, u64, String), std::sync::Arc<tokio::sync::Mutex<()>>>;

/// In-memory mirror of `_system.push_providers` plus volatile health state.
///
/// Both maps share one lock so mutations and view snapshots stay atomic and
/// lock-order-inversion free.
#[derive(Debug, Default)]
pub struct PushProviderRegistry {
    inner: RwLock<RegistryInner>,
    registration_locks: parking_lot::Mutex<UserRegistrationLocks>,
}

impl PushProviderRegistry {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn user_registration_lock(
        &self,
        database_id: DatabaseId,
        tenant_id: u64,
        user_id: &str,
    ) -> std::sync::Arc<tokio::sync::Mutex<()>> {
        let mut locks = self.registration_locks.lock();
        std::sync::Arc::clone(
            locks
                .entry((database_id, tenant_id, user_id.to_string()))
                .or_insert_with(|| std::sync::Arc::new(tokio::sync::Mutex::new(()))),
        )
    }

    pub fn prune_user_registration_lock(
        &self,
        database_id: DatabaseId,
        tenant_id: u64,
        user_id: &str,
    ) {
        let mut locks = self.registration_locks.lock();
        let key = (database_id, tenant_id, user_id.to_string());
        if locks
            .get(&key)
            .is_some_and(|lock| std::sync::Arc::strong_count(lock) == 1)
        {
            locks.remove(&key);
        }
    }

    pub fn upsert(&self, provider: EncryptedFcmProvider) {
        let key = provider.key();
        let mut inner = self.inner.write();
        inner.providers.insert(key.clone(), provider);
        inner.health.remove(&key);
    }

    pub fn remove(
        &self,
        database_id: DatabaseId,
        tenant_id: u64,
        provider: &str,
    ) -> Option<EncryptedFcmProvider> {
        let key = PushProviderKey {
            database_id,
            tenant_id,
            provider: provider.to_string(),
        };
        let mut inner = self.inner.write();
        inner.health.remove(&key);
        inner.providers.remove(&key)
    }

    pub fn get(
        &self,
        database_id: DatabaseId,
        tenant_id: u64,
        provider: &str,
    ) -> Option<EncryptedFcmProvider> {
        let key = PushProviderKey {
            database_id,
            tenant_id,
            provider: provider.to_string(),
        };
        self.inner.read().providers.get(&key).cloned()
    }

    pub fn get_fcm(&self, database_id: DatabaseId, tenant_id: u64) -> Option<EncryptedFcmProvider> {
        self.get(database_id, tenant_id, FCM_PROVIDER_NAME)
    }

    pub fn replace_all(&self, rows: Vec<EncryptedFcmProvider>) {
        let mut map = HashMap::with_capacity(rows.len());
        for row in rows {
            map.insert(row.key(), row);
        }
        let mut inner = self.inner.write();
        inner.providers = map;
        let RegistryInner {
            providers, health, ..
        } = &mut *inner;
        health.retain(|k, _| providers.contains_key(k));
    }

    pub fn list_views(&self, database_id: DatabaseId, tenant_id: u64) -> Vec<FcmProviderView> {
        let inner = self.inner.read();
        let mut out: Vec<FcmProviderView> = inner
            .providers
            .iter()
            .filter(|(k, _)| k.database_id == database_id && k.tenant_id == tenant_id)
            .map(|(k, p)| p.to_view(inner.health.get(k).cloned().unwrap_or_default()))
            .collect();
        out.sort_by(|a, b| a.provider.cmp(&b.provider));
        out
    }

    /// Return all unique `(database_id, tenant_id)` scopes with a configured FCM provider.
    pub fn list_scopes(&self) -> Vec<(DatabaseId, u64)> {
        let inner = self.inner.read();
        let mut scopes: Vec<(DatabaseId, u64)> = inner
            .providers
            .keys()
            .filter(|k| k.provider == FCM_PROVIDER_NAME)
            .map(|k| (k.database_id, k.tenant_id))
            .collect();
        scopes.sort_by_key(|(db, tid)| (db.as_u64(), *tid));
        scopes.dedup();
        scopes
    }

    pub fn record_ok(&self, key: &PushProviderKey, at_ms: i64) {
        let mut inner = self.inner.write();
        if !inner.providers.contains_key(key) {
            return;
        }
        let entry = inner.health.entry(key.clone()).or_default();
        entry.last_ok_at_ms = Some(at_ms);
        entry.last_error = None;
    }

    pub fn record_error(&self, key: &PushProviderKey, error: String) {
        let mut inner = self.inner.write();
        if !inner.providers.contains_key(key) {
            return;
        }
        let entry = inner.health.entry(key.clone()).or_default();
        entry.last_error = Some(error);
    }

    pub fn is_scope_provisioned(&self, database_id: DatabaseId, tenant_id: u64) -> bool {
        self.inner
            .read()
            .provisioned_scopes
            .contains(&(database_id.as_u64(), tenant_id))
    }

    pub fn mark_scope_provisioned(&self, database_id: DatabaseId, tenant_id: u64) {
        self.inner
            .write()
            .provisioned_scopes
            .insert((database_id.as_u64(), tenant_id));
    }

    pub fn evict_provisioned_scope(&self, database_id: DatabaseId, tenant_id: u64) {
        self.inner
            .write()
            .provisioned_scopes
            .remove(&(database_id.as_u64(), tenant_id));
    }
}
