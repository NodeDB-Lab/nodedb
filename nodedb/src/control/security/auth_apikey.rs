// SPDX-License-Identifier: BUSL-1.1

//! Auth-scoped API keys: `nda_` format, bound to `_system.auth_users`.
//!
//! Distinct from DB user keys (`ndb_`). Auth keys:
//! - Are bound to JIT-provisioned auth users (Mode 2)
//! - Support per-key scope restriction (subset of user's scopes)
//! - Support per-key rate limits
//! - Track last-used timestamp and IP
//! - Support key rotation with configurable overlap period

use std::collections::HashMap;

use parking_lot::RwLock;
use tracing::info;

/// An auth-scoped API key record.
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct AuthApiKey {
    /// Key ID (prefix of the token): `nda_<key_id>`.
    pub key_id: String,
    /// SHA-256 hash of the secret portion.
    pub secret_hash: Vec<u8>,
    /// Auth user ID this key is bound to.
    pub auth_user_id: String,
    /// Tenant ID.
    pub tenant_id: u64,
    /// Scopes this key is restricted to (subset of user's scopes). Empty = inherit all.
    pub scopes: Vec<String>,
    /// Per-key rate limit (QPS). 0 = use user/tier default.
    pub rate_limit_qps: u64,
    /// Per-key burst capacity. 0 = use default.
    pub rate_limit_burst: u64,
    /// Unix timestamp when the key expires. 0 = no expiry.
    pub expires_at: u64,
    /// Unix timestamp when the key was created.
    pub created_at: u64,
    /// Whether this key has been revoked.
    pub is_revoked: bool,
    /// Last used timestamp (updated on each verification).
    pub last_used_at: u64,
    /// Last used IP address.
    pub last_used_ip: String,
    // Key rotation overlap window: both old and new keys verify during the
    // configured overlap period; old keys revoke when `superseded_at` is set
    // and that timestamp elapses, or immediately when `overlap_hours == 0`
    // (set `is_revoked = true` to avoid a clock-edge race at `now == superseded_at`).
    //
    // `replaces_key_id` — forward audit pointer on the new key.
    // `superseded_at`   — deadline on the old key (`0` = not superseded yet).
    // `superseded_by`   — reverse pointer on the old key.
    // `is_valid()`      — single gate enforcing all three conditions.
    /// Forward audit pointer on the new key: ID of the old key this key replaces.
    pub replaces_key_id: Option<String>,
    /// Deadline on the old key: Unix timestamp after which `verify()` must
    /// reject this key. `0` means this key has not been superseded yet.
    pub superseded_at: u64,
    /// Reverse pointer on the old key: key_id of the replacement key.
    pub superseded_by: Option<String>,
}

impl AuthApiKey {
    /// Single source of truth for "is this key currently honourable by
    /// verify()?". All validity gates (`verify`, `touch`, `list_for_user`,
    /// `list_all`) funnel through here so a new invalidation condition,
    /// once added, cannot be forgotten in one call site.
    pub fn is_valid(&self, now: u64) -> bool {
        if self.is_revoked {
            return false;
        }
        if self.expires_at > 0 && now > self.expires_at {
            return false;
        }
        if self.superseded_at > 0 && now > self.superseded_at {
            return false;
        }
        true
    }
}

/// Coupled indexes for auth API key verification.
///
/// Both maps share one lock so every mutation publishes an internally
/// consistent key/hash pair and no caller can acquire them in a conflicting
/// order.
#[derive(Default)]
struct AuthApiKeyState {
    /// key_id → AuthApiKey.
    keys: HashMap<String, AuthApiKey>,
    /// secret_hash (hex) → key_id for O(1) lookup during verification.
    hash_index: HashMap<String, String>,
}

/// Auth API key store.
pub struct AuthApiKeyStore {
    state: RwLock<AuthApiKeyState>,
}

impl AuthApiKeyStore {
    pub fn new() -> Self {
        Self {
            state: RwLock::new(AuthApiKeyState::default()),
        }
    }

    /// Create a new auth API key. Returns the full token (shown once).
    pub fn create_key(
        &self,
        auth_user_id: &str,
        tenant_id: u64,
        scopes: Vec<String>,
        rate_limit_qps: u64,
        rate_limit_burst: u64,
        expires_days: u64,
    ) -> crate::Result<String> {
        Ok(self
            .create_key_inner(
                auth_user_id,
                tenant_id,
                scopes,
                rate_limit_qps,
                rate_limit_burst,
                expires_days,
            )?
            .1)
    }

    /// Build an unpublished key record and token. Callers publish the record
    /// and hash index together through [`Self::insert_key`].
    fn build_key_record(
        auth_user_id: &str,
        tenant_id: u64,
        scopes: Vec<String>,
        rate_limit_qps: u64,
        rate_limit_burst: u64,
        expires_days: u64,
    ) -> crate::Result<(AuthApiKey, String, String)> {
        let key_id = generate_key_id();
        let secret = generate_secret()?;
        let token = format!("nda_{key_id}_{secret}");
        let secret_hash = hash_secret(&secret);
        let now = now_secs();
        let expires_at = if expires_days > 0 {
            expires_days
                .checked_mul(86_400)
                .and_then(|secs| now.checked_add(secs))
                .ok_or_else(|| crate::Error::BadRequest {
                    detail: "expires_days overflows timestamp".into(),
                })?
        } else {
            0
        };
        let hash_hex = hex::encode(&secret_hash);
        let record = AuthApiKey {
            key_id,
            secret_hash,
            auth_user_id: auth_user_id.into(),
            tenant_id,
            scopes,
            rate_limit_qps,
            rate_limit_burst,
            expires_at,
            created_at: now,
            is_revoked: false,
            last_used_at: 0,
            last_used_ip: String::new(),
            replaces_key_id: None,
            superseded_at: 0,
            superseded_by: None,
        };
        Ok((record, hash_hex, token))
    }

    fn insert_key(state: &mut AuthApiKeyState, record: AuthApiKey, hash_hex: String) {
        let key_id = record.key_id.clone();
        state.hash_index.insert(hash_hex, key_id.clone());
        state.keys.insert(key_id, record);
    }

    fn create_key_inner(
        &self,
        auth_user_id: &str,
        tenant_id: u64,
        scopes: Vec<String>,
        rate_limit_qps: u64,
        rate_limit_burst: u64,
        expires_days: u64,
    ) -> crate::Result<(String, String)> {
        let (record, hash_hex, token) = Self::build_key_record(
            auth_user_id,
            tenant_id,
            scopes,
            rate_limit_qps,
            rate_limit_burst,
            expires_days,
        )?;
        let key_id = record.key_id.clone();
        Self::insert_key(&mut self.state.write(), record, hash_hex);
        Ok((key_id, token))
    }

    /// Verify an `nda_` token. Returns the key record if valid.
    pub fn verify(&self, token: &str) -> Option<AuthApiKey> {
        let stripped = token.strip_prefix("nda_")?;
        let parts: Vec<&str> = stripped.splitn(2, '_').collect();
        if parts.len() != 2 {
            return None;
        }
        let secret = parts[1];
        let secret_hash = hash_secret(secret);
        let hash_hex = hex::encode(&secret_hash);

        let state = self.state.read();
        let key_id = state.hash_index.get(&hash_hex)?;
        let key = state.keys.get(key_id)?;

        if !key.is_valid(now_secs()) {
            return None;
        }

        Some(key.clone())
    }

    /// Update last-used tracking after successful verification.
    /// No-op on keys that are no longer valid — prevents audit trails from
    /// silently recording post-rotation use of a dead key as if it were live.
    pub fn touch(&self, key_id: &str, ip: &str) {
        let now = now_secs();
        let mut state = self.state.write();
        if let Some(key) = state.keys.get_mut(key_id) {
            if !key.is_valid(now) {
                return;
            }
            key.last_used_at = now;
            key.last_used_ip = ip.to_string();
        }
    }

    /// Revoke a key.
    pub fn revoke(&self, key_id: &str) -> bool {
        let mut state = self.state.write();
        if let Some(key) = state.keys.get_mut(key_id) {
            key.is_revoked = true;
            true
        } else {
            false
        }
    }

    /// Rotate a key: create a new key that replaces the old one.
    /// Both are valid during the overlap period.
    ///
    /// Returns `Ok(None)` when the old key is missing, invalid, or already superseded.
    pub fn rotate(&self, old_key_id: &str, overlap_hours: u64) -> crate::Result<Option<String>> {
        let overlap_secs =
            overlap_hours
                .checked_mul(3_600)
                .ok_or_else(|| crate::Error::BadRequest {
                    detail: "overlap_hours overflows timestamp".into(),
                })?;

        // Generate the replacement before acquiring the write lock, but do not
        // publish it. The source is re-read and validated under that one lock
        // before either index is mutated.
        let source = {
            let state = self.state.read();
            let Some(source) = state.keys.get(old_key_id) else {
                return Ok(None);
            };
            if !source.is_valid(now_secs()) || source.superseded_by.is_some() {
                return Ok(None);
            }
            source.clone()
        };
        let (mut replacement, hash_hex, token) = Self::build_key_record(
            &source.auth_user_id,
            source.tenant_id,
            source.scopes.clone(),
            source.rate_limit_qps,
            source.rate_limit_burst,
            0,
        )?;
        let replacement_id = replacement.key_id.clone();
        replacement.replaces_key_id = Some(old_key_id.to_owned());

        let mut state = self.state.write();
        let now = now_secs();
        let Some(old) = state.keys.get_mut(old_key_id) else {
            return Ok(None);
        };
        if !old.is_valid(now) || old.superseded_by.is_some() {
            return Ok(None);
        }
        let superseded_at = if overlap_hours == 0 {
            0
        } else {
            now.checked_add(overlap_secs)
                .ok_or_else(|| crate::Error::BadRequest {
                    detail: "overlap_hours overflows timestamp".into(),
                })?
        };
        old.superseded_by = Some(replacement_id.clone());
        if overlap_hours == 0 {
            old.is_revoked = true;
        } else {
            old.superseded_at = superseded_at;
        }
        Self::insert_key(&mut state, replacement, hash_hex);

        info!(
            old_key = %old_key_id,
            new_key = %replacement_id,
            overlap_hours,
            "auth API key rotated"
        );
        Ok(Some(token))
    }

    /// List all keys for an auth user.
    pub fn list_for_user(&self, auth_user_id: &str) -> Vec<AuthApiKey> {
        let now = now_secs();
        let state = self.state.read();
        state
            .keys
            .values()
            .filter(|key| key.auth_user_id == auth_user_id && key.is_valid(now))
            .cloned()
            .collect()
    }

    /// List all keys (admin view).
    pub fn list_all(&self) -> Vec<AuthApiKey> {
        let now = now_secs();
        let state = self.state.read();
        state
            .keys
            .values()
            .filter(|key| key.is_valid(now))
            .cloned()
            .collect()
    }
}

impl Default for AuthApiKeyStore {
    fn default() -> Self {
        Self::new()
    }
}

fn generate_key_id() -> String {
    use std::sync::atomic::{AtomicU64, Ordering};
    static COUNTER: AtomicU64 = AtomicU64::new(0);
    let seq = COUNTER.fetch_add(1, Ordering::Relaxed);
    let ts = now_secs();
    format!("{ts:x}{seq:04x}")
}

fn generate_secret() -> crate::Result<String> {
    use std::sync::atomic::{AtomicU64, Ordering};
    static COUNTER: AtomicU64 = AtomicU64::new(0);
    let seq = COUNTER.fetch_add(1, Ordering::Relaxed);
    // 32 bytes of OS randomness + sequential suffix for uniqueness. The
    // secret never falls back to a guessable value.
    let mut random_bytes = [0u8; 32];
    getrandom::fill(&mut random_bytes).map_err(|e| crate::Error::Internal {
        detail: format!("OS random source failed generating an API key secret: {e}"),
    })?;
    Ok(format!("{}{seq:08x}", hex::encode(random_bytes)))
}

fn hash_secret(secret: &str) -> Vec<u8> {
    use sha2::{Digest, Sha256};
    Sha256::digest(secret.as_bytes()).to_vec()
}

fn now_secs() -> u64 {
    crate::control::security::time::now_secs()
}

#[cfg(test)]
#[path = "auth_apikey_tests.rs"]
mod tests;
