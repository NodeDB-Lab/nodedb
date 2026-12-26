// SPDX-License-Identifier: BUSL-1.1

//! JIT (Just-In-Time) user provisioning from JWT claims.
//!
//! When `jit_provisioning = true`, users are automatically created in
//! `_system.auth_users` on their first JWT authentication. Subsequent
//! requests update `last_seen` and optionally sync changed claims.
//!
//! This bridges Mode 1 (JWT-only, no backend) to Mode 2 (JWT + DB state)
//! by creating server-side records for externally-authenticated users.

use std::collections::HashMap;
use std::time::{SystemTime, UNIX_EPOCH};

use tracing::{debug, info};

use super::auth_user::{AuthUserRecord, AuthUserStore, namespaced_auth_user_key};
use crate::control::security::auth_context::AuthStatus;
use crate::control::security::jwt::JwtClaims;

/// JIT provisioning configuration.
#[derive(Debug, Clone)]
pub struct JitConfig {
    /// Enable automatic user creation from JWT claims.
    pub enabled: bool,
    /// Sync claims on each request (update email, roles, etc.).
    pub sync_claims: bool,
}

impl Default for JitConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            sync_claims: true,
        }
    }
}

/// Provision or update a user from JWT claims.
///
/// Called after successful JWT validation. Creates the user if they don't
/// exist (when JIT is enabled), or updates `last_seen` and syncs claims.
/// Also populates `_system.org_members` from `$auth.org_ids` if present.
///
/// `tenant_id` is the tenant the provider binds this identity to, server-side.
/// The token's own `tenant_id` claim is never authoritative and is not what
/// gets written to the record.
///
/// Returns the user's `AuthStatus` for the auth flow to check.
pub fn provision_from_jwt(
    store: &AuthUserStore,
    claims: &JwtClaims,
    provider_name: &str,
    tenant_id: crate::types::TenantId,
    config: &JitConfig,
    org_store: Option<&crate::control::security::org::store::OrgStore>,
) -> crate::Result<AuthStatus> {
    let subject_id = if claims.user_id != 0 {
        claims.user_id.to_string()
    } else {
        claims.sub.clone()
    };

    if subject_id.is_empty() {
        return Err(crate::Error::BadRequest {
            detail: "JWT has no user identifier (sub or user_id claim)".into(),
        });
    }

    let provider = if provider_name.is_empty() {
        "external"
    } else {
        provider_name
    };
    let scoped_id = namespaced_auth_user_key(tenant_id.as_u64(), provider, &subject_id);

    // Check if user already exists for this (tenant, provider, subject).
    if let Some(existing) = store.get(&scoped_id) {
        // User exists — check if active (fail closed if `is_active` is false even
        // when `status` is not itself a blocking variant).
        if !existing.is_active {
            return Ok(if existing.status.is_blocked() {
                existing.status
            } else {
                AuthStatus::Suspended
            });
        }
        if existing.status.is_blocked() {
            return Ok(existing.status);
        }

        // Update last_seen.
        store.touch(&scoped_id)?;

        // Sync claims if enabled.
        if config.sync_claims {
            sync_claims(store, &scoped_id, claims)?;
            if let Some(updated) = store.get(&scoped_id) {
                return Ok(updated.status);
            }
        }

        return Ok(existing.status);
    }

    let claim_status = status_from_claims(claims);

    // User doesn't exist — create if JIT provisioning is enabled.
    if !config.enabled {
        // No JIT → user must be pre-provisioned. Fail closed if the token itself
        // carries a non-active/invalid status claim.
        return Ok(claim_status.unwrap_or(AuthStatus::Active));
    }

    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs();

    let username = if claims.sub.is_empty() {
        format!("jwt_user_{}", claims.user_id)
    } else {
        claims.sub.clone()
    };

    let email = claims
        .extra
        .get("email")
        .and_then(|v| v.as_str())
        .unwrap_or("")
        .to_string();

    let initial_status = claim_status.unwrap_or(AuthStatus::Active);
    let record = AuthUserRecord {
        id: scoped_id.clone(),
        username,
        email,
        tenant_id: tenant_id.as_u64(),
        provider: provider.into(),
        first_seen: now,
        last_seen: now,
        is_active: initial_status.is_active_for_session(),
        status: initial_status,
        is_external: true,
        synced_claims: extract_sync_claims(claims),
        escalation_suspensions: 0,
    };

    store.upsert(record)?;
    info!(
        user_id = %scoped_id,
        subject_id = %subject_id,
        provider = %provider,
        tenant_id = tenant_id.as_u64(),
        "JIT user provisioned"
    );

    // Populate org memberships from $auth.org_ids claim.
    if let Some(org_store) = org_store {
        let org_ids: Vec<String> = claims
            .extra
            .get("org_ids")
            .and_then(|v| v.as_array())
            .map(|arr| {
                arr.iter()
                    .filter_map(|v| v.as_str().map(String::from))
                    .collect()
            })
            .unwrap_or_default();

        for org_id in &org_ids {
            // JIT create org if needed.
            org_store.ensure_org(org_id, tenant_id.as_u64())?;
            // Add membership (idempotent — upsert pattern).
            let _ = org_store.add_member(org_id, &subject_id, "member");
        }

        if !org_ids.is_empty() {
            debug!(user_id = %subject_id, orgs = ?org_ids, "JIT org memberships populated");
        }
    }

    Ok(initial_status)
}

fn status_from_claims(claims: &JwtClaims) -> Option<AuthStatus> {
    claims.extra.get("status").map(|val| match val.as_str() {
        Some(s) => AuthStatus::from_claim_str(s),
        None => {
            tracing::warn!("non-string JWT status claim; failing closed to suspended");
            AuthStatus::Suspended
        }
    })
}

/// Sync changed claims from a JWT to an existing auth user record.
fn sync_claims(store: &AuthUserStore, user_id: &str, claims: &JwtClaims) -> crate::Result<()> {
    let Some(user) = store.get(user_id) else {
        return Ok(());
    };

    let new_claims = extract_sync_claims(claims);
    if user.synced_claims == new_claims {
        return Ok(()); // No changes.
    }

    debug!(user_id = %user_id, "syncing JWT claims");

    store.update_with(user_id, |user| {
        // Update email if changed.
        if let Some(email) = claims.extra.get("email").and_then(|v| v.as_str()) {
            user.email = email.to_string();
        }

        // Sync status from claim only when it tightens the stored status (fail
        // closed on unknown/non-string). A token claim must never weaken an
        // operator-imposed restriction such as `read_only` or `restricted`.
        if let Some(s) = status_from_claims(claims) {
            let tightened = user.status.most_restrictive(s);
            user.status = tightened;
            user.is_active = tightened.is_active_for_session();
        }

        user.synced_claims = new_claims;
    })?;
    Ok(())
}

/// Extract claims worth syncing from a JWT.
fn extract_sync_claims(claims: &JwtClaims) -> HashMap<String, String> {
    let mut map = HashMap::new();

    if !claims.sub.is_empty() {
        map.insert("sub".into(), claims.sub.clone());
    }
    for key in ["email", "org_id", "name"] {
        if let Some(val) = claims.extra.get(key).and_then(|v| v.as_str()) {
            map.insert(key.into(), val.to_string());
        }
    }
    if let Some(val) = claims.extra.get("status") {
        let rendered = match val.as_str() {
            Some(s) => s.to_string(),
            None => val.to_string(),
        };
        map.insert("status".into(), rendered);
    }
    // Serialize array claims as comma-separated.
    for key in ["roles", "groups", "permissions", "org_ids"] {
        if let Some(arr) = claims.extra.get(key).and_then(|v| v.as_array()) {
            let strs: Vec<&str> = arr.iter().filter_map(|v| v.as_str()).collect();
            if !strs.is_empty() {
                map.insert(key.into(), strs.join(","));
            }
        }
    }
    // Also include top-level roles.
    if !claims.roles.is_empty() && !map.contains_key("roles") {
        map.insert("roles".into(), claims.roles.join(","));
    }

    map
}

#[cfg(test)]
#[path = "provisioner_tests.rs"]
mod tests;
