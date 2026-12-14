// SPDX-License-Identifier: BUSL-1.1

//! Protocol-neutral emergency & incident response DDL commands.
//!
//! ```sql
//! EMERGENCY LOCKDOWN REASON 'security incident' [PERSIST | TRANSIENT]
//! EMERGENCY UNLOCK
//! BLACKLIST AUTH USERS WHERE email LIKE '%@compromised.com' WITH KILL SESSIONS
//! ```
//!
//! The superuser gates, two-party approval check, emergency-state mutation,
//! blacklist / session side effects, and audit records run here. The result
//! is the protocol-neutral [`DdlResult`] with its SQLSTATE codes, messages,
//! and command tags.

use crate::control::catalog_entry::entry::CatalogEntry;
use crate::control::security::identity::AuthenticatedIdentity;
use crate::control::state::SharedState;

use super::super::result::{DdlError, DdlResult};
use super::replicate::propose_and_apply_async;

/// Construct a [`DdlError`] from a SQLSTATE code and a message.
fn err(sqlstate: &str, message: impl Into<String>) -> DdlError {
    DdlError::new(sqlstate, message)
}

/// Build a single-tag status result.
fn status(command: impl Into<String>) -> Vec<DdlResult> {
    vec![DdlResult::Status {
        command: command.into(),
        rows_affected: None,
    }]
}

/// EMERGENCY LOCKDOWN REASON '...' [PERSIST | TRANSIENT]
///
/// `PERSIST` (the default) stores the lockdown in the catalog on every node,
/// so it survives a restart. `TRANSIENT` holds it in this node's memory only.
pub async fn emergency_lockdown(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    parts: &[&str],
) -> Result<Vec<DdlResult>, DdlError> {
    if !identity.is_superuser {
        return Err(err("42501", "permission denied: requires superuser"));
    }

    // Check two-party authorization if configured.
    if state.emergency.requires_two_party("EMERGENCY LOCKDOWN")
        && state
            .emergency
            .submit_two_party_approval("EMERGENCY LOCKDOWN", &identity.username)
    {
        return Err(err(
            "42000",
            "two-party authorization required: waiting for second admin approval",
        ));
    }

    let (persist, parts) = split_lockdown_mode(parts, state.emergency.default_persist());
    let reason = parts
        .iter()
        .position(|p| p.to_uppercase() == "REASON")
        .map(|i| parts[i + 1..].join(" ").trim_matches('\'').to_string())
        .unwrap_or_else(|| "no reason provided".into());

    if persist {
        let set_at_ms = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_millis() as u64)
            .unwrap_or(0);
        propose_and_apply_async(
            state,
            &CatalogEntry::PutEmergencyLockdown {
                reason: reason.clone(),
                set_by: identity.username.clone(),
                set_at_ms,
            },
        )
        .await?;
    } else {
        state.emergency.lockdown(&reason);
    }

    state.audit_record(
        crate::control::security::audit::AuditEvent::AdminAction,
        Some(identity.tenant_id),
        &identity.username,
        &format!(
            "EMERGENCY LOCKDOWN ({}): {reason}",
            if persist { "persist" } else { "transient" }
        ),
    );

    Ok(status("EMERGENCY LOCKDOWN"))
}

/// Split a trailing `PERSIST` or `TRANSIENT` off the statement words.
/// A statement with neither takes `default_persist`, the `[emergency]
/// lockdown_default_mode`.
fn split_lockdown_mode<'a>(parts: &'a [&'a str], default_persist: bool) -> (bool, &'a [&'a str]) {
    match parts.last().map(|p| p.to_uppercase()).as_deref() {
        Some("TRANSIENT") => (false, &parts[..parts.len() - 1]),
        Some("PERSIST") => (true, &parts[..parts.len() - 1]),
        _ => (default_persist, parts),
    }
}

/// EMERGENCY UNLOCK
pub async fn emergency_unlock(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    _parts: &[&str],
) -> Result<Vec<DdlResult>, DdlError> {
    if !identity.is_superuser {
        return Err(err("42501", "permission denied: requires superuser"));
    }

    // An unlock restores access, so its record comes first.
    // A lockdown removes access, so it runs even when the audit log is down.
    super::audit_intent::record_action_intent(
        state,
        identity,
        Some(identity.tenant_id),
        "EMERGENCY UNLOCK",
    )?;
    // A persisted lockdown is a catalog row. The clear reaches every node.
    if state
        .emergency
        .lockdown_info()
        .is_some_and(|info| info.persistent)
    {
        propose_and_apply_async(state, &CatalogEntry::ClearEmergencyLockdown).await?;
    }
    state.emergency.unlock();

    state.audit_record(
        crate::control::security::audit::AuditEvent::AdminAction,
        Some(identity.tenant_id),
        &identity.username,
        "EMERGENCY UNLOCK",
    );

    Ok(status("EMERGENCY UNLOCK"))
}

/// BLACKLIST AUTH USERS WHERE email LIKE '%@compromised.com' [WITH KILL SESSIONS]
pub fn bulk_blacklist(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    parts: &[&str],
) -> Result<Vec<DdlResult>, DdlError> {
    if !identity.is_superuser {
        return Err(err("42501", "permission denied: requires superuser"));
    }

    // Parse: BLACKLIST AUTH USERS WHERE email LIKE '<pattern>' [WITH KILL SESSIONS]
    let like_idx = parts
        .iter()
        .position(|p| p.to_uppercase() == "LIKE")
        .ok_or_else(|| err("42601", "missing LIKE clause"))?;
    let pattern = parts
        .get(like_idx + 1)
        .map(|s| s.trim_matches('\''))
        .unwrap_or("");

    let kill_sessions = parts.iter().any(|p| p.to_uppercase() == "KILL");

    // Find matching auth users.
    let all_users = state.auth_users.list(false);
    let mut blacklisted_count = 0u32;
    let mut killed_count = 0usize;
    let mut write_error = None;

    for user in &all_users {
        let matches = crate::bridge::scan_filter::sql_like_match(&user.email, pattern, false)
            || crate::bridge::scan_filter::sql_like_match(&user.username, pattern, false);
        if matches {
            let written = state.blacklist.blacklist_user(
                &user.id,
                &format!("bulk blacklist: pattern '{pattern}'"),
                &identity.username,
                0, // Permanent.
            );
            if let Err(error) = written {
                write_error = Some(error);
                break;
            }
            blacklisted_count += 1;

            if kill_sessions {
                killed_count += state.session_registry.kill_sessions_for_blacklisted_user(
                    &user.id,
                    crate::control::security::sessions::KillReason::AdminKill,
                );
            }
        }
    }

    state.audit_record(
        crate::control::security::audit::AuditEvent::AdminAction,
        Some(identity.tenant_id),
        &identity.username,
        &format!(
            "bulk blacklist: pattern '{pattern}', {blacklisted_count} users, {killed_count} sessions killed"
        ),
    );

    // The audit record covers the entries written before a write error.
    if let Some(error) = write_error {
        return Err(DdlError::from_error(&error));
    }

    Ok(status(format!("BLACKLIST {blacklisted_count}")))
}
