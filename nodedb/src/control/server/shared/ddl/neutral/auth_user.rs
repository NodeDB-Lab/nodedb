// SPDX-License-Identifier: BUSL-1.1

//! Protocol-neutral auth user management DDL commands (JIT-provisioned users).
//!
//! ```sql
//! ALTER AUTH USER 'user_42' SET STATUS active|suspended|banned|restricted|read_only
//! DEACTIVATE AUTH USER 'user_42'
//! PURGE AUTH USERS INACTIVE FOR 90d
//! SHOW AUTH USERS
//! ```
//!
//! The superuser gate, status parsing, auth-user store mutations, and
//! `audit_record` side effects run here. The result is the protocol-neutral
//! [`DdlResult`] over [`ShapedRows`].

use crate::control::catalog_entry::CatalogEntry;
use crate::control::catalog_overlay::resolve_auth_user;
use crate::control::server::response_shape::types::ColumnSpec;
use crate::control::server::response_shape::types::DdlColType;
use crate::control::server::shared::ddl::neutral::rewrite_propose::propose_rewrite;
use serde_json::{Map, Value as JsonValue};

use crate::control::security::auth_context::AuthStatus;
use crate::control::security::catalog::{StoredAuthUser, SystemCatalog};
use crate::control::security::identity::AuthenticatedIdentity;
use crate::control::server::response_shape::types::ShapedRows;
use crate::control::state::SharedState;

use super::super::result::{DdlError, DdlResult};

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

/// Handle ALTER AUTH USER or DEACTIVATE AUTH USER commands.
pub async fn handle_auth_user(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    parts: &[&str],
) -> Result<Vec<DdlResult>, DdlError> {
    if !identity.is_superuser {
        return Err(err("42501", "permission denied: requires superuser"));
    }

    let upper0 = parts.first().map_or_else(String::new, |s| s.to_uppercase());
    match upper0.as_str() {
        "DEACTIVATE" => deactivate_auth_user(state, identity, parts).await,
        "ALTER" => alter_auth_user_status(state, identity, parts).await,
        _ => Err(err(
            "42601",
            "expected ALTER AUTH USER or DEACTIVATE AUTH USER",
        )),
    }
}

/// The stored row of the user `found` names, as the statement sees it.
/// `found` resolved the statement's identifier in the committed store.
fn visible(
    catalog: &SystemCatalog,
    found: Option<StoredAuthUser>,
) -> crate::Result<Option<StoredAuthUser>> {
    let Some(found) = found else {
        return Ok(None);
    };
    let id = found.id.clone();
    let committed = catalog.get_auth_user(&id)?.or(Some(found));
    Ok(resolve_auth_user(&id, committed))
}

/// DEACTIVATE AUTH USER '<user_id>'
async fn deactivate_auth_user(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    parts: &[&str],
) -> Result<Vec<DdlResult>, DdlError> {
    // DEACTIVATE AUTH USER '<id>'
    if parts.len() < 4 {
        return Err(err("42601", "syntax: DEACTIVATE AUTH USER '<user_id>'"));
    }

    let user_id = parts[3].trim_matches('\'');

    if state
        .auth_users
        .prepare_deactivate(user_id)
        .map_err(|e| DdlError::from_error(&e))?
        .is_none()
    {
        return Err(err("42704", format!("auth user '{user_id}' not found")));
    }

    // The record is rebuilt under the lock, so a concurrent change stays.
    let (_, stored) = propose_rewrite(
        state,
        |catalog| visible(catalog, state.auth_users.prepare_deactivate(user_id)?),
        err("42704", format!("auth user '{user_id}' not found")),
        |row| {
            row.is_active = false;
            row.status = AuthStatus::Deactivated.to_string();
            Ok(Vec::new())
        },
        |stored| CatalogEntry::PutAuthUser(Box::new(stored)),
    )
    .await?;
    let target_id = stored.id;

    state.audit_record(
        crate::control::security::audit::AuditEvent::AdminAction,
        Some(identity.tenant_id),
        &identity.username,
        &format!("deactivated auth user '{target_id}'"),
    );

    Ok(status("DEACTIVATE"))
}

/// ALTER AUTH USER '<user_id>' SET STATUS <status>
async fn alter_auth_user_status(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    parts: &[&str],
) -> Result<Vec<DdlResult>, DdlError> {
    // ALTER AUTH USER '<id>' SET STATUS <status>
    if parts.len() < 7 {
        return Err(err(
            "42601",
            "syntax: ALTER AUTH USER '<user_id>' SET STATUS <active|suspended|banned|restricted|read_only>",
        ));
    }

    let user_id = parts[3].trim_matches('\'');
    let status_str = parts[6].to_lowercase();
    let status_val: AuthStatus = status_str.parse().map_err(|e: String| err("42601", e))?;

    if state
        .auth_users
        .prepare_set_status(user_id, status_val)
        .map_err(|e| DdlError::from_error(&e))?
        .is_none()
    {
        return Err(err("42704", format!("auth user '{user_id}' not found")));
    }

    // A status that restores access needs its record first.
    // A status that removes access runs even when the audit log is down.
    if status_val == AuthStatus::Active {
        super::audit_intent::record_action_intent(
            state,
            identity,
            Some(identity.tenant_id),
            &format!("ALTER AUTH USER '{user_id}' SET STATUS {status_str}"),
        )?;
    }

    // The record is rebuilt under the lock, so a concurrent change stays.
    let (_, stored) = propose_rewrite(
        state,
        |catalog| {
            visible(
                catalog,
                state.auth_users.prepare_set_status(user_id, status_val)?,
            )
        },
        err("42704", format!("auth user '{user_id}' not found")),
        |row| {
            row.is_active = status_val.is_active_for_session();
            row.status = status_val.to_string();
            Ok(Vec::new())
        },
        |stored| CatalogEntry::PutAuthUser(Box::new(stored)),
    )
    .await?;
    let target_id = stored.id;

    state.audit_record(
        crate::control::security::audit::AuditEvent::AdminAction,
        Some(identity.tenant_id),
        &identity.username,
        &format!("auth user '{target_id}' status set to {status_val}"),
    );

    Ok(status("ALTER AUTH USER"))
}

/// PURGE AUTH USERS INACTIVE FOR <duration>
///
/// Duration format: `90d` (days), `24h` (hours).
pub async fn purge_auth_users(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    parts: &[&str],
) -> Result<Vec<DdlResult>, DdlError> {
    if !identity.is_superuser {
        return Err(err("42501", "permission denied: requires superuser"));
    }

    // PURGE AUTH USERS INACTIVE FOR <duration>
    if parts.len() < 6 {
        return Err(err(
            "42601",
            "syntax: PURGE AUTH USERS INACTIVE FOR <duration> (e.g., 90d, 24h)",
        ));
    }

    let duration_str = parts[5];
    let threshold_secs = parse_duration_secs(duration_str).ok_or_else(|| {
        err(
            "42601",
            format!("invalid duration: '{duration_str}'. Use 90d or 24h"),
        )
    })?;

    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs();

    let cutoff = now.saturating_sub(threshold_secs);
    super::audit_intent::record_action_intent(
        state,
        identity,
        Some(identity.tenant_id),
        &format!("PURGE AUTH USERS INACTIVE FOR {duration_str}"),
    )?;

    let candidates = state.auth_users.purge_candidates(cutoff);
    let purged = candidates.len();
    for id in candidates {
        let entry = crate::control::catalog_entry::CatalogEntry::DeleteAuthUser { id };
        super::replicate::propose_and_apply_async(state, &entry).await?;
    }

    state.audit_record(
        crate::control::security::audit::AuditEvent::AdminAction,
        Some(identity.tenant_id),
        &identity.username,
        &format!("purged {purged} inactive auth users (older than {duration_str})"),
    );

    Ok(status(format!("PURGE {purged}")))
}

/// Columns of `show_auth_users`.
pub(crate) const SHOW_AUTH_USERS_COLUMNS: &[ColumnSpec] = &[
    ColumnSpec::new("id", DdlColType::Text),
    ColumnSpec::new("username", DdlColType::Text),
    ColumnSpec::new("email", DdlColType::Text),
    ColumnSpec::new("tenant_id", DdlColType::Text),
    ColumnSpec::new("provider", DdlColType::Text),
    ColumnSpec::new("status", DdlColType::Text),
    ColumnSpec::new("is_active", DdlColType::Text),
    ColumnSpec::new("last_seen", DdlColType::Text),
];

/// SHOW AUTH USERS
pub fn show_auth_users(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    _parts: &[&str],
) -> Result<Vec<DdlResult>, DdlError> {
    if !identity.is_superuser {
        return Err(err("42501", "permission denied: requires superuser"));
    }

    let users = state.auth_users.list(false);

    let columns = ColumnSpec::names(SHOW_AUTH_USERS_COLUMNS);

    let rows: Vec<_> = users
        .iter()
        .map(|u| {
            let mut row = Map::new();
            row.insert("id".to_string(), JsonValue::String(u.id.clone()));
            row.insert(
                "username".to_string(),
                JsonValue::String(u.username.clone()),
            );
            row.insert("email".to_string(), JsonValue::String(u.email.clone()));
            row.insert(
                "tenant_id".to_string(),
                JsonValue::String(u.tenant_id.to_string()),
            );
            row.insert(
                "provider".to_string(),
                JsonValue::String(u.provider.clone()),
            );
            row.insert(
                "status".to_string(),
                JsonValue::String(u.status.to_string()),
            );
            row.insert(
                "is_active".to_string(),
                JsonValue::String(u.is_active.to_string()),
            );
            row.insert(
                "last_seen".to_string(),
                JsonValue::String(u.last_seen.to_string()),
            );
            row
        })
        .collect();

    Ok(vec![DdlResult::Rows(ShapedRows::text_rows(columns, rows))])
}

/// Public re-export of duration parser for use by other DDL modules.
pub fn parse_duration_public(s: &str) -> Option<u64> {
    parse_duration_secs(s)
}

/// Parse a duration string like "90d", "24h", "3600s" to seconds.
fn parse_duration_secs(s: &str) -> Option<u64> {
    let s = s.trim();
    if let Some(n) = s.strip_suffix('d') {
        let n: u64 = n.parse().ok()?;
        n.checked_mul(86_400)
    } else if let Some(n) = s.strip_suffix('h') {
        let n: u64 = n.parse().ok()?;
        n.checked_mul(3_600)
    } else if let Some(n) = s.strip_suffix('s') {
        n.parse().ok()
    } else {
        s.parse().ok()
    }
}

#[cfg(test)]
#[path = "auth_user_tests.rs"]
mod tests;
