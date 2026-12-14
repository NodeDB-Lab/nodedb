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

use crate::control::server::response_shape::types::ColumnSpec;
use crate::control::server::response_shape::types::DdlColType;
use serde_json::{Map, Value as JsonValue};

use crate::control::security::auth_context::AuthStatus;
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

    let Some(stored) = state
        .auth_users
        .prepare_deactivate(user_id)
        .map_err(|e| DdlError::from_error(&e))?
    else {
        return Err(err("42704", format!("auth user '{user_id}' not found")));
    };

    let target_id = stored.id.clone();
    let entry = crate::control::catalog_entry::CatalogEntry::PutAuthUser(Box::new(stored));
    super::replicate::propose_and_apply_async(state, &entry).await?;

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

    let Some(stored) = state
        .auth_users
        .prepare_set_status(user_id, status_val)
        .map_err(|e| DdlError::from_error(&e))?
    else {
        return Err(err("42704", format!("auth user '{user_id}' not found")));
    };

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

    let target_id = stored.id.clone();
    let entry = crate::control::catalog_entry::CatalogEntry::PutAuthUser(Box::new(stored));
    super::replicate::propose_and_apply_async(state, &entry).await?;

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
mod tests {
    use std::collections::HashMap;

    use super::*;
    use crate::control::security::identity::{DatabaseSet, Role};
    use crate::control::security::jit::auth_user::{AuthUserRecord, namespaced_auth_user_key};
    use crate::types::TenantId;

    fn superuser() -> AuthenticatedIdentity {
        AuthenticatedIdentity::new_internal_service(
            1,
            "root",
            TenantId::new(1),
            vec![Role::Superuser],
            true,
            None,
            DatabaseSet::All,
        )
    }

    fn seed_user(
        state: &SharedState,
        tenant_id: u64,
        provider: &str,
        subj: &str,
        last_seen: u64,
    ) -> String {
        let id = namespaced_auth_user_key(tenant_id, provider, subj);
        state
            .auth_users
            .upsert(AuthUserRecord {
                id: id.clone(),
                username: subj.to_string(),
                email: format!("{subj}@example.com"),
                tenant_id,
                provider: provider.to_string(),
                first_seen: last_seen,
                last_seen,
                is_active: true,
                status: AuthStatus::Active,
                is_external: true,
                synced_claims: HashMap::new(),
                escalation_suspensions: 0,
            })
            .expect("seed auth user");
        id
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn alter_deactivate_and_purge_replicate_through_metadata_raft() {
        let cluster = crate::control::cluster::test_one_node::boot().await;
        let su = superuser();
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_secs();

        let key_t1 = seed_user(
            &cluster.state,
            1,
            "idp-a",
            "alice",
            now.saturating_sub(200_000),
        );
        let key_t2 = seed_user(&cluster.state, 2, "idp-b", "alice", now);

        // Bare ambiguous subject fails before touching Raft or local state.
        let ambiguous = handle_auth_user(
            &cluster.state,
            &su,
            &["DEACTIVATE", "AUTH", "USER", "'alice'"],
        )
        .await;
        assert!(ambiguous.is_err());

        // ALTER status to read_only replicates to both cache and redb catalog.
        handle_auth_user(
            &cluster.state,
            &su,
            &[
                "ALTER",
                "AUTH",
                "USER",
                &key_t1,
                "SET",
                "STATUS",
                "read_only",
            ],
        )
        .await
        .expect("alter auth user status");
        assert_eq!(
            cluster.state.auth_users.get_status(&key_t1),
            Some(AuthStatus::ReadOnly)
        );
        let stored_t1 = cluster
            .state
            .credentials
            .catalog()
            .get_auth_user(&key_t1)
            .expect("read catalog")
            .expect("replicated into redb");
        assert_eq!(stored_t1.status, "read_only");

        // DEACTIVATE replicates Suspended and leaves tenant 2 untouched.
        handle_auth_user(
            &cluster.state,
            &su,
            &["DEACTIVATE", "AUTH", "USER", &key_t1],
        )
        .await
        .expect("deactivate auth user");
        assert_eq!(
            cluster.state.auth_users.get_status(&key_t1),
            Some(AuthStatus::Suspended)
        );
        assert_eq!(
            cluster.state.auth_users.get_status(&key_t2),
            Some(AuthStatus::Active)
        );

        // PURGE replicates DeleteAuthUser to both cache and redb catalog.
        purge_auth_users(
            &cluster.state,
            &su,
            &["PURGE", "AUTH", "USERS", "INACTIVE", "FOR", "1d"],
        )
        .await
        .expect("purge auth users");
        assert!(cluster.state.auth_users.get(&key_t1).is_none());
        assert!(
            cluster
                .state
                .credentials
                .catalog()
                .get_auth_user(&key_t1)
                .expect("read catalog")
                .is_none()
        );
        assert!(cluster.state.auth_users.get(&key_t2).is_some());

        cluster.shutdown().await;
    }

    #[test]
    fn parse_duration_secs_rejects_u64_overflow() {
        assert_eq!(parse_duration_secs("90d"), Some(90 * 86_400));
        assert_eq!(parse_duration_secs("24h"), Some(24 * 3_600));
        assert_eq!(parse_duration_secs("3600s"), Some(3_600));
        assert_eq!(parse_duration_secs("42"), Some(42));

        // Exact boundary and first overflowing values for days and hours.
        assert_eq!(
            parse_duration_secs("213503982334601d"),
            Some(213_503_982_334_601 * 86_400)
        );
        assert_eq!(parse_duration_secs("213503982334602d"), None);
        assert_eq!(parse_duration_secs("18446744073709551615d"), None);

        assert_eq!(
            parse_duration_secs("5124095576030431h"),
            Some(5_124_095_576_030_431 * 3_600)
        );
        assert_eq!(parse_duration_secs("5124095576030432h"), None);
        assert_eq!(parse_duration_secs("18446744073709551615h"), None);
    }
}
