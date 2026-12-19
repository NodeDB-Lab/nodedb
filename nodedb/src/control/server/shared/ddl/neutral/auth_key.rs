// SPDX-License-Identifier: BUSL-1.1

//! Protocol-neutral auth-scoped API key DDL commands.
//!
//! ```sql
//! CREATE AUTH KEY FOR AUTH USER 'x' WITH SCOPES 'profile:read' [RATE_LIMIT 100] [EXPIRES 30d]
//! ROTATE AUTH KEY '<key_id>' [OVERLAP 24h]
//! LIST AUTH KEYS [FOR AUTH USER 'x']
//! ```
//!
//! The superuser gate, token creation / rotation, listing, and
//! `audit_record` side effects run here. The result is the protocol-neutral
//! [`DdlResult`] over [`ShapedRows`].

use crate::control::server::response_shape::types::ColumnSpec;
use crate::control::server::response_shape::types::DdlColType;
use serde_json::{Map, Value as JsonValue};

use crate::control::security::identity::AuthenticatedIdentity;
use crate::control::server::response_shape::types::ShapedRows;
use crate::control::state::SharedState;

use super::super::result::{DdlError, DdlResult};
use super::auth_support::scope_names_in;

/// Construct a [`DdlError`] from a SQLSTATE code and a message.
fn err(sqlstate: &str, message: impl Into<String>) -> DdlError {
    DdlError::new(sqlstate, message)
}

/// Columns of `create_auth_key`.
pub(crate) const CREATE_AUTH_KEY_COLUMNS: &[ColumnSpec] =
    &[ColumnSpec::new("auth_api_key", DdlColType::Text)];

/// CREATE AUTH KEY FOR AUTH USER '<id>' WITH SCOPES '...' [RATE_LIMIT N] [EXPIRES Nd]
pub fn create_auth_key(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    parts: &[&str],
) -> Result<Vec<DdlResult>, DdlError> {
    if !identity.is_superuser {
        return Err(err("42501", "permission denied: requires superuser"));
    }
    // CREATE AUTH KEY FOR AUTH USER '<id>' ...
    if parts.len() < 6 {
        return Err(err(
            "42601",
            "syntax: CREATE AUTH KEY FOR AUTH USER '<id>' [WITH SCOPES '...'] [RATE_LIMIT N] [EXPIRES Nd]",
        ));
    }
    let auth_user_id = parts[5].trim_matches('\'');

    // Parse scopes.
    let scopes: Vec<String> = parts
        .iter()
        .position(|p| p.to_uppercase() == "SCOPES")
        .map(|i| {
            parts[i + 1..]
                .iter()
                .take_while(|p| {
                    let u = p.to_uppercase();
                    u != "RATE_LIMIT" && u != "EXPIRES"
                })
                .flat_map(|s| scope_names_in(s))
                .collect()
        })
        .unwrap_or_default();

    // Parse rate limit.
    let rate_limit = parts
        .iter()
        .position(|p| p.to_uppercase() == "RATE_LIMIT")
        .and_then(|i| parts.get(i + 1))
        .and_then(|s| s.parse::<u64>().ok())
        .unwrap_or(0);

    // Parse expires. 0 means the key never expires, so an unreadable or zero
    // value is refused. Omit EXPIRES for a key that never expires.
    let expires_days = match parts.iter().position(|p| p.eq_ignore_ascii_case("EXPIRES")) {
        None => 0,
        Some(at) => {
            let value = parts.get(at + 1).copied().unwrap_or("");
            value
                .trim_matches('\'')
                .strip_suffix('d')
                .unwrap_or_else(|| value.trim_matches('\''))
                .parse::<u64>()
                .ok()
                .filter(|days| *days > 0)
                .ok_or_else(|| err("42601", format!("invalid EXPIRES days: '{value}'")))?
        }
    };

    super::audit_intent::record_action_intent(
        state,
        identity,
        Some(identity.tenant_id),
        &format!("CREATE AUTH KEY for user '{auth_user_id}'"),
    )?;
    let token = state.auth_api_keys.create_key(
        auth_user_id,
        identity.tenant_id.as_u64(),
        scopes,
        rate_limit,
        0, // burst = use default
        expires_days,
    )?;

    state.audit_record(
        crate::control::security::audit::AuditEvent::PrivilegeChange,
        Some(identity.tenant_id),
        &identity.username,
        &format!("created auth API key for user '{auth_user_id}'"),
    );

    let mut row = Map::new();
    row.insert("auth_api_key".to_string(), JsonValue::String(token));
    Ok(vec![DdlResult::Rows(ShapedRows::text_rows(
        ColumnSpec::names(CREATE_AUTH_KEY_COLUMNS),
        vec![row],
    ))])
}

/// Columns of `rotate_auth_key`.
pub(crate) const ROTATE_AUTH_KEY_COLUMNS: &[ColumnSpec] =
    &[ColumnSpec::new("new_auth_api_key", DdlColType::Text)];

/// ROTATE AUTH KEY '<key_id>' [OVERLAP 24h]
pub fn rotate_auth_key(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    parts: &[&str],
) -> Result<Vec<DdlResult>, DdlError> {
    if !identity.is_superuser {
        return Err(err("42501", "permission denied: requires superuser"));
    }
    if parts.len() < 4 {
        return Err(err(
            "42601",
            "syntax: ROTATE AUTH KEY '<key_id>' [OVERLAP 24h]",
        ));
    }
    let key_id = parts[3].trim_matches('\'');
    let overlap_hours = parts
        .iter()
        .position(|p| p.to_uppercase() == "OVERLAP")
        .and_then(|i| parts.get(i + 1))
        .and_then(|s| s.trim_end_matches('h').parse::<u64>().ok())
        .unwrap_or(24);

    super::audit_intent::record_action_intent(
        state,
        identity,
        Some(identity.tenant_id),
        &format!("ROTATE AUTH KEY '{key_id}' (overlap {overlap_hours}h)"),
    )?;
    let new_token = state
        .auth_api_keys
        .rotate(key_id, overlap_hours)?
        .ok_or_else(|| err("42704", format!("auth key '{key_id}' not found")))?;

    state.audit_record(
        crate::control::security::audit::AuditEvent::PrivilegeChange,
        Some(identity.tenant_id),
        &identity.username,
        &format!("rotated auth key '{key_id}' (overlap {overlap_hours}h)"),
    );

    let mut row = Map::new();
    row.insert("new_auth_api_key".to_string(), JsonValue::String(new_token));
    Ok(vec![DdlResult::Rows(ShapedRows::text_rows(
        ColumnSpec::names(ROTATE_AUTH_KEY_COLUMNS),
        vec![row],
    ))])
}

/// Columns of `list_auth_keys`.
pub(crate) const LIST_AUTH_KEYS_COLUMNS: &[ColumnSpec] = &[
    ColumnSpec::new("key_id", DdlColType::Text),
    ColumnSpec::new("auth_user_id", DdlColType::Text),
    ColumnSpec::new("scopes", DdlColType::Text),
    ColumnSpec::new("rate_limit", DdlColType::Text),
    ColumnSpec::new("expires_at", DdlColType::Text),
    ColumnSpec::new("last_used_at", DdlColType::Text),
    ColumnSpec::new("last_used_ip", DdlColType::Text),
];

/// LIST AUTH KEYS [FOR AUTH USER '<id>']
pub fn list_auth_keys(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    parts: &[&str],
) -> Result<Vec<DdlResult>, DdlError> {
    super::auth_support::require_tenant_admin(identity, "list auth keys")?;

    let user_filter = parts
        .iter()
        .position(|p| p.to_uppercase() == "USER")
        .and_then(|i| parts.get(i + 1))
        .map(|s| s.trim_matches('\''));

    let mut keys = if let Some(uid) = user_filter {
        state.auth_api_keys.list_for_user(uid)
    } else {
        state.auth_api_keys.list_all()
    };
    // A caller without the superuser flag lists keys of its own tenant only.
    if !identity.is_superuser {
        keys.retain(|k| k.tenant_id == identity.tenant_id.as_u64());
    }

    let columns = ColumnSpec::names(LIST_AUTH_KEYS_COLUMNS);

    let rows: Vec<_> = keys
        .iter()
        .map(|k| {
            let mut row = Map::new();
            row.insert("key_id".to_string(), JsonValue::String(k.key_id.clone()));
            row.insert(
                "auth_user_id".to_string(),
                JsonValue::String(k.auth_user_id.clone()),
            );
            row.insert("scopes".to_string(), JsonValue::String(k.scopes.join(", ")));
            row.insert(
                "rate_limit".to_string(),
                JsonValue::String(k.rate_limit_qps.to_string()),
            );
            row.insert(
                "expires_at".to_string(),
                JsonValue::String(if k.expires_at == 0 {
                    "never".into()
                } else {
                    k.expires_at.to_string()
                }),
            );
            row.insert(
                "last_used_at".to_string(),
                JsonValue::String(if k.last_used_at == 0 {
                    "never".into()
                } else {
                    k.last_used_at.to_string()
                }),
            );
            row.insert(
                "last_used_ip".to_string(),
                JsonValue::String(k.last_used_ip.clone()),
            );
            row
        })
        .collect();

    Ok(vec![DdlResult::Rows(ShapedRows::text_rows(columns, rows))])
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use super::*;
    use crate::bridge::dispatch::Dispatcher;
    use crate::control::security::identity::{AuthMethod, DatabaseSet, Role};
    use crate::types::TenantId;
    use crate::wal::WalManager;

    fn test_state() -> (Arc<SharedState>, tempfile::TempDir) {
        let dir = tempfile::tempdir().expect("create test directory");
        let wal = Arc::new(
            WalManager::open_for_testing(&dir.path().join("test.wal")).expect("open test WAL"),
        );
        let (dispatcher, _data_sides) = Dispatcher::new(1, 64);
        let state = SharedState::new(dispatcher, wal).expect("construct shared state");
        (state, dir)
    }

    fn with_role(tenant_id: u64, role: Role) -> AuthenticatedIdentity {
        AuthenticatedIdentity::new_regular(
            100,
            "viewer",
            TenantId::new(tenant_id),
            AuthMethod::Trust,
            vec![role],
            None,
            DatabaseSet::All,
        )
    }

    fn superuser() -> AuthenticatedIdentity {
        AuthenticatedIdentity::new_internal_service(
            1,
            "nodedb",
            TenantId::new(1),
            vec![Role::Superuser],
            true,
            None,
            DatabaseSet::All,
        )
    }

    fn row_users(res: Vec<DdlResult>) -> Vec<String> {
        match &res[0] {
            DdlResult::Rows(rows) => rows
                .rows
                .iter()
                .map(|r| {
                    r["auth_user_id"]
                        .as_str()
                        .expect("auth_user_id")
                        .to_string()
                })
                .collect(),
            other => panic!("expected rows, got {other:?}"),
        }
    }

    #[test]
    fn list_auth_keys_scopes_rows_to_caller_tenant_for_non_superusers() {
        let (state, _dir) = test_state();
        state
            .auth_api_keys
            .create_key("u_t1", 1, vec!["read".into()], 0, 0, 0)
            .expect("t1 key");
        state
            .auth_api_keys
            .create_key("u_t2", 2, vec!["read".into()], 0, 0, 0)
            .expect("t2 key");

        let t1 = with_role(1, Role::TenantAdmin);
        let t2 = with_role(2, Role::TenantAdmin);
        let su = superuser();

        let all_t1 = row_users(list_auth_keys(&state, &t1, &["LIST", "AUTH", "KEYS"]).expect("t1"));
        assert_eq!(all_t1, vec!["u_t1".to_string()]);

        let filtered_foreign = row_users(
            list_auth_keys(
                &state,
                &t1,
                &["LIST", "AUTH", "KEYS", "FOR", "AUTH", "USER", "'u_t2'"],
            )
            .expect("foreign filter"),
        );
        assert!(filtered_foreign.is_empty());

        let all_t2 = row_users(list_auth_keys(&state, &t2, &["LIST", "AUTH", "KEYS"]).expect("t2"));
        assert_eq!(all_t2, vec!["u_t2".to_string()]);

        let all_su = row_users(list_auth_keys(&state, &su, &["LIST", "AUTH", "KEYS"]).expect("su"));
        assert_eq!(all_su.len(), 2);
        assert!(all_su.contains(&"u_t1".to_string()));
        assert!(all_su.contains(&"u_t2".to_string()));

        for role in [
            Role::ReadWrite,
            Role::ReadOnly,
            Role::Custom("analyst".into()),
        ] {
            let caller = with_role(1, role);
            for cmd in [
                &["LIST", "AUTH", "KEYS"][..],
                &["LIST", "AUTH", "KEYS", "FOR", "AUTH", "USER", "'u_t1'"][..],
            ] {
                let err = list_auth_keys(&state, &caller, cmd)
                    .expect_err("non-admin caller must be denied");
                assert_eq!(err.sqlstate, "42501");
            }
        }
    }

    #[test]
    fn create_auth_key_refuses_an_unreadable_expiry() {
        let (state, _dir) = test_state();
        let su = superuser();
        for value in ["abc", "-3d", "1.5d", "0", "0d", "''"] {
            let parts = [
                "CREATE", "AUTH", "KEY", "FOR", "AUTH", "USER", "'u1'", "WITH", "SCOPES", "'read'",
                "EXPIRES", value,
            ];
            let e = create_auth_key(&state, &su, &parts).expect_err("unreadable EXPIRES");
            assert_eq!(e.sqlstate, "42601", "{value}");
        }
        let parts = [
            "CREATE", "AUTH", "KEY", "FOR", "AUTH", "USER", "'u1'", "EXPIRES",
        ];
        assert_eq!(
            create_auth_key(&state, &su, &parts).unwrap_err().sqlstate,
            "42601"
        );
        assert!(state.auth_api_keys.list_all().is_empty());
    }
}
