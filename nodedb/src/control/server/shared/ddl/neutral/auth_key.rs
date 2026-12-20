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
    let rate_limit = parse_rate_limit(parts)?;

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
    let overlap_hours = parse_overlap_hours(parts)?;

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

/// The `RATE_LIMIT <n>` clause. No clause is `0`, no limit. A missing or
/// non-numeric value is refused, so a typo never reads as "no limit".
fn parse_rate_limit(parts: &[&str]) -> Result<u64, DdlError> {
    match parts
        .iter()
        .position(|p| p.eq_ignore_ascii_case("RATE_LIMIT"))
    {
        None => Ok(0),
        Some(at) => {
            let value = parts.get(at + 1).copied().unwrap_or("");
            value
                .parse::<u64>()
                .map_err(|_| err("42601", format!("invalid RATE_LIMIT: '{value}'")))
        }
    }
}

/// The `OVERLAP <n>[h]` clause. No clause is 24 hours. A missing or
/// non-numeric value is refused, so a typo never reads as the default.
fn parse_overlap_hours(parts: &[&str]) -> Result<u64, DdlError> {
    match parts.iter().position(|p| p.eq_ignore_ascii_case("OVERLAP")) {
        None => Ok(24),
        Some(at) => {
            let value = parts.get(at + 1).copied().unwrap_or("");
            value
                .strip_suffix('h')
                .unwrap_or(value)
                .parse::<u64>()
                .map_err(|_| err("42601", format!("invalid OVERLAP hours: '{value}'")))
        }
    }
}

#[cfg(test)]
mod clause_tests {
    use super::{parse_overlap_hours, parse_rate_limit};

    fn parts(sql: &str) -> Vec<&str> {
        sql.split_whitespace().collect()
    }

    #[test]
    fn a_missing_clause_takes_its_default() {
        assert_eq!(parse_rate_limit(&parts("CREATE AUTH KEY")).unwrap(), 0);
        assert_eq!(
            parse_overlap_hours(&parts("ROTATE AUTH KEY 'k'")).unwrap(),
            24
        );
    }

    #[test]
    fn a_numeric_value_is_read() {
        assert_eq!(
            parse_rate_limit(&parts("X RATE_LIMIT 50 EXPIRES 5d")).unwrap(),
            50
        );
        assert_eq!(parse_overlap_hours(&parts("X OVERLAP 6h")).unwrap(), 6);
        assert_eq!(parse_overlap_hours(&parts("X OVERLAP 6")).unwrap(), 6);
    }

    #[test]
    fn a_missing_or_malformed_value_is_refused() {
        for sql in ["X RATE_LIMIT", "X RATE_LIMIT abc", "X RATE_LIMIT -1"] {
            let refused = parse_rate_limit(&parts(sql)).expect_err(sql);
            assert_eq!(refused.sqlstate, "42601", "{sql}");
        }
        for sql in ["X OVERLAP", "X OVERLAP soon", "X OVERLAP -2h"] {
            let refused = parse_overlap_hours(&parts(sql)).expect_err(sql);
            assert_eq!(refused.sqlstate, "42601", "{sql}");
        }
    }
}

#[cfg(test)]
#[path = "auth_key_tests.rs"]
mod tests;
