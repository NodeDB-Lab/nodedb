// SPDX-License-Identifier: BUSL-1.1

//! Protocol-neutral impersonation & delegation DDL commands.
//!
//! ```sql
//! IMPERSONATE AUTH USER 'user_42'
//! STOP IMPERSONATION
//! DELEGATE AUTH USER 'bob' AS AUTH USER 'alice' SCOPES 'profile:read' EXPIRES 7d REASON 'vacation'
//! REVOKE DELEGATION FROM 'bob' AS 'alice'
//! SHOW DELEGATIONS
//! ```
//!
//! All five handlers mutate
//! or read the GLOBAL `state.impersonation` registry (keyed by user_id, not
//! by connection) plus the audit log — not the current connection's identity
//! — so they carry no per-connection state. The superuser / delegator gates,
//! the token parsing (`AS` / `SCOPES` / `EXPIRES` / `REASON` extraction), the
//! registry calls, and the audit records run here. The result is the
//! protocol-neutral [`DdlResult`] / [`DdlError`].

use crate::control::server::response_shape::types::ColumnSpec;
use crate::control::server::response_shape::types::DdlColType;
use serde_json::{Map, Value as JsonValue};

use crate::control::security::identity::{AuthMethod, AuthenticatedIdentity};
use crate::control::server::response_shape::types::ShapedRows;
use crate::control::state::SharedState;

use super::super::result::{DdlError, DdlResult};
use super::auth_support::scope_names_in;

fn is_delegator_or_superuser(identity: &AuthenticatedIdentity, delegator_id: &str) -> bool {
    identity.is_superuser
        || (!matches!(identity.auth_method, AuthMethod::OidcBearer)
            && identity.user_id.to_string() == delegator_id)
}

fn err(sqlstate: &str, message: impl Into<String>) -> DdlError {
    DdlError::new(sqlstate, message)
}

fn status(command: &str) -> Vec<DdlResult> {
    vec![DdlResult::Status {
        command: command.to_string(),
        rows_affected: None,
    }]
}

/// IMPERSONATE AUTH USER '<target_user_id>'
pub fn impersonate(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    parts: &[&str],
) -> Result<Vec<DdlResult>, DdlError> {
    if !identity.is_superuser {
        return Err(err("42501", "permission denied: requires superuser"));
    }
    if parts.len() < 4 {
        return Err(err("42601", "syntax: IMPERSONATE AUTH USER '<user_id>'"));
    }
    let target_id = parts[3].trim_matches('\'');

    let op_key = format!("IMPERSONATE AUTH USER '{target_id}'");
    let gate =
        super::emergency_ddl::two_party_gate(state, identity, "IMPERSONATE AUTH USER", &op_key)?;
    let approvers = gate.approvers(identity);

    super::audit_intent::record_action_intent(
        state,
        identity,
        Some(identity.tenant_id),
        &format!("{approvers} impersonating {target_id}"),
    )?;
    state
        .impersonation
        .start_impersonation(
            &identity.user_id.to_string(),
            &identity.username,
            target_id,
            target_id,
        )
        .map_err(|e| err("42000", e.to_string()))?;

    state.audit_record(
        crate::control::security::audit::AuditEvent::AdminAction,
        Some(identity.tenant_id),
        &identity.username,
        &format!("{approvers} impersonating {target_id}"),
    );

    Ok(status("IMPERSONATE"))
}

/// STOP IMPERSONATION
pub fn stop_impersonation(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    _parts: &[&str],
) -> Result<Vec<DdlResult>, DdlError> {
    let stopped = state
        .impersonation
        .stop_impersonation(&identity.user_id.to_string());
    if !stopped {
        return Err(err("42000", "not currently impersonating anyone"));
    }

    state.audit_record(
        crate::control::security::audit::AuditEvent::AdminAction,
        Some(identity.tenant_id),
        &identity.username,
        "impersonation stopped",
    );

    Ok(status("STOP IMPERSONATION"))
}

const DELEGATE_SYNTAX: &str = "syntax: DELEGATE AUTH USER '<delegate>' AS AUTH USER '<delegator>' SCOPES '...' [EXPIRES <dur>] [REASON '...']";

/// The clauses of one `DELEGATE` statement.
#[derive(Debug)]
struct Delegation<'a> {
    delegate_id: &'a str,
    delegator_id: &'a str,
    scopes: Vec<String>,
    expires_secs: u64,
    reason: String,
}

fn parse_delegation<'a>(parts: &[&'a str]) -> Result<Delegation<'a>, DdlError> {
    let syntax = || err("42601", DELEGATE_SYNTAX);
    let keyword =
        |at: usize, word: &str| parts.get(at).is_some_and(|p| p.eq_ignore_ascii_case(word));
    let shape = [
        (1, "AUTH"),
        (2, "USER"),
        (4, "AS"),
        (5, "AUTH"),
        (6, "USER"),
        (8, "SCOPES"),
    ];
    if !shape.iter().all(|(at, word)| keyword(*at, word)) {
        return Err(syntax());
    }
    let id = |at: usize| {
        parts
            .get(at)
            .map(|s| s.trim_matches('\''))
            .filter(|s| !s.is_empty())
            .ok_or_else(syntax)
    };

    let mut at = 9;
    let mut scopes = Vec::new();
    while let Some(token) = parts.get(at) {
        if token.eq_ignore_ascii_case("EXPIRES") || token.eq_ignore_ascii_case("REASON") {
            break;
        }
        scopes.extend(scope_names_in(token));
        at += 1;
    }
    if scopes.is_empty() {
        return Err(syntax());
    }

    let mut expires_secs = 86_400; // Default 1 day.
    if keyword(at, "EXPIRES") {
        let value = parts.get(at + 1).ok_or_else(syntax)?;
        expires_secs =
            crate::control::server::shared::ddl::neutral::auth_user::parse_duration_public(value)
                .ok_or_else(|| err("42601", format!("invalid EXPIRES duration: {value}")))?;
        at += 2;
    }

    let mut reason = String::new();
    if keyword(at, "REASON") {
        let quoted = parts[at + 1..].join(" ");
        reason = quoted
            .strip_prefix('\'')
            .and_then(|rest| rest.strip_suffix('\''))
            .filter(|inner| !inner.contains('\''))
            .ok_or_else(|| {
                err(
                    "42601",
                    format!("invalid REASON, expected one quoted string: {quoted}"),
                )
            })?
            .to_string();
    } else if at < parts.len() {
        return Err(syntax());
    }

    Ok(Delegation {
        delegate_id: id(3)?,
        delegator_id: id(7)?,
        scopes,
        expires_secs,
        reason,
    })
}

/// DELEGATE AUTH USER '<delegate>' AS AUTH USER '<delegator>' SCOPES '...' EXPIRES <dur> REASON '...'
pub fn delegate(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    parts: &[&str],
) -> Result<Vec<DdlResult>, DdlError> {
    let Delegation {
        delegate_id,
        delegator_id,
        scopes,
        expires_secs,
        reason,
    } = parse_delegation(parts)?;

    // Only the delegator or a superuser can create delegations.
    if !is_delegator_or_superuser(identity, delegator_id) {
        return Err(err("42501", "can only delegate your own scopes"));
    }

    use super::tenant_visibility::auth_user_visible;
    if !auth_user_visible(state, identity, delegator_id)
        || !auth_user_visible(state, identity, delegate_id)
    {
        return Err(err("42704", "auth user not found"));
    }

    // A delegation grants scopes, so its record comes first.
    super::audit_intent::record_action_intent(
        state,
        identity,
        Some(identity.tenant_id),
        &format!("DELEGATE scopes from '{delegator_id}' to '{delegate_id}': {reason}"),
    )?;
    state
        .impersonation
        .delegate(delegator_id, delegate_id, scopes, expires_secs, &reason)
        .map_err(DdlError::from)?;

    state.audit_record(
        crate::control::security::audit::AuditEvent::PrivilegeChange,
        Some(identity.tenant_id),
        &identity.username,
        &format!("delegated scopes from '{delegator_id}' to '{delegate_id}': {reason}"),
    );

    Ok(status("DELEGATE"))
}

/// REVOKE DELEGATION FROM '<delegate>' AS '<delegator>'
pub fn revoke_delegation(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    parts: &[&str],
) -> Result<Vec<DdlResult>, DdlError> {
    if parts.len() < 5 {
        return Err(err(
            "42601",
            "syntax: REVOKE DELEGATION FROM '<delegate>' AS '<delegator>'",
        ));
    }
    let delegate_id = parts.get(3).map(|s| s.trim_matches('\'')).unwrap_or("");
    let delegator_id = parts.get(5).map(|s| s.trim_matches('\'')).unwrap_or("");

    // Only the delegator or a superuser can revoke delegations.
    if !is_delegator_or_superuser(identity, delegator_id) {
        return Err(err("42501", "can only revoke your own delegations"));
    }

    use super::tenant_visibility::auth_user_visible;
    if !auth_user_visible(state, identity, delegator_id)
        || !auth_user_visible(state, identity, delegate_id)
    {
        return Err(err("42704", "delegation not found"));
    }

    state
        .impersonation
        .revoke_delegation(delegator_id, delegate_id);

    state.audit_record(
        crate::control::security::audit::AuditEvent::PrivilegeChange,
        Some(identity.tenant_id),
        &identity.username,
        &format!("revoked delegation from '{delegator_id}' to '{delegate_id}'"),
    );

    Ok(status("REVOKE DELEGATION"))
}

/// Columns of `show_delegations`.
pub(crate) const SHOW_DELEGATIONS_COLUMNS: &[ColumnSpec] = &[
    ColumnSpec::new("delegator", DdlColType::Text),
    ColumnSpec::new("delegate", DdlColType::Text),
    ColumnSpec::new("scopes", DdlColType::Text),
    ColumnSpec::new("expires_at", DdlColType::Text),
    ColumnSpec::new("reason", DdlColType::Text),
];

/// SHOW DELEGATIONS
pub fn show_delegations(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    _parts: &[&str],
) -> Result<Vec<DdlResult>, DdlError> {
    use super::tenant_visibility::auth_user_visible;
    let mut delegations = state.impersonation.list_delegations();
    delegations.retain(|d| {
        auth_user_visible(state, identity, &d.delegator_user_id)
            && auth_user_visible(state, identity, &d.delegate_user_id)
    });

    let columns = ColumnSpec::names(SHOW_DELEGATIONS_COLUMNS);

    let rows: Vec<Map<String, JsonValue>> = delegations
        .iter()
        .map(|d| {
            let mut row = Map::new();
            row.insert(
                "delegator".to_string(),
                JsonValue::String(d.delegator_user_id.clone()),
            );
            row.insert(
                "delegate".to_string(),
                JsonValue::String(d.delegate_user_id.clone()),
            );
            row.insert("scopes".to_string(), JsonValue::String(d.scopes.join(", ")));
            row.insert(
                "expires_at".to_string(),
                JsonValue::String(d.expires_at.to_string()),
            );
            row.insert("reason".to_string(), JsonValue::String(d.reason.clone()));
            row
        })
        .collect();

    Ok(vec![DdlResult::Rows(ShapedRows::text_rows(columns, rows))])
}

#[cfg(test)]
mod delegation_tests {
    use super::parse_delegation;

    fn parts(statement: &str) -> Vec<&str> {
        statement.split_whitespace().collect()
    }

    #[test]
    fn reads_a_full_statement() {
        let tokens = parts(
            "DELEGATE AUTH USER 'b' AS AUTH USER 'a' SCOPES 'x', 'y' EXPIRES 1h REASON 'on leave'",
        );
        let parsed = parse_delegation(&tokens).unwrap();
        assert_eq!((parsed.delegate_id, parsed.delegator_id), ("b", "a"));
        assert_eq!(parsed.scopes, vec!["x", "y"]);
        assert_eq!(parsed.expires_secs, 3600);
        assert_eq!(parsed.reason, "on leave");
    }

    #[test]
    fn reads_scopes_written_without_a_space_after_the_comma() {
        let tokens = parts("DELEGATE AUTH USER 'b' AS AUTH USER 'a' SCOPES 'x','y' EXPIRES 1h");
        let parsed = parse_delegation(&tokens).unwrap();
        assert_eq!(parsed.scopes, vec!["x", "y"]);
    }

    #[test]
    fn refuses_a_reason_that_is_not_one_quoted_string() {
        for statement in [
            "DELEGATE AUTH USER 'b' AS AUTH USER 'a' SCOPES 's' REASON 'x",
            "DELEGATE AUTH USER 'b' AS AUTH USER 'a' SCOPES 's' REASON x'",
            "DELEGATE AUTH USER 'b' AS AUTH USER 'a' SCOPES 's' REASON 'x' y",
            "DELEGATE AUTH USER 'b' AS AUTH USER 'a' SCOPES 's' REASON x",
            "DELEGATE AUTH USER 'b' AS AUTH USER 'a' SCOPES 's' REASON",
        ] {
            let refused = parse_delegation(&parts(statement)).expect_err(statement);
            assert_eq!(refused.sqlstate, "42601", "{statement}");
        }
    }

    #[test]
    fn reads_a_reason_of_several_words() {
        let tokens =
            parts("DELEGATE AUTH USER 'b' AS AUTH USER 'a' SCOPES 's' REASON 'on long leave'");
        assert_eq!(parse_delegation(&tokens).unwrap().reason, "on long leave");
    }

    #[test]
    fn refuses_malformed_statements() {
        for statement in [
            "DELEGATE AUTH USER 'b' AS 'x' 'y' 'a' SCOPES 's'",
            "DELEGATE AUTH USER 'b' AS AUTH USER '' SCOPES 's'",
            "DELEGATE AUTH USER 'b' AS AUTH USER 'a' REASON 'none'",
            "DELEGATE AUTH USER 'b' AS AUTH USER 'a' SCOPES 's' EXPIRES soon",
        ] {
            assert!(parse_delegation(&parts(statement)).is_err(), "{statement}");
        }
    }
}
