// SPDX-License-Identifier: BUSL-1.1

//! Protocol-neutral scope query DDL commands: ALTER SCOPE, SHOW MY SCOPES,
//! SHOW SCOPES FOR.
//!
//! The superuser gate, `scope_defs` / `scope_grants` / `orgs` catalog reads
//! and mutations, and `audit_record` side effects run here. The result is the
//! protocol-neutral [`DdlResult`] over [`ShapedRows`].

use crate::control::server::response_shape::types::ColumnSpec;
use crate::control::server::response_shape::types::DdlColType;
use serde_json::{Map, Value as JsonValue};

use crate::control::security::identity::AuthenticatedIdentity;
use crate::control::server::response_shape::types::ShapedRows;
use crate::control::state::SharedState;

use super::super::result::{DdlError, DdlResult};

/// Construct a [`DdlError`] from a SQLSTATE code and a message.
fn err(sqlstate: &str, message: impl Into<String>) -> DdlError {
    DdlError::new(sqlstate, message)
}

/// The new grants and includes. `None` leaves that list as it is.
type ScopeChanges = (Option<Vec<(String, String)>>, Option<Vec<String>>);

/// Parse the clauses after `SET`. An unread token is refused, because the
/// store replaces the grant list with what this returns.
fn parse_scope_changes(def_parts: &[&str]) -> Result<ScopeChanges, DdlError> {
    let name = |token: &str| token.trim_end_matches(',').trim_matches('\'').to_string();
    let mut grants = Vec::new();
    let mut includes = Vec::new();

    let mut i = 0;
    while i < def_parts.len() {
        let token = def_parts[i].trim_matches(',').to_uppercase();
        match token.as_str() {
            "" | "GRANTS" => i += 1,
            "INCLUDE" => {
                let scope = def_parts
                    .get(i + 1)
                    .ok_or_else(|| err("42601", "INCLUDE requires a scope name"))?;
                includes.push(name(scope));
                i += 2;
            }
            "READ" | "WRITE" | "CREATE" | "DROP" | "ALTER" | "ADMIN" | "BACKUP" => {
                if i + 2 >= def_parts.len() || !def_parts[i + 1].eq_ignore_ascii_case("ON") {
                    return Err(err("42601", "expected <perm> ON <collection>"));
                }
                grants.push((token.to_lowercase(), name(def_parts[i + 2])));
                i += 3;
            }
            _ => {
                return Err(err(
                    "42601",
                    format!("unexpected token in ALTER SCOPE: {}", def_parts[i]),
                ));
            }
        }
    }

    // `SET GRANTS` with no grant names nothing to store.
    if grants.is_empty() && includes.is_empty() {
        return Err(err("42601", "ALTER SCOPE requires a grant or an INCLUDE"));
    }
    Ok((
        (!grants.is_empty()).then_some(grants),
        (!includes.is_empty()).then_some(includes),
    ))
}

/// ALTER SCOPE '<name>' SET GRANTS <perm> ON <coll> [, ...] [INCLUDE '<scope>']
pub fn alter_scope(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    parts: &[&str],
) -> Result<Vec<DdlResult>, DdlError> {
    if !identity.is_superuser {
        return Err(err("42501", "permission denied: requires superuser"));
    }
    if parts.len() < 5 {
        return Err(err(
            "42601",
            "syntax: ALTER SCOPE '<name>' SET GRANTS <perm> ON <coll> [, ...] [INCLUDE '<scope>']",
        ));
    }

    let scope_name = parts[2].trim_matches('\'');
    let set_idx = parts
        .iter()
        .position(|p| p.to_uppercase() == "SET")
        .ok_or_else(|| err("42601", "missing SET keyword"))?;

    let (grants_opt, includes_opt) = parse_scope_changes(&parts[set_idx + 1..])?;

    super::audit_intent::record_action_intent(
        state,
        identity,
        Some(identity.tenant_id),
        &format!("ALTER SCOPE '{scope_name}'"),
    )?;
    let found = state
        .scope_defs
        .alter(scope_name, grants_opt, includes_opt)
        .map_err(|e| err("42601", e.to_string()))?;

    if !found {
        return Err(err("42704", format!("scope '{scope_name}' not found")));
    }

    state.audit_record(
        crate::control::security::audit::AuditEvent::AdminAction,
        Some(identity.tenant_id),
        &identity.username,
        &format!("altered scope '{scope_name}'"),
    );

    Ok(vec![DdlResult::Status {
        command: "ALTER SCOPE".to_string(),
        rows_affected: None,
    }])
}

/// Columns of `show_my_scopes`.
pub(crate) const SHOW_MY_SCOPES_COLUMNS: &[ColumnSpec] = &[
    ColumnSpec::new("scope", DdlColType::Text),
    ColumnSpec::new("source", DdlColType::Text),
];

/// SHOW MY SCOPES — show effective scopes for the current user.
pub fn show_my_scopes(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    _parts: &[&str],
) -> Result<Vec<DdlResult>, DdlError> {
    let user_id = identity.user_id.to_string();
    let org_ids = state.orgs.orgs_for_user(&user_id);
    let effective = state.scope_grants.effective_scopes(&user_id, &org_ids);

    let columns = ColumnSpec::names(SHOW_MY_SCOPES_COLUMNS);

    let mut rows = Vec::new();
    for scope_name in &effective {
        let source = if state
            .scope_grants
            .scopes_for("user", &user_id)
            .contains(scope_name)
        {
            "direct"
        } else {
            "org"
        };
        let mut row = Map::new();
        row.insert("scope".to_string(), JsonValue::String(scope_name.clone()));
        row.insert("source".to_string(), JsonValue::String(source.to_string()));
        rows.push(row);
    }

    Ok(vec![DdlResult::Rows(ShapedRows::text_rows(columns, rows))])
}

/// Columns of `show_scopes_for`.
pub(crate) const SHOW_SCOPES_FOR_COLUMNS: &[ColumnSpec] =
    &[ColumnSpec::new("scope", DdlColType::Text)];

/// SHOW SCOPES FOR USER '<id>' / SHOW SCOPES FOR ORG '<id>'
pub fn show_scopes_for(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    parts: &[&str],
) -> Result<Vec<DdlResult>, DdlError> {
    // SHOW SCOPES FOR <USER|ORG> '<id>'
    if parts.len() < 5 {
        return Err(err("42601", "syntax: SHOW SCOPES FOR <USER|ORG> '<id>'"));
    }

    let grantee_type = parts[3].to_lowercase();
    let grantee_id = parts[4].trim_matches('\'');
    if !super::tenant_visibility::grantee_visible(state, identity, &grantee_type, grantee_id) {
        return Err(err(
            "42704",
            format!("{grantee_type} '{grantee_id}' not found"),
        ));
    }

    let scopes = match grantee_type.as_str() {
        "user" => {
            let org_ids = state.orgs.orgs_for_user(grantee_id);
            state.scope_grants.effective_scopes(grantee_id, &org_ids)
        }
        "org" => state
            .scope_grants
            .scopes_for("org", grantee_id)
            .into_iter()
            .collect(),
        _ => return Err(err("42601", "expected USER or ORG")),
    };

    let columns = ColumnSpec::names(SHOW_SCOPES_FOR_COLUMNS);
    let rows: Vec<_> = scopes
        .iter()
        .map(|s| {
            let mut row = Map::new();
            row.insert("scope".to_string(), JsonValue::String(s.clone()));
            row
        })
        .collect();

    Ok(vec![DdlResult::Rows(ShapedRows::text_rows(columns, rows))])
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn backup_grant_is_kept() {
        let (grants, includes) =
            parse_scope_changes(&["GRANTS", "BACKUP", "ON", "'tenant:1',"]).unwrap();
        assert_eq!(
            grants,
            Some(vec![("backup".to_string(), "tenant:1".to_string())])
        );
        assert_eq!(includes, None);
    }

    #[test]
    fn unread_clause_does_not_clear_the_grants() {
        for parts in [
            &["GRANTS"][..],
            &["GRANTS", "BOGUS", "ON", "c"][..],
            &["GRANTS", "READ", "c"][..],
            &["INCLUDE"][..],
        ] {
            assert_eq!(parse_scope_changes(parts).unwrap_err().sqlstate, "42601");
        }
    }
}
