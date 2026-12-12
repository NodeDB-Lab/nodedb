// SPDX-License-Identifier: BUSL-1.1

//! Protocol-neutral EXPLAIN PERMISSION and policy introspection DDL commands.
//!
//! ```sql
//! EXPLAIN PERMISSION READ ON orders FOR AUTH USER 'user_123'
//! EXPLAIN SCOPE FOR AUTH USER 'user_123'
//! ```
//!
//! The permission / scope evaluation reads and the synthetic-identity
//! construction run here. The result is the protocol-neutral `DdlResult` over
//! `ShapedRows`.

use crate::control::server::response_shape::types::ColumnSpec;
use crate::control::server::response_shape::types::DdlColType;
use serde_json::{Map, Value as JsonValue};

use crate::control::security::identity::AuthenticatedIdentity;
use crate::control::security::request_scope::RequestAuthScope;
use crate::control::server::response_shape::types::ShapedRows;
use crate::control::state::SharedState;

use super::super::result::{DdlError, DdlResult};
use super::auth_support::require_tenant_admin;

/// Build a [`DdlError`] from an ANSI SQLSTATE code and a message.
///
/// The SQLSTATE and message reach the client unchanged.
fn ddl_err(sqlstate: &str, message: impl Into<String>) -> DdlError {
    DdlError::new(sqlstate, message)
}

/// How a statement names its target user.
#[derive(Clone, Copy)]
enum TargetKey {
    /// `EXPLAIN PERMISSION`: the user name.
    Username,
    /// `EXPLAIN SCOPE`: the numeric user id, the key scope grants use.
    UserId,
}

/// Let `identity` explain the permissions of `target`.
///
/// A superuser explains any user. Everyone else explains themselves, and a
/// tenant admin also explains the users of their own tenant. A user of another
/// tenant and an unknown user answer the same error, so the answer does not
/// disclose which names or ids exist.
fn authorize_explain_target(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    target: &str,
    key: TargetKey,
) -> Result<(), DdlError> {
    let is_self = match key {
        TargetKey::Username => target == identity.username,
        TargetKey::UserId => target == identity.user_id.to_string(),
    };
    if identity.is_superuser || is_self {
        return Ok(());
    }
    require_tenant_admin(identity, "explain another user's permissions")?;
    let in_tenant = match key {
        TargetKey::Username => state
            .credentials
            .get_user(target)
            .is_some_and(|user| user.tenant_id == identity.tenant_id),
        TargetKey::UserId => state
            .credentials
            .list_users()
            .iter()
            .filter_map(|name| state.credentials.get_user(name))
            .any(|user| user.tenant_id == identity.tenant_id && user.user_id.to_string() == target),
    };
    if in_tenant {
        Ok(())
    } else {
        Err(ddl_err(
            "42704",
            format!("user '{target}' is not an active user of this tenant"),
        ))
    }
}

/// Columns of `explain_permission`.
pub(crate) const EXPLAIN_PERMISSION_COLUMNS: &[ColumnSpec] = &[
    ColumnSpec::new("check", DdlColType::Text),
    ColumnSpec::new("result", DdlColType::Text),
    ColumnSpec::new("source", DdlColType::Text),
];

/// EXPLAIN PERMISSION <perm> ON <collection> FOR AUTH USER '<id>'
pub fn explain_permission(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    database_id: nodedb_types::DatabaseId,
    parts: &[&str],
) -> Result<Vec<DdlResult>, DdlError> {
    // EXPLAIN PERMISSION READ ON orders FOR AUTH USER 'user_123'
    if parts.len() < 8 {
        return Err(ddl_err(
            "42601",
            "syntax: EXPLAIN PERMISSION <perm> ON <collection> FOR AUTH USER '<id>'",
        ));
    }
    let perm = parts[2];
    let collection = parts[4];
    let user_token = if parts.len() >= 9
        && parts[6].eq_ignore_ascii_case("AUTH")
        && parts[7].eq_ignore_ascii_case("USER")
    {
        parts.get(8)
    } else {
        parts.get(7)
    };
    let user_id_str = user_token.map(|s| s.trim_matches('\'')).unwrap_or("");
    authorize_explain_target(state, identity, user_id_str, TargetKey::Username)?;

    // Build a synthetic identity for the target user.
    let target_identity = if let Some(user) = state.credentials.get_user(user_id_str) {
        {
            let is_su = user.is_superuser;
            crate::control::security::identity::AuthenticatedIdentity::from_catalog_principal(
                crate::control::security::identity::CatalogPrincipal {
                    user_id: user.user_id,
                    username: user.username.clone(),
                    tenant_id: user.tenant_id,
                    auth_method: crate::control::security::identity::AuthMethod::Trust,
                    roles: user.roles.clone(),
                    is_superuser: is_su,
                    default_database: None,
                    accessible_databases: crate::control::security::identity::AuthenticatedIdentity::default_database_set(is_su),
                },
            )
        }
    } else {
        // Unknown user — use the requesting identity.
        identity.clone()
    };

    let scope = RequestAuthScope::for_database(&target_identity, state.auth_stores(), database_id)?;
    let explanation = crate::control::security::explain::explain_permission(
        perm,
        collection,
        database_id,
        &target_identity,
        scope.auth(),
        state,
    );

    let columns = ColumnSpec::names(EXPLAIN_PERMISSION_COLUMNS);

    let mut rows: Vec<Map<String, JsonValue>> = explanation
        .steps
        .iter()
        .map(|s| {
            let mut row = Map::new();
            row.insert("check".to_string(), JsonValue::String(s.check.clone()));
            row.insert("result".to_string(), JsonValue::String(s.result.clone()));
            row.insert("source".to_string(), JsonValue::String(s.source.clone()));
            row
        })
        .collect();

    // Final result row.
    let mut row = Map::new();
    row.insert("check".to_string(), JsonValue::String("FINAL".to_string()));
    row.insert(
        "result".to_string(),
        JsonValue::String((if explanation.allowed { "ALLOW" } else { "DENY" }).to_string()),
    );
    row.insert(
        "source".to_string(),
        JsonValue::String(format!("{} on {}", perm, collection)),
    );
    rows.push(row);

    Ok(vec![DdlResult::Rows(ShapedRows::text_rows(columns, rows))])
}

/// Columns of `explain_scope`.
pub(crate) const EXPLAIN_SCOPE_COLUMNS: &[ColumnSpec] = &[
    ColumnSpec::new("scope", DdlColType::Text),
    ColumnSpec::new("source", DdlColType::Text),
    ColumnSpec::new("resolved_grants", DdlColType::Text),
];

/// EXPLAIN SCOPE FOR AUTH USER '<id>'
pub fn explain_scope(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    parts: &[&str],
) -> Result<Vec<DdlResult>, DdlError> {
    if parts.len() < 6 {
        return Err(ddl_err(
            "42601",
            "syntax: EXPLAIN SCOPE FOR AUTH USER '<id>'",
        ));
    }
    let user_id = parts.get(5).map(|s| s.trim_matches('\'')).unwrap_or("");
    authorize_explain_target(state, identity, user_id, TargetKey::UserId)?;
    let org_ids = state.orgs.orgs_for_user(user_id);
    let effective = state.scope_grants.effective_scopes(user_id, &org_ids);

    let columns = ColumnSpec::names(EXPLAIN_SCOPE_COLUMNS);

    let rows: Vec<Map<String, JsonValue>> = effective
        .iter()
        .map(|scope_name| {
            let source = if state
                .scope_grants
                .scopes_for("user", user_id)
                .contains(scope_name)
            {
                "direct (user)"
            } else {
                "inherited (org)"
            };
            let resolved = state.scope_defs.resolve(scope_name);
            let grants_str: Vec<String> = resolved
                .iter()
                .map(|(p, c)| format!("{p} ON {c}"))
                .collect();

            let mut row = Map::new();
            row.insert("scope".to_string(), JsonValue::String(scope_name.clone()));
            row.insert("source".to_string(), JsonValue::String(source.to_string()));
            row.insert(
                "resolved_grants".to_string(),
                JsonValue::String(grants_str.join(", ")),
            );
            row
        })
        .collect();

    Ok(vec![DdlResult::Rows(ShapedRows::text_rows(columns, rows))])
}

/// Columns of `assert_visible`.
pub(crate) const ASSERT_VISIBLE_COLUMNS: &[ColumnSpec] =
    &[ColumnSpec::new("visible", DdlColType::Text)];

/// `SELECT nodedb_assert_visible('<collection>', '<row_id>', '<user_id>')`
///
/// Returns whether RLS lets a user see rows of a collection.
///
/// The target user is resolved in the caller's tenant and the session's
/// database, where the named collection lives.
pub fn assert_visible(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    database_id: nodedb_types::DatabaseId,
    sql: &str,
) -> Result<Vec<DdlResult>, DdlError> {
    let syntax = || {
        ddl_err(
            "42601",
            "syntax: SELECT nodedb_assert_visible('<collection>', '<row_id>', '<user_id>')",
        )
    };
    let args = super::kv_atomic::parse_function_args(sql, "NODEDB_ASSERT_VISIBLE")?;
    let [collection, _row_id, user_id] = args.as_slice() else {
        return Err(syntax());
    };
    let collection = super::kv_atomic::name_arg(collection)?;
    let user_id = super::kv_atomic::unquote(user_id);

    // Build AuthContext for the target user.
    let target_identity = crate::control::security::identity::AuthenticatedIdentity::new_regular(
        user_id.parse().unwrap_or(0),
        &user_id,
        identity.tenant_id,
        crate::control::security::identity::AuthMethod::Trust,
        vec![crate::control::security::identity::Role::ReadWrite],
        None,
        crate::control::security::identity::DatabaseSet::Some(smallvec::smallvec![database_id]),
    );
    let scope = RequestAuthScope::builder(&target_identity, state.auth_stores()).build()?;

    // RLS policies are keyed by the database-qualified collection name.
    let qualified =
        crate::control::planner::sql_plan_convert::convert::db_qualified(database_id, &collection);

    // Check if RLS policies would filter this user. An unencodable policy
    // is an error, not an answer.
    let rls_bytes = state
        .rls
        .combined_read_predicate_with_auth(
            target_identity.tenant_id.as_u64(),
            &qualified,
            scope.auth(),
        )
        .map_err(|e| DdlError::from_error_in_context("rls compile", &e))?;

    let visible = rls_bytes.is_some_and(|b| b.is_empty()); // No filters = visible.

    let mut row = Map::new();
    row.insert(
        "visible".to_string(),
        JsonValue::String(visible.to_string()),
    );

    Ok(vec![DdlResult::Rows(ShapedRows::text_rows(
        ColumnSpec::names(ASSERT_VISIBLE_COLUMNS),
        vec![row],
    ))])
}
