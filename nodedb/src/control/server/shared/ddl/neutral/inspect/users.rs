// SPDX-License-Identifier: BUSL-1.1

//! Protocol-neutral user / role / session introspection: SHOW USERS,
//! SHOW ROLES, SHOW SESSION.
//!
//! The credential / role / identity reads run here. The result is the
//! protocol-neutral `DdlResult` over `ShapedRows`.

use serde_json::{Map, Value as JsonValue};

use crate::control::security::identity::AuthenticatedIdentity;
use crate::control::server::response_shape::types::{ColumnSpec, DdlColType, ShapedRows};
use crate::control::state::SharedState;

use super::super::super::result::{DdlError, DdlResult};

/// Columns of `SHOW USERS`.
pub(crate) const USERS_COLUMNS: &[ColumnSpec] = &[
    ColumnSpec::new("username", DdlColType::Text),
    ColumnSpec::new("tenant_id", DdlColType::Int8),
    ColumnSpec::new("roles", DdlColType::Text),
    ColumnSpec::new("is_superuser", DdlColType::Text),
];

/// Columns of `SHOW ROLES`.
pub(crate) const ROLES_COLUMNS: &[ColumnSpec] = &[
    ColumnSpec::new("name", DdlColType::Text),
    ColumnSpec::new("tenant_id", DdlColType::Int8),
    ColumnSpec::new("parent", DdlColType::Text),
    ColumnSpec::new("created_at", DdlColType::Int8),
];

/// Columns of `SHOW SESSION`.
pub(crate) const SESSION_COLUMNS: &[ColumnSpec] = &[
    ColumnSpec::new("username", DdlColType::Text),
    ColumnSpec::new("user_id", DdlColType::Int8),
    ColumnSpec::new("tenant_id", DdlColType::Int8),
    ColumnSpec::new("roles", DdlColType::Text),
    ColumnSpec::new("auth_method", DdlColType::Text),
    ColumnSpec::new("is_superuser", DdlColType::Text),
];

/// SHOW USERS — list all active users.
///
/// Superuser sees all users. Tenant admin sees users in their tenant.
pub fn show_users(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
) -> Result<Vec<DdlResult>, DdlError> {
    super::super::auth_support::require_tenant_admin(identity, "list users")?;
    let columns = ColumnSpec::names(USERS_COLUMNS);
    let column_types = ColumnSpec::types(USERS_COLUMNS);

    let users = state.credentials.list_user_details();
    let mut rows = Vec::new();

    for user in &users {
        // Filter: superuser sees all, tenant_admin sees own tenant only.
        if !identity.is_superuser && user.tenant_id != identity.tenant_id {
            continue;
        }

        let mut row = Map::new();
        row.insert(
            "username".to_string(),
            JsonValue::String(user.username.clone()),
        );
        row.insert(
            "tenant_id".to_string(),
            JsonValue::String((user.tenant_id.as_u64() as i64).to_string()),
        );
        let roles_str: String = user
            .roles
            .iter()
            .map(|r| r.to_string())
            .collect::<Vec<_>>()
            .join(", ");
        row.insert("roles".to_string(), JsonValue::String(roles_str));
        row.insert(
            "is_superuser".to_string(),
            JsonValue::String(if user.is_superuser { "t" } else { "f" }.to_string()),
        );
        rows.push(row);
    }

    Ok(vec![DdlResult::Rows(ShapedRows::from_json_rows(
        columns,
        column_types,
        rows,
    ))])
}

/// SHOW ROLES — list all custom roles. Built-in role enum is fixed
/// and not enumerated here; this lists the user-defined roles created
/// via `CREATE ROLE`.
///
/// Superuser sees all roles. Tenant admin sees roles in their tenant.
pub fn show_roles(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
) -> Result<Vec<DdlResult>, DdlError> {
    super::super::auth_support::require_tenant_admin(identity, "list roles")?;
    let columns = ColumnSpec::names(ROLES_COLUMNS);
    let column_types = ColumnSpec::types(ROLES_COLUMNS);

    let roles = state.roles.list_roles();
    let mut rows = Vec::new();
    for role in &roles {
        if !identity.is_superuser && role.tenant_id != identity.tenant_id {
            continue;
        }
        let mut row = Map::new();
        row.insert("name".to_string(), JsonValue::String(role.name.clone()));
        row.insert(
            "tenant_id".to_string(),
            JsonValue::String((role.tenant_id.as_u64() as i64).to_string()),
        );
        row.insert(
            "parent".to_string(),
            JsonValue::String(role.parent.as_deref().unwrap_or("").to_string()),
        );
        row.insert(
            "created_at".to_string(),
            JsonValue::String((role.created_at as i64).to_string()),
        );
        rows.push(row);
    }

    Ok(vec![DdlResult::Rows(ShapedRows::from_json_rows(
        columns,
        column_types,
        rows,
    ))])
}

/// SHOW SESSION — display current session identity.
pub fn show_session(identity: &AuthenticatedIdentity) -> Result<Vec<DdlResult>, DdlError> {
    let columns = ColumnSpec::names(SESSION_COLUMNS);
    let column_types = ColumnSpec::types(SESSION_COLUMNS);

    let roles_str: String = identity
        .roles
        .iter()
        .map(|r| r.to_string())
        .collect::<Vec<_>>()
        .join(", ");

    let auth_method = format!("{:?}", identity.auth_method);

    let mut row = Map::new();
    row.insert(
        "username".to_string(),
        JsonValue::String(identity.username.clone()),
    );
    row.insert(
        "user_id".to_string(),
        JsonValue::String((identity.user_id as i64).to_string()),
    );
    row.insert(
        "tenant_id".to_string(),
        JsonValue::String((identity.tenant_id.as_u64() as i64).to_string()),
    );
    row.insert("roles".to_string(), JsonValue::String(roles_str));
    row.insert("auth_method".to_string(), JsonValue::String(auth_method));
    row.insert(
        "is_superuser".to_string(),
        JsonValue::String(if identity.is_superuser { "t" } else { "f" }.to_string()),
    );

    Ok(vec![DdlResult::Rows(ShapedRows::from_json_rows(
        columns,
        column_types,
        vec![row],
    ))])
}
