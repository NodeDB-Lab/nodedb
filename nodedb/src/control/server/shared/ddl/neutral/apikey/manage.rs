// SPDX-License-Identifier: BUSL-1.1

//! Protocol-neutral `REVOKE API KEY` / `LIST API KEYS` / `SHOW API KEYS`
//! handlers.
//!
//! The ownership checks, local pre-check, catalog propose /
//! single-node fallback, `revoke_key`, and `audit_record` side effects run
//! here. The result is the protocol-neutral [`DdlResult`] over [`ShapedRows`].

use serde_json::{Map, Value as JsonValue};

use crate::control::security::audit::AuditEvent;
use crate::control::security::identity::{AuthMethod, AuthenticatedIdentity};
use crate::control::server::response_shape::types::{ColumnSpec, DdlColType, ShapedRows};
use crate::control::state::SharedState;

use super::super::super::result::{DdlError, DdlResult};
use super::super::auth_support::{
    is_own_account, require_superuser_for_target, require_tenant_admin,
};
use super::parse::err;

/// REVOKE API KEY <key_id>
pub async fn revoke_api_key(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    parts: &[&str],
) -> Result<Vec<DdlResult>, DdlError> {
    if parts.len() < 4 {
        return Err(err("42601", "syntax: REVOKE API KEY <key_id>"));
    }

    if !parts[1].eq_ignore_ascii_case("API") || !parts[2].eq_ignore_ascii_case("KEY") {
        return Err(err("42601", "syntax: REVOKE API KEY <key_id>"));
    }

    let key_id = parts[3];

    // Check if the key belongs to the caller's own local account or requires admin.
    let key_record = state
        .api_keys
        .get_key(key_id)
        .filter(|k| identity.is_superuser || k.tenant_id == identity.tenant_id);
    let is_owner = key_record
        .as_ref()
        .is_some_and(|k| is_own_account(identity, k.user_id, &k.username));
    if !is_owner {
        require_tenant_admin(identity, "revoke API keys for other users")?;
    }

    // Pre-check existence locally so "key not found" doesn't touch raft.
    let key_record =
        key_record.ok_or_else(|| err("42704", format!("API key '{key_id}' not found")))?;
    if !identity.is_superuser
        && let Some(owner) = super::super::role_checks::visible_user(state, &key_record.username)
        && owner.user_id == key_record.user_id
    {
        require_superuser_for_target(identity, &owner, "revoke API keys for")?;
    }

    let entry = crate::control::catalog_entry::CatalogEntry::RevokeApiKey {
        key_id: key_id.to_string(),
    };
    crate::control::metadata_proposer::propose_catalog_entry_async(state, &entry)
        .await
        .map_err(|e| DdlError::from_error_in_context("metadata propose", &e))?;

    state.audit_record(
        AuditEvent::PrivilegeChange,
        Some(identity.tenant_id),
        &identity.username,
        &format!("revoked API key '{key_id}'"),
    );
    Ok(vec![DdlResult::Status {
        command: "REVOKE API KEY".to_string(),
        rows_affected: None,
    }])
}

/// Columns of `list_api_keys`.
pub(crate) const LIST_API_KEYS_COLUMNS: &[ColumnSpec] = &[
    ColumnSpec::new("key_id", DdlColType::Text),
    ColumnSpec::new("username", DdlColType::Text),
    ColumnSpec::new("expires_at", DdlColType::Int8),
    ColumnSpec::new("is_revoked", DdlColType::Text),
    ColumnSpec::new("databases", DdlColType::Text),
    ColumnSpec::new("created_at", DdlColType::Int8),
];

/// LIST API KEYS [FOR <user>] / SHOW API KEYS [FOR <user>]
pub fn list_api_keys(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    parts: &[&str],
) -> Result<Vec<DdlResult>, DdlError> {
    // Normalise: both LIST and SHOW lead here; skip the command verb at parts[0]
    // and the "API KEYS" at parts[1..2]; optionally "FOR <user>" at parts[3..4].
    let target_for = if parts.len() >= 5 && parts[3].eq_ignore_ascii_case("FOR") {
        Some(parts[4])
    } else if parts.len() >= 4 && parts[3].eq_ignore_ascii_case("FOR") {
        return Err(err("42601", "expected username after FOR"));
    } else {
        None
    };

    let mut keys = if let Some(target) = target_for {
        let user_opt = super::super::role_checks::visible_user_in(state, identity, target);
        let is_own = user_opt
            .as_ref()
            .is_some_and(|u| is_own_account(identity, u.user_id, &u.username));
        if !is_own {
            require_tenant_admin(identity, "list API keys for other users")?;
        }
        let target_user =
            user_opt.ok_or_else(|| err("42704", format!("user '{target}' not found")))?;
        require_superuser_for_target(identity, &target_user, "list API keys for")?;
        state.api_keys.list_keys_for_user_id(target_user.user_id)
    } else if identity.is_superuser {
        state.api_keys.list_all_keys()
    } else if matches!(identity.auth_method, AuthMethod::OidcBearer)
        || identity.is_internal_service()
    {
        Vec::new()
    } else {
        state
            .api_keys
            .list_keys_for_user_id(identity.user_id)
            .into_iter()
            .filter(|k| k.username == identity.username)
            .collect()
    };
    // A caller without the superuser flag lists keys of its own tenant only.
    if !identity.is_superuser {
        keys.retain(|k| k.tenant_id == identity.tenant_id);
    }

    let columns = ColumnSpec::names(LIST_API_KEYS_COLUMNS);
    let column_types = ColumnSpec::types(LIST_API_KEYS_COLUMNS);

    let mut rows = Vec::with_capacity(keys.len());

    for key in &keys {
        let mut row = Map::new();
        row.insert("key_id".to_string(), JsonValue::String(key.key_id.clone()));
        row.insert(
            "username".to_string(),
            JsonValue::String(key.username.clone()),
        );
        row.insert(
            "expires_at".to_string(),
            JsonValue::String((key.expires_at as i64).to_string()),
        );
        row.insert(
            "is_revoked".to_string(),
            JsonValue::String(if key.is_revoked { "t" } else { "f" }.to_string()),
        );

        // Render the database access column.
        let db_display = if key.accessible_databases.is_empty() {
            "(inherit)".to_string()
        } else {
            let names: Vec<String> = key
                .accessible_databases
                .iter()
                .map(|&db_id| {
                    state
                        .credentials
                        .catalog()
                        .get_database_name_by_id(db_id)
                        .ok()
                        .flatten()
                        .unwrap_or_else(|| format!("<id:{}>", db_id.as_u64()))
                })
                .collect();
            names.join(",")
        };
        row.insert("databases".to_string(), JsonValue::String(db_display));

        row.insert(
            "created_at".to_string(),
            JsonValue::String((key.created_at as i64).to_string()),
        );
        rows.push(row);
    }

    Ok(vec![DdlResult::Rows(ShapedRows::from_json_rows(
        columns,
        column_types,
        rows,
    ))])
}
