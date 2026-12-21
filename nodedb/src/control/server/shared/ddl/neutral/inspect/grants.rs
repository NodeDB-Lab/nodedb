// SPDX-License-Identifier: BUSL-1.1

//! Protocol-neutral grant / permission introspection: SHOW GRANTS,
//! SHOW PERMISSIONS.
//!
//! The credential / permission-store reads and the target-key rendering run
//! here. The result is the protocol-neutral `DdlResult` over `ShapedRows`.

use std::sync::Arc;

use crate::control::server::response_shape::types::ColumnSpec;
use crate::control::server::response_shape::types::DdlColType;
use serde_json::{Map, Value as JsonValue};

use crate::control::security::audit::ArcAuditEmitter;
use crate::control::security::identity::{AuthenticatedIdentity, Permission, Role};
use crate::control::security::permission::{Grant, parse_scoped_target, tenant_target};
use crate::control::server::response_shape::types::ShapedRows;
use crate::control::server::shared::authorization::authorize_collection;
use crate::control::state::SharedState;
use crate::types::{DatabaseId, TenantId};

use super::super::super::result::{DdlError, DdlResult};
use super::support::ddl_err;

fn grant_belongs_to_tenant(grant: &Grant, tenant_id: TenantId) -> bool {
    parse_scoped_target(&grant.target).is_some_and(|t| t.tenant_id == tenant_id.as_u64())
        || grant.target == tenant_target(tenant_id)
}

/// Columns of `show_grants`.
pub(crate) const SHOW_GRANTS_COLUMNS: &[ColumnSpec] = &[
    ColumnSpec::new("username", DdlColType::Text),
    ColumnSpec::new("role", DdlColType::Text),
];

/// SHOW GRANTS FOR <user>
pub fn show_grants(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    parts: &[&str],
) -> Result<Vec<DdlResult>, DdlError> {
    // SHOW GRANTS — show own grants
    // SHOW GRANTS FOR <user> — show another user's grants (admin only)
    let target_user = if parts.len() >= 4
        && parts[1].eq_ignore_ascii_case("GRANTS")
        && parts[2].eq_ignore_ascii_case("FOR")
    {
        let target = parts[3];
        if target != identity.username
            && !identity.is_superuser
            && !identity.has_role(&crate::control::security::identity::Role::TenantAdmin)
        {
            return Err(ddl_err(
                "42501",
                "permission denied: can only view your own grants, or be superuser/tenant_admin",
            ));
        }
        target.to_string()
    } else {
        identity.username.clone()
    };

    let columns = ColumnSpec::names(SHOW_GRANTS_COLUMNS);

    let user = state.credentials.get_user(&target_user);
    let mut rows = Vec::new();

    if let Some(user) = user
        && (identity.is_superuser || user.tenant_id == identity.tenant_id)
    {
        for role in &user.roles {
            let mut row = Map::new();
            row.insert(
                "username".to_string(),
                JsonValue::String(user.username.clone()),
            );
            row.insert("role".to_string(), JsonValue::String(role.to_string()));
            rows.push(row);
        }
    }

    Ok(vec![DdlResult::Rows(ShapedRows::text_rows(columns, rows))])
}

/// Columns of `show_permissions`.
pub(crate) const SHOW_PERMISSIONS_COLUMNS: &[ColumnSpec] = &[
    ColumnSpec::new("grantee", DdlColType::Text),
    ColumnSpec::new("permission", DdlColType::Text),
    ColumnSpec::new("target", DdlColType::Text),
    ColumnSpec::new("type", DdlColType::Text),
];

/// `SHOW PERMISSIONS [ON <collection>] [FOR <user|role>]`
///
/// - `SHOW PERMISSIONS` — all grants visible to the caller
/// - `SHOW PERMISSIONS ON <collection>` — grants on a specific collection plus its owner
/// - `SHOW PERMISSIONS FOR <grantee>` — direct grants to a specific user or role
/// - `SHOW PERMISSIONS ON <collection> FOR <grantee>` — intersection of the above
///
/// For `FOR <role>` only direct grants are returned; inheritance is not walked
/// (`EXPLAIN PERMISSION` owns the resolved-privilege view).
pub fn show_permissions(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    database_id: DatabaseId,
    on_collection: Option<&str>,
    for_grantee: Option<&str>,
) -> Result<Vec<DdlResult>, DdlError> {
    let viewing_other = for_grantee != Some(identity.username.as_str());
    if let Some(collection) = on_collection {
        if viewing_other {
            let emitter = ArcAuditEmitter(Arc::clone(&state.audit));
            authorize_collection(
                identity,
                database_id,
                collection,
                Permission::Admin,
                &state.permissions,
                &state.roles,
                &emitter,
            )
            .map_err(|_| {
                ddl_err(
                    "42501",
                    format!(
                        "permission denied: must be owner, admin, or superuser to view permissions on '{collection}'"
                    ),
                )
            })?;
        }
    } else if let Some(grantee) = for_grantee
        && grantee != identity.username
        && !identity.is_superuser
        && !identity.has_role(&Role::TenantAdmin)
    {
        return Err(ddl_err(
            "42501",
            "permission denied: can only view your own permissions, or be superuser/tenant_admin",
        ));
    }

    let columns = ColumnSpec::names(SHOW_PERMISSIONS_COLUMNS);
    let mut rows = Vec::new();

    if let Some(collection) = on_collection {
        let target = crate::control::security::permission::collection_target(
            database_id,
            identity.tenant_id,
            collection,
        );

        // Show owner row (only when collection is specified).
        if for_grantee.is_none()
            && let Some(owner) = state.permissions.get_owner(
                "collection",
                database_id.as_u64(),
                identity.tenant_id,
                collection,
            )
        {
            let mut row = Map::new();
            row.insert("grantee".to_string(), JsonValue::String(owner));
            row.insert(
                "permission".to_string(),
                JsonValue::String("ALL (owner)".to_string()),
            );
            row.insert(
                "target".to_string(),
                JsonValue::String(collection.to_string()),
            );
            row.insert(
                "type".to_string(),
                JsonValue::String("ownership".to_string()),
            );
            rows.push(row);
        }

        // Show explicit grants on this collection.
        let grants = state.permissions.grants_on(&target);
        for grant in grants {
            if let Some(g) = for_grantee
                && !grant.grantee.eq_ignore_ascii_case(g)
            {
                continue;
            }
            let mut row = Map::new();
            row.insert("grantee".to_string(), JsonValue::String(grant.grantee));
            row.insert(
                "permission".to_string(),
                JsonValue::String(format!("{:?}", grant.permission)),
            );
            row.insert(
                "target".to_string(),
                JsonValue::String(collection.to_string()),
            );
            row.insert("type".to_string(), JsonValue::String("grant".to_string()));
            rows.push(row);
        }
    } else if let Some(grantee) = for_grantee {
        // All grants for a specific grantee (direct grants only, no inheritance walk).
        let grants = state.permissions.grants_for(grantee);
        for grant in grants {
            if !identity.is_superuser && !grant_belongs_to_tenant(&grant, identity.tenant_id) {
                continue;
            }
            // Show the object name of a scoped target ("collection:0:1:users"
            // shows "users"), and any other target as stored.
            let display_target = parse_scoped_target(&grant.target)
                .map_or(grant.target.as_str(), |t| t.name)
                .to_string();
            let mut row = Map::new();
            row.insert("grantee".to_string(), JsonValue::String(grant.grantee));
            row.insert(
                "permission".to_string(),
                JsonValue::String(format!("{:?}", grant.permission)),
            );
            row.insert("target".to_string(), JsonValue::String(display_target));
            row.insert("type".to_string(), JsonValue::String("grant".to_string()));
            rows.push(row);
        }
    } else {
        // SHOW PERMISSIONS with no filter — show all grants for the current tenant.
        // Non-admins see only their own grants.
        let all_grants: Vec<Grant> =
            if identity.is_superuser || identity.has_role(&Role::TenantAdmin) {
                state.permissions.all_grants(identity.tenant_id)
            } else {
                state
                    .permissions
                    .grants_for(&identity.username)
                    .into_iter()
                    .filter(|g| grant_belongs_to_tenant(g, identity.tenant_id))
                    .collect()
            };
        for grant in all_grants {
            let display_target = parse_scoped_target(&grant.target)
                .map_or(grant.target.as_str(), |t| t.name)
                .to_string();
            let mut row = Map::new();
            row.insert("grantee".to_string(), JsonValue::String(grant.grantee));
            row.insert(
                "permission".to_string(),
                JsonValue::String(format!("{:?}", grant.permission)),
            );
            row.insert("target".to_string(), JsonValue::String(display_target));
            row.insert("type".to_string(), JsonValue::String("grant".to_string()));
            rows.push(row);
        }
    }

    Ok(vec![DdlResult::Rows(ShapedRows::text_rows(columns, rows))])
}

#[cfg(test)]
#[path = "grants_tests.rs"]
mod tests;
