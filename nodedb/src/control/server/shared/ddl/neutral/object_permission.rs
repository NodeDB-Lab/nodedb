// SPDX-License-Identifier: BUSL-1.1

//! Single authorization seam for schema-defining DDL handlers.
//!
//! The DDL router runs no permission check, so each handler calls one of the
//! functions below before it reads or changes catalog state. All of them reach
//! [`authorize_ddl_target`] via [`authorize_ddl`] or
//! [`require_drop_materialized_view`], which apply `[auth] ddl_authorization`
//! ([`DdlAuthorizationMode`]). A superuser always passes.
//!
//! | Mode           | `CreateObject` | `ChangeObject`, `DropObject`        | `TenantWide`  |
//! |----------------|----------------|-------------------------------------|---------------|
//! | `open`         | pass           | pass                                | pass          |
//! | `tenant_admin` | TenantAdmin    | TenantAdmin                         | TenantAdmin   |
//! | `permission`   | `Create`       | `Alter` (`Drop` for a drop) on it   | `Admin`       |
//! | `owner`        | pass           | owner or TenantAdmin                | TenantAdmin   |
//! | `mix`          | `Create`       | owner or TenantAdmin                | TenantAdmin   |
//!
//! - [`require_create_permission`] is `CreateObject` on the database.
//! - [`require_owner_or_admin`] is `ChangeObject` on one collection.
//! - [`require_drop_materialized_view`] is `DropObject` on one materialized view.
//! - [`require_tenant_wide`] is `TenantWide`.
//!
//! `DROP COLLECTION`, `CREATE INDEX` and `DROP INDEX` keep their own checks,
//! which apply in every mode and do not call this module.
//!
//! A refusal is SQLSTATE `42501`. The message names the missing right and
//! never reports whether the object exists.

use std::sync::Arc;

use nodedb_types::DatabaseId;

use crate::config::auth::DdlAuthorizationMode;
use crate::control::security::audit::{
    ArcAuditEmitter, AuditEmitContext, AuditEmitter, AuditEvent, NoopAuditEmitter,
};
use crate::control::security::catalog::auth_types::object_type;
use crate::control::security::identity::{AuthenticatedIdentity, Permission, Role};
use crate::control::security::permission::collection_target;
use crate::control::server::shared::authorization::{
    authorize_collection, authorize_database, authorize_database_permission, identity_for_database,
};
use crate::control::state::SharedState;

use super::super::result::DdlError;

/// The kind of change a DDL statement makes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum DdlAction {
    /// Create a new object.
    CreateObject,
    /// Change an existing object.
    ChangeObject,
    /// Drop an existing object.
    DropObject,
    /// A statement that affects the whole tenant, not one object.
    TenantWide,
}

/// Target kind for object-scoped DDL authorization.
#[derive(Debug, Clone, Copy)]
enum ObjectTarget<'a> {
    Collection(&'a str),
    MaterializedView(&'a str),
}

/// Authorize one collection or database DDL statement under the node setting.
///
/// `what` completes the refusal message, for example `"alter collections"`.
/// `object_name` names the collection for `ChangeObject` and `DropObject`. The
/// other actions ignore it.
pub(crate) fn authorize_ddl(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    database_id: DatabaseId,
    action: DdlAction,
    object_name: &str,
    what: &str,
) -> Result<(), DdlError> {
    authorize_ddl_target(
        state,
        identity,
        database_id,
        action,
        ObjectTarget::Collection(object_name),
        what,
    )
}

fn authorize_ddl_target(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    database_id: DatabaseId,
    action: DdlAction,
    target: ObjectTarget<'_>,
    what: &str,
) -> Result<(), DdlError> {
    let mode = state.ddl_authorization();
    if mode == DdlAuthorizationMode::Open || identity.is_superuser {
        return Ok(());
    }
    authorize_in_mode(mode, state, identity, database_id, action, target, what)
}

fn authorize_in_mode(
    mode: DdlAuthorizationMode,
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    database_id: DatabaseId,
    action: DdlAction,
    target: ObjectTarget<'_>,
    what: &str,
) -> Result<(), DdlError> {
    use DdlAuthorizationMode as Mode;
    match (mode, action) {
        (Mode::Open, _) | (Mode::Owner, DdlAction::CreateObject) => Ok(()),
        (Mode::TenantAdmin, _) | (Mode::Owner | Mode::Mix, DdlAction::TenantWide) => {
            require_tenant_admin(identity, what)
        }
        (Mode::Permission | Mode::Mix, DdlAction::CreateObject) => {
            require_database_create(state, identity, database_id, what)
        }
        (Mode::Permission, DdlAction::TenantWide) => {
            require_tenant_admin_permission(state, identity, database_id, what)
        }
        (Mode::Permission, DdlAction::ChangeObject) => require_object_permission(
            state,
            identity,
            database_id,
            target,
            Permission::Alter,
            what,
        ),
        (Mode::Permission, DdlAction::DropObject) => {
            require_object_permission(state, identity, database_id, target, Permission::Drop, what)
        }
        (Mode::Owner | Mode::Mix, DdlAction::ChangeObject | DdlAction::DropObject) => {
            require_owner_or_admin_always(state, identity, database_id, target, what)
        }
    }
}

fn denied(message: String) -> DdlError {
    DdlError::new("42501", message)
}

fn require_tenant_admin(identity: &AuthenticatedIdentity, what: &str) -> Result<(), DdlError> {
    if identity.is_superuser || identity.has_role(&Role::TenantAdmin) {
        return Ok(());
    }
    Err(denied(format!(
        "permission denied: only superuser or tenant_admin can {what}"
    )))
}

fn require_tenant_admin_permission(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    database_id: DatabaseId,
    what: &str,
) -> Result<(), DdlError> {
    let audit = ArcAuditEmitter(Arc::clone(&state.audit));
    if authorize_database(identity, database_id, &audit).is_ok() {
        let scoped = identity_for_database(identity, database_id);
        if state.permissions.check_tenant_in_database(
            &scoped,
            Permission::Admin,
            identity.tenant_id,
            database_id,
            &state.roles,
            &audit,
        ) {
            return Ok(());
        }
    }
    Err(denied(format!(
        "permission denied: the Admin permission is required to {what}"
    )))
}

fn require_database_create(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    database_id: DatabaseId,
    what: &str,
) -> Result<(), DdlError> {
    let audit = ArcAuditEmitter(Arc::clone(&state.audit));
    authorize_database_permission(
        identity,
        database_id,
        Permission::Create,
        state.credentials.catalog(),
        &audit,
    )
    .map_err(|_| {
        denied(format!(
            "permission denied: the Create permission is required to {what}"
        ))
    })
}

fn require_object_permission(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    database_id: DatabaseId,
    target: ObjectTarget<'_>,
    permission: Permission,
    what: &str,
) -> Result<(), DdlError> {
    let audit = ArcAuditEmitter(Arc::clone(&state.audit));
    let deny = || {
        denied(format!(
            "permission denied: the {permission:?} permission is required to {what}"
        ))
    };

    let object_name = match target {
        ObjectTarget::Collection(name) => name,
        ObjectTarget::MaterializedView(view_name) => {
            authorize_database(identity, database_id, &audit).map_err(|_| deny())?;
            if let Some(smv) =
                state
                    .mv_registry
                    .get_def(database_id, identity.tenant_id.as_u64(), view_name)
            {
                return authorize_streaming_mv_permission(
                    state,
                    identity,
                    database_id,
                    &StreamingMvAuth {
                        view_name,
                        def_owner: &smv.owner,
                        permission,
                        what,
                    },
                    &audit,
                );
            }
            if owns_periodic_mv(state, identity, database_id, view_name) {
                return Ok(());
            }
            view_name
        }
    };

    authorize_collection(
        identity,
        database_id,
        object_name,
        permission,
        &state.permissions,
        &state.roles,
        &audit,
    )
    .map_err(|_| deny())
}

struct StreamingMvAuth<'a> {
    view_name: &'a str,
    def_owner: &'a str,
    permission: Permission,
    what: &'a str,
}

fn authorize_streaming_mv_permission(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    database_id: DatabaseId,
    req: &StreamingMvAuth<'_>,
    audit: &dyn AuditEmitter,
) -> Result<(), DdlError> {
    let StreamingMvAuth {
        view_name,
        def_owner,
        permission,
        what,
    } = *req;
    let tenant_id = identity.tenant_id;
    let registered_owner = state.permissions.get_owner(
        object_type::STREAMING_MATERIALIZED_VIEW,
        database_id.as_u64(),
        tenant_id,
        view_name,
    );
    if def_owner == identity.username
        || registered_owner.as_deref() == Some(identity.username.as_str())
    {
        return Ok(());
    }
    let scoped = identity_for_database(identity, database_id);
    if state.permissions.check_tenant_in_database(
        &scoped,
        permission,
        tenant_id,
        database_id,
        &state.roles,
        &NoopAuditEmitter,
    ) || state.permissions.target_grants_permission(
        &collection_target(database_id, tenant_id, view_name),
        permission,
        &scoped,
        &state.roles,
    ) {
        return Ok(());
    }
    let detail = format!(
        "permission denied: user '{}' lacks {permission:?} permission on streaming materialized view '{view_name}'",
        identity.username
    );
    audit.emit(
        AuditEvent::PermissionDenied,
        &identity.username,
        &detail,
        AuditEmitContext {
            tenant_id: Some(tenant_id),
            database_id: Some(database_id),
            auth_user_id: &identity.user_id.to_string(),
            auth_user_name: &identity.username,
        },
    );
    Err(denied(format!(
        "permission denied: the {permission:?} permission is required to {what}"
    )))
}

fn owns_periodic_mv(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    database_id: DatabaseId,
    view_name: &str,
) -> bool {
    let tenant_id = identity.tenant_id;
    let registered_owner = state.permissions.get_owner(
        object_type::MATERIALIZED_VIEW,
        database_id.as_u64(),
        tenant_id,
        view_name,
    );
    if registered_owner.as_deref() == Some(identity.username.as_str()) {
        return true;
    }
    state
        .credentials
        .catalog()
        .get_materialized_view(database_id.as_u64(), tenant_id.as_u64(), view_name)
        .ok()
        .flatten()
        .is_some_and(|view| view.owner == identity.username)
}

/// Pass when the caller owns `target`, holds `TenantAdmin`, or is a superuser.
fn require_owner_or_admin_always(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    database_id: DatabaseId,
    target: ObjectTarget<'_>,
    action: &str,
) -> Result<(), DdlError> {
    if identity.is_superuser || identity.has_role(&Role::TenantAdmin) {
        return Ok(());
    }
    let tenant_id = identity.tenant_id;
    let owns = match target {
        ObjectTarget::Collection(collection) => {
            let registered_owner = state.permissions.get_owner(
                object_type::COLLECTION,
                database_id.as_u64(),
                tenant_id,
                collection,
            );
            registered_owner.as_deref() == Some(identity.username.as_str())
                || state
                    .credentials
                    .catalog()
                    .get_collection(database_id, tenant_id.as_u64(), collection)
                    .ok()
                    .flatten()
                    .is_some_and(|stored| stored.owner == identity.username)
        }
        ObjectTarget::MaterializedView(view_name) => {
            if let Some(smv) = state
                .mv_registry
                .get_def(database_id, tenant_id.as_u64(), view_name)
            {
                let registered_owner = state.permissions.get_owner(
                    object_type::STREAMING_MATERIALIZED_VIEW,
                    database_id.as_u64(),
                    tenant_id,
                    view_name,
                );
                smv.owner == identity.username
                    || registered_owner.as_deref() == Some(identity.username.as_str())
            } else {
                owns_periodic_mv(state, identity, database_id, view_name)
            }
        }
    };
    if owns {
        return Ok(());
    }
    Err(denied(format!(
        "permission denied: only the owner, superuser, or tenant_admin can {action}"
    )))
}

/// Guard the creation of a new object (`CreateObject`). `what` names the
/// objects, for example `"collections"`.
pub(crate) fn require_create_permission(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    database_id: DatabaseId,
    what: &str,
) -> Result<(), DdlError> {
    authorize_ddl(
        state,
        identity,
        database_id,
        DdlAction::CreateObject,
        "",
        &format!("create {what}"),
    )
}

/// Guard a change to an existing collection (`ChangeObject`). `action`
/// completes the refusal message, for example `"alter collections"`.
pub(crate) fn require_owner_or_admin(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    database_id: DatabaseId,
    collection: &str,
    action: &str,
) -> Result<(), DdlError> {
    authorize_ddl(
        state,
        identity,
        database_id,
        DdlAction::ChangeObject,
        collection,
        action,
    )
}

/// Guard `DROP MATERIALIZED VIEW [IF EXISTS] <view_name>` under `authorize_ddl`.
pub(crate) fn require_drop_materialized_view(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    database_id: DatabaseId,
    view_name: &str,
    action: &str,
) -> Result<(), DdlError> {
    authorize_ddl_target(
        state,
        identity,
        database_id,
        DdlAction::DropObject,
        ObjectTarget::MaterializedView(view_name),
        action,
    )
}

/// Guard a statement that affects the whole tenant (`TenantWide`).
pub(crate) fn require_tenant_wide(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    database_id: DatabaseId,
    action: &str,
) -> Result<(), DdlError> {
    authorize_ddl(
        state,
        identity,
        database_id,
        DdlAction::TenantWide,
        "",
        action,
    )
}

#[cfg(test)]
#[path = "object_permission_tests.rs"]
mod tests;
