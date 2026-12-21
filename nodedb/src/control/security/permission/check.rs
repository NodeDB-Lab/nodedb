// SPDX-License-Identifier: BUSL-1.1

//! Permission evaluation: `check`, `check_function`, `is_owner`.
//!
//! Multi-layer order: superuser → owner → built-in role → explicit
//! user grant → role grants (with custom-role inheritance).

use crate::control::security::audit::{AuditEmitContext, AuditEmitter, AuditEvent};
use crate::control::security::identity::{self, AuthenticatedIdentity, Permission};
use crate::control::security::role::RoleStore;

use crate::types::{DatabaseId, TenantId};

use super::store::PermissionStore;
use super::types::{
    Grant, collection_target, function_target, owner_key, procedure_target, tenant_target,
};

impl PermissionStore {
    /// Does any grant on `target` confer `permission` to this identity —
    /// either through an explicit `user:<name>` grant or through any role
    /// in the identity's inheritance chain?
    ///
    /// Acquires the grants read lock for the duration of the lookup.
    pub(crate) fn target_grants_permission(
        &self,
        target: &str,
        permission: Permission,
        identity: &AuthenticatedIdentity,
        role_store: &RoleStore,
    ) -> bool {
        let grants = self.grants.read();

        let user_grantee = format!("user:{}", identity.username);
        if grants.contains(&Grant {
            target: target.to_string(),
            grantee: user_grantee,
            permission,
        }) {
            return true;
        }

        for role in &identity.roles {
            let chain = match role_store.resolve_inheritance(role) {
                Ok(c) => c,
                Err(e) => {
                    tracing::error!(error = %e, "failed to resolve role inheritance — denying");
                    continue;
                }
            };
            for ancestor in &chain {
                if grants.contains(&Grant {
                    target: target.to_string(),
                    grantee: ancestor.to_string(),
                    permission,
                }) {
                    return true;
                }
            }
        }
        false
    }

    /// Check if an identity has a specific permission on a collection.
    ///
    /// Checks in order:
    /// 1. Superuser → always allowed
    /// 2. Ownership → owner has all permissions on their objects
    /// 3. Built-in role grants (via role_grants_permission_in_database)
    /// 4. Explicit collection-level grants (on user or any of user's roles)
    /// 5. Custom role inheritance chain (via `RoleStore`)
    ///
    /// When access is denied (returns `false`) the decision is emitted to
    /// `emitter` as `AuditEvent::PermissionDenied`.  Pass
    /// `&NoopAuditEmitter` from callers that are not the terminal denial
    /// point (e.g. multi-layer fallback chains that try broader scopes
    /// after this call).
    pub fn check(
        &self,
        identity: &AuthenticatedIdentity,
        permission: Permission,
        database_id: DatabaseId,
        collection: &str,
        role_store: &RoleStore,
        emitter: &dyn AuditEmitter,
    ) -> bool {
        if !identity.allows_api_key_scope(permission, Some(collection)) {
            emit_permission_denied(
                emitter,
                identity,
                &format!(
                    "API key scope denied {:?} on '{}' for user '{}'",
                    permission, collection, identity.username
                ),
            );
            return false;
        }

        if identity.is_superuser {
            return true;
        }

        // Collections and continuous aggregates share one relation namespace,
        // so the owner of an aggregate owns the relation of that name.
        if self.is_owner(
            "collection",
            database_id,
            identity.tenant_id,
            collection,
            &identity.username,
        ) || self.is_owner(
            crate::control::security::catalog::auth_types::object_type::CONTINUOUS_AGGREGATE,
            database_id,
            identity.tenant_id,
            collection,
            &identity.username,
        ) || self.is_owner(
            crate::control::security::catalog::auth_types::object_type::STREAMING_MATERIALIZED_VIEW,
            database_id,
            identity.tenant_id,
            collection,
            &identity.username,
        ) {
            return true;
        }

        let target = collection_target(database_id, identity.tenant_id, collection);

        for role in &identity.roles {
            if identity::permission::role_grants_permission_in_database(
                role,
                permission,
                Some(database_id),
            ) {
                return true;
            }
        }

        // Explicit grant on the collection itself.
        if self.target_grants_permission(&target, permission, identity, role_store) {
            return true;
        }

        // Tenant-wide grant — `GRANT <perm> ON TENANT <name>` confers the
        // permission on every collection in the tenant.
        let tenant_tgt = tenant_target(identity.tenant_id);
        if self.target_grants_permission(&tenant_tgt, permission, identity, role_store) {
            return true;
        }

        emit_permission_denied(
            emitter,
            identity,
            &format!(
                "permission {:?} denied on '{}' for user '{}'",
                permission, collection, identity.username
            ),
        );
        false
    }

    /// Check if an identity has EXECUTE permission on a function.
    ///
    /// Same multi-layer check as [`Self::check`] but uses
    /// `function:tenant:name` targets. Function owners implicitly
    /// have EXECUTE.  Emits `AuditEvent::PermissionDenied` via
    /// `emitter` when access is denied.
    pub fn check_function(
        &self,
        identity: &AuthenticatedIdentity,
        database_id: DatabaseId,
        function_name: &str,
        role_store: &RoleStore,
        emitter: &dyn AuditEmitter,
    ) -> bool {
        if !identity.allows_api_key_scope(Permission::Execute, Some(function_name)) {
            emit_permission_denied(
                emitter,
                identity,
                &format!(
                    "API key scope denied EXECUTE on function '{}' for user '{}'",
                    function_name, identity.username
                ),
            );
            return false;
        }

        if identity.is_superuser {
            return true;
        }

        if self.is_owner(
            "function",
            database_id,
            identity.tenant_id,
            function_name,
            &identity.username,
        ) {
            return true;
        }

        let target = function_target(database_id, identity.tenant_id, function_name);

        for role in &identity.roles {
            if identity::permission::role_grants_permission_in_database(
                role,
                Permission::Execute,
                Some(database_id),
            ) {
                return true;
            }
        }

        if self.target_grants_permission(&target, Permission::Execute, identity, role_store) {
            return true;
        }

        emit_permission_denied(
            emitter,
            identity,
            &format!(
                "EXECUTE permission denied on function '{}' for user '{}'",
                function_name, identity.username
            ),
        );
        false
    }

    /// Check if an identity holds `permission` scoped to an entire tenant
    /// (`GRANT <perm> ON TENANT <name>`).
    ///
    /// Used for tenant-wide operations such as `BACKUP TENANT` /
    /// `RESTORE TENANT`. Checks superuser → built-in tenant role grants →
    /// explicit tenant-scoped grants (on the user or any of the user's roles).
    /// Database-scoped roles (`Database*(db)`) never satisfy this check. Emits
    /// `AuditEvent::PermissionDenied` via `emitter` when access is denied.
    pub fn check_tenant(
        &self,
        identity: &AuthenticatedIdentity,
        permission: Permission,
        tenant_id: TenantId,
        role_store: &RoleStore,
        emitter: &dyn AuditEmitter,
    ) -> bool {
        self.check_tenant_scoped(identity, permission, tenant_id, None, role_store, emitter)
    }

    /// Check if an identity holds `permission` at tenant or `database_id` scope.
    ///
    /// Preserves database-scoped roles (`DatabaseOwner(db)` etc.) when
    /// `database_id` matches and `identity.can_access_database(database_id)`
    /// holds, while still withholding tenant-wide permissions such as
    /// `Permission::Backup`.
    pub fn check_tenant_in_database(
        &self,
        identity: &AuthenticatedIdentity,
        permission: Permission,
        tenant_id: TenantId,
        database_id: DatabaseId,
        role_store: &RoleStore,
        emitter: &dyn AuditEmitter,
    ) -> bool {
        if !identity.can_access_database(database_id) {
            emit_permission_denied(
                emitter,
                identity,
                &format!(
                    "permission denied for database {}: user '{}' lacks access",
                    database_id.as_u64(),
                    identity.username
                ),
            );
            return false;
        }
        self.check_tenant_scoped(
            identity,
            permission,
            tenant_id,
            Some(database_id),
            role_store,
            emitter,
        )
    }

    fn check_tenant_scoped(
        &self,
        identity: &AuthenticatedIdentity,
        permission: Permission,
        tenant_id: TenantId,
        database_id: Option<DatabaseId>,
        role_store: &RoleStore,
        emitter: &dyn AuditEmitter,
    ) -> bool {
        let tenant_scope_target = format!("tenant:{}", tenant_id.as_u64());
        if !identity.allows_api_key_scope(permission, Some(&tenant_scope_target)) {
            emit_permission_denied(
                emitter,
                identity,
                &format!(
                    "API key scope denied {:?} on tenant {} for user '{}'",
                    permission,
                    tenant_id.as_u64(),
                    identity.username
                ),
            );
            return false;
        }

        if identity.is_superuser {
            return true;
        }

        if identity.tenant_id == tenant_id {
            for role in &identity.roles {
                if identity::permission::role_grants_permission_in_database(
                    role,
                    permission,
                    database_id,
                ) {
                    return true;
                }
            }
        }

        let target = tenant_target(tenant_id);
        if self.target_grants_permission(&target, permission, identity, role_store) {
            return true;
        }

        emit_permission_denied(
            emitter,
            identity,
            &format!(
                "permission {:?} denied on tenant {} for user '{}'",
                permission,
                tenant_id.as_u64(),
                identity.username
            ),
        );
        false
    }

    /// Check if an identity has `EXECUTE` permission on a stored procedure.
    ///
    /// Allows superuser, `TenantAdmin` (direct or inherited), procedure owner,
    /// roles with [`Permission::Execute`] scoped to `database_id` (including
    /// inherited roles), explicit `GRANT EXECUTE ON PROCEDURE <name>`, and
    /// tenant-wide `GRANT EXECUTE ON TENANT`. Emits
    /// `AuditEvent::PermissionDenied` via `emitter` when access is denied.
    pub fn check_procedure(
        &self,
        identity: &AuthenticatedIdentity,
        database_id: DatabaseId,
        procedure_name: &str,
        role_store: &RoleStore,
        emitter: &dyn AuditEmitter,
    ) -> bool {
        if !identity.allows_api_key_scope(Permission::Execute, Some(procedure_name)) {
            emit_permission_denied(
                emitter,
                identity,
                &format!(
                    "API key scope denied EXECUTE on procedure '{}' for user '{}'",
                    procedure_name, identity.username
                ),
            );
            return false;
        }

        if identity.is_superuser || identity.has_role(&identity::Role::TenantAdmin) {
            return true;
        }

        if self.is_owner(
            crate::control::security::catalog::auth_types::object_type::PROCEDURE,
            database_id,
            identity.tenant_id,
            procedure_name,
            &identity.username,
        ) {
            return true;
        }

        for role in &identity.roles {
            let chain = match role_store.resolve_inheritance(role) {
                Ok(c) => c,
                Err(e) => {
                    tracing::error!(error = %e, "failed to resolve role inheritance — denying");
                    continue;
                }
            };
            for ancestor in &chain {
                if identity::permission::role_grants_permission_in_database(
                    ancestor,
                    Permission::Execute,
                    Some(database_id),
                ) {
                    return true;
                }
            }
        }

        let target = procedure_target(database_id, identity.tenant_id, procedure_name);
        if self.target_grants_permission(&target, Permission::Execute, identity, role_store) {
            return true;
        }

        let tenant_tgt = tenant_target(identity.tenant_id);
        if self.target_grants_permission(&tenant_tgt, Permission::Execute, identity, role_store) {
            return true;
        }

        emit_permission_denied(
            emitter,
            identity,
            &format!(
                "EXECUTE permission denied on procedure '{}' for user '{}'",
                procedure_name, identity.username
            ),
        );
        false
    }

    /// Lookup helper: is `username` recorded as the owner of the object?
    ///
    /// The owners map is keyed by [`owner_key`] —
    /// `{object_type}:{database_id}:{tenant_id}:{object_name}` — which is a
    /// different shape from the `{object_type}:{tenant_id}:{object_name}`
    /// target strings used for *grants*. The two must not be interchanged:
    /// passing a grant target here silently never matches, which reads as
    /// "nobody owns anything" rather than as an error.
    pub(super) fn is_owner(
        &self,
        object_type: &str,
        database_id: DatabaseId,
        tenant_id: TenantId,
        object_name: &str,
        username: &str,
    ) -> bool {
        let key = owner_key(
            object_type,
            database_id.as_u64(),
            tenant_id.as_u64(),
            object_name,
        );
        let owners = self.owners.read();
        owners.get(&key).is_some_and(|o| o == username)
    }
}

fn emit_permission_denied(
    emitter: &dyn AuditEmitter,
    identity: &AuthenticatedIdentity,
    detail: &str,
) {
    emitter.emit(
        AuditEvent::PermissionDenied,
        &identity.username,
        detail,
        AuditEmitContext::new(
            Some(identity.tenant_id),
            &identity.user_id.to_string(),
            &identity.username,
        ),
    );
}

#[cfg(test)]
#[path = "check_tests.rs"]
mod tests;
