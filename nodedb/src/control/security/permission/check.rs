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
mod tests {
    use super::*;
    use crate::control::security::audit::NoopAuditEmitter;
    use crate::control::security::identity::Role;
    use crate::types::TenantId;

    const NOOP: &NoopAuditEmitter = &NoopAuditEmitter;

    fn identity(username: &str, roles: Vec<Role>, superuser: bool) -> AuthenticatedIdentity {
        use crate::control::security::identity::DatabaseSet;
        AuthenticatedIdentity::new_internal_service(
            1,
            username,
            TenantId::new(1),
            roles,
            superuser,
            None,
            if superuser {
                DatabaseSet::All
            } else {
                DatabaseSet::Some(smallvec::smallvec![nodedb_types::id::DatabaseId::DEFAULT])
            },
        )
    }

    #[test]
    fn superuser_always_allowed() {
        let store = PermissionStore::new();
        let roles = RoleStore::new();
        let id = identity("admin", vec![], true);
        assert!(store.check(
            &id,
            Permission::Write,
            DatabaseId::DEFAULT,
            "secret",
            &roles,
            NOOP
        ));
    }

    #[test]
    fn owner_has_all_permissions() {
        let store = PermissionStore::new();
        let roles = RoleStore::new();
        store
            .set_owner(
                "collection",
                DatabaseId::DEFAULT.as_u64(),
                TenantId::new(1),
                "users",
                "alice",
                None,
            )
            .unwrap();

        let id = identity("alice", vec![], false);
        assert!(store.check(
            &id,
            Permission::Read,
            DatabaseId::DEFAULT,
            "users",
            &roles,
            NOOP
        ));
        assert!(store.check(
            &id,
            Permission::Write,
            DatabaseId::DEFAULT,
            "users",
            &roles,
            NOOP
        ));
        assert!(store.check(
            &id,
            Permission::Drop,
            DatabaseId::DEFAULT,
            "users",
            &roles,
            NOOP
        ));
    }

    /// Owner rows are keyed by database. A check against the database the
    /// row was written to must recognise the owner, and a check against any
    /// other database must not — a same-named collection elsewhere belongs
    /// to whoever owns it there, not to this user.
    #[test]
    fn ownership_is_scoped_to_its_database() {
        let store = PermissionStore::new();
        let roles = RoleStore::new();
        let db = DatabaseId::new(7);
        store
            .set_owner(
                "collection",
                db.as_u64(),
                TenantId::new(1),
                "users",
                "alice",
                None,
            )
            .unwrap();

        let id = identity("alice", vec![], false);
        assert!(
            store.check(&id, Permission::Read, db, "users", &roles, NOOP),
            "owner must hold implicit permissions in their own database"
        );
        assert!(
            !store.check(
                &id,
                Permission::Read,
                DatabaseId::DEFAULT,
                "users",
                &roles,
                NOOP
            ),
            "ownership must not leak into a same-named collection in another database"
        );
    }

    #[test]
    fn non_owner_denied_without_grant() {
        let store = PermissionStore::new();
        let roles = RoleStore::new();
        store
            .set_owner(
                "collection",
                DatabaseId::DEFAULT.as_u64(),
                TenantId::new(1),
                "users",
                "alice",
                None,
            )
            .unwrap();

        let id = identity("bob", vec![], false);
        assert!(!store.check(
            &id,
            Permission::Write,
            DatabaseId::DEFAULT,
            "users",
            &roles,
            NOOP
        ));
    }

    /// A grant on `orders` in one database opens no same-name collection in
    /// another database of the same tenant.
    #[test]
    fn collection_grant_binds_one_database() {
        let store = PermissionStore::new();
        let roles = RoleStore::new();
        let granted = DatabaseId::new(1024);
        store
            .grant(
                &collection_target(granted, TenantId::new(1), "orders"),
                "user:bob",
                Permission::Read,
                "admin",
                None,
            )
            .unwrap();

        let id = identity("bob", vec![], false);
        assert!(store.check(&id, Permission::Read, granted, "orders", &roles, NOOP));
        for other in [DatabaseId::new(1025), DatabaseId::DEFAULT] {
            assert!(!store.check(&id, Permission::Read, other, "orders", &roles, NOOP));
        }
    }

    /// The same holds for EXECUTE on a function.
    #[test]
    fn function_grant_binds_one_database() {
        let store = PermissionStore::new();
        let roles = RoleStore::new();
        let granted = DatabaseId::new(1024);
        store
            .grant(
                &function_target(granted, TenantId::new(1), "score"),
                "user:bob",
                Permission::Execute,
                "admin",
                None,
            )
            .unwrap();

        let id = identity("bob", vec![], false);
        assert!(store.check_function(&id, granted, "score", &roles, NOOP));
        assert!(!store.check_function(&id, DatabaseId::new(1025), "score", &roles, NOOP));
    }

    #[test]
    fn explicit_user_grant() {
        let store = PermissionStore::new();
        let roles = RoleStore::new();
        let target = collection_target(DatabaseId::DEFAULT, TenantId::new(1), "orders");
        store
            .grant(&target, "user:bob", Permission::Read, "admin", None)
            .unwrap();

        let id = identity("bob", vec![], false);
        assert!(store.check(
            &id,
            Permission::Read,
            DatabaseId::DEFAULT,
            "orders",
            &roles,
            NOOP
        ));
        assert!(!store.check(
            &id,
            Permission::Write,
            DatabaseId::DEFAULT,
            "orders",
            &roles,
            NOOP
        ));
    }

    #[test]
    fn grant_on_role() {
        let store = PermissionStore::new();
        let roles = RoleStore::new();
        let target = collection_target(DatabaseId::DEFAULT, TenantId::new(1), "reports");
        store
            .grant(&target, "readonly", Permission::Read, "admin", None)
            .unwrap();

        let id = identity("viewer", vec![Role::Custom("readonly".into())], false);
        assert!(store.check(
            &id,
            Permission::Read,
            DatabaseId::DEFAULT,
            "reports",
            &roles,
            NOOP
        ));
    }

    #[test]
    fn inherited_role_grant() {
        let role_store = RoleStore::new();
        role_store
            .create_role("analyst", TenantId::new(1), Some("readonly"), None)
            .unwrap();

        let perm_store = PermissionStore::new();
        let target = collection_target(DatabaseId::DEFAULT, TenantId::new(1), "data");
        perm_store
            .grant(&target, "readonly", Permission::Read, "admin", None)
            .unwrap();

        let id = identity("alice", vec![Role::Custom("analyst".into())], false);
        assert!(perm_store.check(
            &id,
            Permission::Read,
            DatabaseId::DEFAULT,
            "data",
            &role_store,
            NOOP
        ));
    }

    #[test]
    fn revoke_removes_grant() {
        let store = PermissionStore::new();
        let target = collection_target(DatabaseId::DEFAULT, TenantId::new(1), "users");
        store
            .grant(&target, "user:bob", Permission::Read, "admin", None)
            .unwrap();
        assert!(
            store
                .revoke(&target, "user:bob", Permission::Read, None)
                .unwrap()
        );

        let roles = RoleStore::new();
        let id = identity("bob", vec![], false);
        assert!(!store.check(
            &id,
            Permission::Read,
            DatabaseId::DEFAULT,
            "users",
            &roles,
            NOOP
        ));
    }

    #[test]
    fn builtin_role_still_works() {
        let store = PermissionStore::new();
        let roles = RoleStore::new();
        let id = identity("writer", vec![Role::ReadWrite], false);
        assert!(store.check(
            &id,
            Permission::Read,
            DatabaseId::DEFAULT,
            "anything",
            &roles,
            NOOP
        ));
        assert!(store.check(
            &id,
            Permission::Write,
            DatabaseId::DEFAULT,
            "anything",
            &roles,
            NOOP
        ));
        assert!(!store.check(
            &id,
            Permission::Drop,
            DatabaseId::DEFAULT,
            "anything",
            &roles,
            NOOP
        ));
    }

    #[test]
    fn denied_check_emits_permission_denied() {
        use crate::control::security::audit::emitter::test_helpers::CapturingEmitter;

        let store = PermissionStore::new();
        let roles = RoleStore::new();
        let emitter = CapturingEmitter::new();
        let id = identity("eve", vec![], false);

        let allowed = store.check(
            &id,
            Permission::Write,
            DatabaseId::DEFAULT,
            "secrets",
            &roles,
            &emitter,
        );
        assert!(!allowed);

        let recorded = emitter.recorded();
        assert_eq!(recorded.len(), 1);
        assert_eq!(recorded[0].0, AuditEvent::PermissionDenied);
    }

    #[test]
    fn allowed_check_does_not_emit() {
        use crate::control::security::audit::emitter::test_helpers::CapturingEmitter;

        let store = PermissionStore::new();
        let roles = RoleStore::new();
        let emitter = CapturingEmitter::new();
        let id = identity("admin", vec![], true);

        let allowed = store.check(
            &id,
            Permission::Write,
            DatabaseId::DEFAULT,
            "anything",
            &roles,
            &emitter,
        );
        assert!(allowed);
        assert!(emitter.recorded().is_empty());
    }

    #[test]
    fn tenant_wide_grant_covers_every_collection() {
        let store = PermissionStore::new();
        let roles = RoleStore::new();
        // `GRANT READ ON TENANT <name>` lands on the tenant target.
        let target = tenant_target(TenantId::new(1));
        store
            .grant(&target, "user:bob", Permission::Read, "admin", None)
            .unwrap();

        let id = identity("bob", vec![], false);
        // A tenant-wide grant confers the permission on any collection in
        // the tenant, with no per-collection grant.
        assert!(store.check(
            &id,
            Permission::Read,
            DatabaseId::DEFAULT,
            "orders",
            &roles,
            NOOP
        ));
        assert!(store.check(
            &id,
            Permission::Read,
            DatabaseId::DEFAULT,
            "invoices",
            &roles,
            NOOP
        ));
        // It does not widen to permissions that were not granted.
        assert!(!store.check(
            &id,
            Permission::Write,
            DatabaseId::DEFAULT,
            "orders",
            &roles,
            NOOP
        ));
    }

    #[test]
    fn check_tenant_honors_explicit_grant() {
        let store = PermissionStore::new();
        let roles = RoleStore::new();
        let target = tenant_target(TenantId::new(1));
        store
            .grant(&target, "user:ops", Permission::Backup, "admin", None)
            .unwrap();

        let granted = identity("ops", vec![], false);
        assert!(store.check_tenant(&granted, Permission::Backup, TenantId::new(1), &roles, NOOP));

        // A different user without the grant is denied.
        let other = identity("eve", vec![], false);
        assert!(!store.check_tenant(&other, Permission::Backup, TenantId::new(1), &roles, NOOP));
    }

    #[test]
    fn check_tenant_superuser_always_allowed() {
        let store = PermissionStore::new();
        let roles = RoleStore::new();
        let id = identity("admin", vec![], true);
        assert!(store.check_tenant(&id, Permission::Backup, TenantId::new(9), &roles, NOOP));
    }

    #[test]
    fn grant_cache_preserves_denial_and_accepts_mutation_after_panic_while_locked() {
        let store = PermissionStore::new();
        let roles = RoleStore::new();
        let denied = identity("bob", vec![], false);
        let panic_result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _guard = store.grants.write();
            panic!("simulated interrupted permission update");
        }));
        assert!(panic_result.is_err());

        assert!(!store.check(
            &denied,
            Permission::Read,
            DatabaseId::DEFAULT,
            "orders",
            &roles,
            NOOP
        ));
        let target = collection_target(DatabaseId::DEFAULT, TenantId::new(1), "orders");
        store
            .grant(&target, "user:bob", Permission::Read, "admin", None)
            .expect("post-panic grant must succeed");
        assert!(store.check(
            &denied,
            Permission::Read,
            DatabaseId::DEFAULT,
            "orders",
            &roles,
            NOOP
        ));
    }

    #[test]
    fn owner_cache_preserves_decision_and_accepts_mutation_after_panic_while_locked() {
        let store = PermissionStore::new();
        let roles = RoleStore::new();
        store
            .set_owner(
                "collection",
                DatabaseId::DEFAULT.as_u64(),
                TenantId::new(1),
                "orders",
                "alice",
                None,
            )
            .expect("seed owner");
        let panic_result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _guard = store.owners.write();
            panic!("simulated interrupted owner update");
        }));
        assert!(panic_result.is_err());

        let alice = identity("alice", vec![], false);
        assert!(store.check(
            &alice,
            Permission::Write,
            DatabaseId::DEFAULT,
            "orders",
            &roles,
            NOOP
        ));
        store
            .set_owner(
                "collection",
                DatabaseId::DEFAULT.as_u64(),
                TenantId::new(1),
                "orders",
                "bob",
                None,
            )
            .expect("post-panic ownership mutation must succeed");
        assert!(!store.check(
            &alice,
            Permission::Write,
            DatabaseId::DEFAULT,
            "orders",
            &roles,
            NOOP
        ));
        let bob = identity("bob", vec![], false);
        assert!(store.check(
            &bob,
            Permission::Write,
            DatabaseId::DEFAULT,
            "orders",
            &roles,
            NOOP
        ));
    }

    #[test]
    fn check_procedure_honors_roles_ownership_and_grants() {
        use crate::control::security::audit::emitter::test_helpers::CapturingEmitter;
        use crate::control::security::catalog::auth_types::object_type;

        let store = PermissionStore::new();
        let roles = RoleStore::new();
        let db = DatabaseId::DEFAULT;
        let other_db = DatabaseId::new(1025);

        let super_id = identity("root", vec![], true);
        let admin_id = identity("admin", vec![Role::TenantAdmin], false);
        let rw_id = identity("rw", vec![Role::ReadWrite], false);
        let ro_id = identity("ro", vec![Role::ReadOnly], false);
        let monitor_id = identity("mon", vec![Role::Monitor], false);
        let cluster_admin_id = identity("ca", vec![Role::ClusterAdmin], false);
        let unpriv_id = identity("eve", vec![Role::Custom("unpriv".into())], false);
        let wrong_db_owner = identity("db_other", vec![Role::DatabaseOwner(other_db)], false);
        let right_db_owner = identity("db_right", vec![Role::DatabaseOwner(db)], false);

        assert!(store.check_procedure(&super_id, db, "p", &roles, NOOP));
        assert!(store.check_procedure(&admin_id, db, "p", &roles, NOOP));
        assert!(store.check_procedure(&rw_id, db, "p", &roles, NOOP));
        assert!(store.check_procedure(&ro_id, db, "p", &roles, NOOP));
        assert!(store.check_procedure(&right_db_owner, db, "p", &roles, NOOP));

        let emitter = CapturingEmitter::new();
        assert!(!store.check_procedure(&monitor_id, db, "p", &roles, &emitter));
        assert!(!store.check_procedure(&cluster_admin_id, db, "p", &roles, &emitter));
        assert!(!store.check_procedure(&unpriv_id, db, "p", &roles, &emitter));
        assert!(!store.check_procedure(&wrong_db_owner, db, "p", &roles, &emitter));
        assert_eq!(emitter.recorded().len(), 4);
        assert!(
            emitter
                .recorded()
                .iter()
                .all(|(ev, _, _)| *ev == AuditEvent::PermissionDenied)
        );

        // Procedure owner is authorized only in the owning database.
        store
            .set_owner(
                object_type::PROCEDURE,
                db.as_u64(),
                TenantId::new(1),
                "owned_p",
                "eve",
                None,
            )
            .expect("seed procedure owner");
        assert!(store.check_procedure(&unpriv_id, db, "owned_p", &roles, NOOP));
        assert!(!store.check_procedure(&unpriv_id, other_db, "owned_p", &roles, NOOP));

        // Explicit GRANT EXECUTE ON PROCEDURE authorizes target db and role inheritance.
        roles
            .create_role("proc_caller", TenantId::new(1), None, None)
            .expect("create proc_caller");
        roles
            .create_role("proc_child", TenantId::new(1), Some("proc_caller"), None)
            .expect("create proc_child");
        store
            .grant(
                &procedure_target(db, TenantId::new(1), "secret_p"),
                "proc_caller",
                Permission::Execute,
                "admin",
                None,
            )
            .expect("grant execute on procedure");

        let child_id = identity("bob", vec![Role::Custom("proc_child".into())], false);
        assert!(store.check_procedure(&child_id, db, "secret_p", &roles, NOOP));
        assert!(!store.check_procedure(&child_id, other_db, "secret_p", &roles, NOOP));
        assert!(!store.check_procedure(&child_id, db, "other_p", &roles, NOOP));
    }

    #[test]
    fn database_scoped_roles_enforce_database_boundary_and_reject_tenant_checks() {
        let store = PermissionStore::new();
        let roles = RoleStore::new();
        let db_a = DatabaseId::new(10);
        let db_b = DatabaseId::new(11);

        let owner = identity("dbo", vec![Role::DatabaseOwner(db_a)], false);
        let editor = identity("dbe", vec![Role::DatabaseEditor(db_a)], false);
        let reader = identity("dbr", vec![Role::DatabaseReader(db_a)], false);
        let tenant_admin = identity("ta", vec![Role::TenantAdmin], false);

        // Collection and function checks allow matching DB and refuse other DBs.
        assert!(store.check(&owner, Permission::Drop, db_a, "c", &roles, NOOP));
        assert!(store.check(&editor, Permission::Write, db_a, "c", &roles, NOOP));
        assert!(store.check(&reader, Permission::Read, db_a, "c", &roles, NOOP));
        assert!(store.check_function(&owner, db_a, "f", &roles, NOOP));
        assert!(store.check_function(&editor, db_a, "f", &roles, NOOP));
        assert!(store.check_function(&reader, db_a, "f", &roles, NOOP));

        for (role_label, caller) in [("owner", &owner), ("editor", &editor), ("reader", &reader)] {
            for perm in [
                Permission::Read,
                Permission::Write,
                Permission::Create,
                Permission::Drop,
                Permission::Alter,
                Permission::Admin,
                Permission::Monitor,
                Permission::Execute,
                Permission::Backup,
            ] {
                assert!(
                    !store.check(caller, perm, db_b, "c", &roles, NOOP),
                    "{role_label} must not hold {perm:?} in db_b"
                );
                assert!(
                    !store.check_tenant(caller, perm, TenantId::new(1), &roles, NOOP),
                    "{role_label} must not pass check_tenant for {perm:?}"
                );
            }
            assert!(!store.check(caller, Permission::Backup, db_a, "c", &roles, NOOP));
            assert!(!store.check_function(caller, db_b, "f", &roles, NOOP));
        }

        // TenantAdmin role in tenant 1 does not authorize tenant 2.
        assert!(store.check_tenant(
            &tenant_admin,
            Permission::Backup,
            TenantId::new(1),
            &roles,
            NOOP
        ));
        assert!(!store.check_tenant(
            &tenant_admin,
            Permission::Admin,
            TenantId::new(2),
            &roles,
            NOOP
        ));

        // check_tenant_in_database preserves DatabaseOwner(db_a) within db_a while
        // still refusing other databases, missing database access, and Backup.
        let owner_with_access = AuthenticatedIdentity::new_regular(
            50,
            "dbo_db_a",
            TenantId::new(1),
            identity::AuthMethod::Trust,
            vec![Role::DatabaseOwner(db_a)],
            None,
            identity::DatabaseSet::Some(smallvec::smallvec![db_a, db_b]),
        );
        assert!(store.check_tenant_in_database(
            &owner_with_access,
            Permission::Admin,
            TenantId::new(1),
            db_a,
            &roles,
            NOOP
        ));
        assert!(!store.check_tenant_in_database(
            &owner_with_access,
            Permission::Backup,
            TenantId::new(1),
            db_a,
            &roles,
            NOOP
        ));
        assert!(!store.check_tenant_in_database(
            &owner_with_access,
            Permission::Admin,
            TenantId::new(1),
            db_b,
            &roles,
            NOOP
        ));
        // Even with DatabaseOwner(db_a), lacking DatabaseSet access to db_a denies.
        assert!(!store.check_tenant_in_database(
            &owner,
            Permission::Admin,
            TenantId::new(1),
            db_a,
            &roles,
            NOOP
        ));
    }
}
