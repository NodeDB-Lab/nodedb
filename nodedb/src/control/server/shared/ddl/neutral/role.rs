// SPDX-License-Identifier: BUSL-1.1

//! Protocol-neutral `role` DDL — CREATE / DROP ROLE, ALTER ROLE (GRANT /
//! REVOKE / SET INHERIT), and the shared `set_role_parent` inheritance mutator.
//!
//! The tenant-admin gate, IF [NOT] EXISTS short-circuits, `prepare_role`,
//! parent-existence + inheritance-cycle validation, catalog propose, the
//! post-apply role check, and `audit_record` run here. The result is the
//! protocol-neutral [`DdlResult`] / [`DdlError`].

use nodedb_sql::ddl_ast::AlterRoleOp;

use std::collections::HashMap;

use crate::control::catalog_entry::CatalogEntry;
use crate::control::metadata_proposer::{BatchOutcome, propose_catalog_batch_async};
use crate::control::security::audit::AuditEvent;
use crate::control::security::catalog::StoredRole;
use crate::control::security::identity::AuthenticatedIdentity;
use crate::control::security::role::CustomRole;
use crate::control::state::SharedState;

use super::super::result::{DdlError, DdlResult};
use super::auth_support::{require_tenant_admin, status, strip_if_exists, strip_if_not_exists};
use super::grant;

/// CREATE ROLE [IF NOT EXISTS] <name> [INHERIT <parent>]
pub async fn create_role(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    parts: &[&str],
) -> Result<Vec<DdlResult>, DdlError> {
    require_tenant_admin(identity, "create roles")?;

    let (if_not_exists, parts) = strip_if_not_exists(parts, 2);

    if parts.len() < 3 {
        return Err(DdlError::new(
            "42601",
            "syntax: CREATE ROLE [IF NOT EXISTS] <name> [INHERIT <parent>]",
        ));
    }

    let name = parts[2];
    super::auth_support::require_superuser_for_role(
        identity,
        &super::auth_support::parse_role(name),
    )?;

    let parent_arg = if parts.len() >= 5 && parts[3].eq_ignore_ascii_case("INHERIT") {
        let p = parts[4];
        super::auth_support::require_superuser_for_role(
            identity,
            &super::auth_support::parse_role(p),
        )?;
        Some(p)
    } else {
        None
    };

    let tenant_recorded =
        super::role_checks::tenant_recorded(state.credentials.catalog(), identity.tenant_id)
            .map_err(|e| DdlError::from_error_in_context("catalog read", &e))?;

    let mut deferred_err: Option<DdlError> = None;
    let mut if_not_exists_noop = false;

    // Run role visibility, parent validation, duplicate checks, and PutRole
    // under the serialized DDL preparation lock and cluster lease so concurrent
    // CREATE ROLE requests cannot collide.
    let batch = propose_catalog_batch_async(state, |catalog| {
        if let Err(err) =
            super::role_checks::refuse_dropped_tenant(catalog, identity.tenant_id, tenant_recorded)?
        {
            deferred_err = Some(err);
            return Ok(Vec::new());
        }

        let visible = super::role_checks::visible_roles_in(catalog)?;

        // `IF NOT EXISTS`: re-creating an existing role visible in the
        // caller's tenant is a no-op success. Roles in other tenants fall
        // through so the global name collision is refused with SQLSTATE
        // 42710, for a superuser too.
        if if_not_exists
            && visible
                .get(name)
                .is_some_and(|r| r.tenant_id == identity.tenant_id)
        {
            if_not_exists_noop = true;
            return Ok(Vec::new());
        }

        let parent = if let Some(p) = parent_arg {
            let parent_visible = visible
                .get(p)
                .is_some_and(|r| identity.is_superuser || r.tenant_id == identity.tenant_id);
            if !crate::control::security::role_assignment::is_builtin_role_name(p)
                && !parent_visible
            {
                deferred_err = Some(DdlError::new(
                    "42704",
                    format!("parent role '{p}' does not exist"),
                ));
                return Ok(Vec::new());
            }
            Some(p)
        } else {
            None
        };

        let stored = match crate::control::security::role::prepare_role_against(
            name,
            identity.tenant_id,
            parent,
            &visible,
        ) {
            Ok(stored) => stored,
            Err(err) => {
                deferred_err = Some(DdlError::new("42710", err.to_string()));
                return Ok(Vec::new());
            }
        };
        Ok(vec![CatalogEntry::PutRole(Box::new(stored))])
    })
    .await
    .map_err(|e| DdlError::from_error_in_context("metadata propose", &e))?;

    if if_not_exists_noop {
        return Ok(status("CREATE ROLE"));
    }
    if let Some(err) = deferred_err {
        return Err(err);
    }

    if matches!(batch.outcome, BatchOutcome::Replicated { .. }) {
        super::role_checks::confirm_role(state, name, parent_arg)?;
    }

    state.audit_record(
        AuditEvent::PrivilegeChange,
        Some(identity.tenant_id),
        &identity.username,
        &format!(
            "created role '{name}'{}",
            parent_arg.map_or(String::new(), |p| format!(" inheriting from '{p}'"))
        ),
    );

    Ok(status("CREATE ROLE"))
}

/// DROP ROLE [IF EXISTS] <name>
pub async fn drop_role(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    parts: &[&str],
) -> Result<Vec<DdlResult>, DdlError> {
    require_tenant_admin(identity, "drop roles")?;

    let (if_exists, parts) = strip_if_exists(parts, 2);

    if parts.len() < 3 {
        return Err(DdlError::new(
            "42601",
            "syntax: DROP ROLE [IF EXISTS] <name>",
        ));
    }

    let name = parts[2];
    super::auth_support::require_superuser_for_role(
        identity,
        &super::auth_support::parse_role(name),
    )?;
    let exists_before = super::role_checks::role_in_caller_tenant(state, identity, name);
    if !exists_before {
        // `IF EXISTS`: dropping a missing role is a no-op success.
        if if_exists {
            return Ok(status("DROP ROLE"));
        }
        return Err(DdlError::new(
            "42704",
            format!("role '{name}' does not exist"),
        ));
    }

    // As PostgreSQL does, a role that users hold or roles inherit from is
    // not dropped: dropping it will leave them naming a role that grants
    // nothing.
    super::role_checks::check_role_droppable(state, name)?;

    let entry = crate::control::catalog_entry::CatalogEntry::DeleteRole {
        name: name.to_string(),
    };
    let outcome = crate::control::metadata_proposer::propose_catalog_entry_async(state, &entry)
        .await
        .map_err(|e| DdlError::from_error_in_context("metadata propose", &e))?;
    // The synchronous post-apply removed the role from this node's cache
    // before the propose returned. A role still present means the apply
    // skipped the entry: a user or role came to depend on it before the drop
    // committed. A buffered drop applies at COMMIT.
    if outcome.is_durable() && state.roles.get_role(name).is_some() {
        super::role_checks::check_role_droppable(state, name)?;
        return Err(DdlError::new(
            "40001",
            format!("transient: the drop of role '{name}' was superseded, retry"),
        ));
    }

    state.audit_record(
        AuditEvent::PrivilegeChange,
        Some(identity.tenant_id),
        &identity.username,
        &format!("dropped role '{name}'"),
    );
    Ok(status("DROP ROLE"))
}

/// Typed dispatch for `ALTER ROLE` — covers GRANT, REVOKE, and SET INHERIT forms.
///
/// Reuses the protocol-neutral `grant_permission` / `revoke_permission` for the
/// permission forms so all permission mutations go through the same
/// catalog-propose path and emit `AuditEvent::PrivilegeChange`.
pub async fn alter_role_typed(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    database_id: crate::types::DatabaseId,
    role_name: &str,
    sub_op: &AlterRoleOp,
) -> Result<Vec<DdlResult>, DdlError> {
    require_tenant_admin(identity, "alter roles")?;
    super::auth_support::require_superuser_for_role(
        identity,
        &super::auth_support::parse_role(role_name),
    )?;

    // The role must exist before we mutate it: committed, or created earlier
    // in this transaction.
    if !super::role_checks::role_in_caller_tenant(state, identity, role_name) {
        return Err(DdlError::new(
            "42704",
            format!("role '{role_name}' not found"),
        ));
    }

    match sub_op {
        AlterRoleOp::Grant {
            permission,
            target_type,
            target_name,
        } => {
            grant::permission::grant_permission(
                state,
                identity,
                database_id,
                std::slice::from_ref(permission),
                target_type,
                target_name,
                role_name,
            )
            .await
        }

        AlterRoleOp::Revoke {
            permission,
            target_type,
            target_name,
        } => {
            grant::permission::revoke_permission(
                state,
                identity,
                database_id,
                std::slice::from_ref(permission),
                target_type,
                target_name,
                role_name,
            )
            .await
        }

        AlterRoleOp::SetInherit { parent } => {
            super::auth_support::require_superuser_for_role(
                identity,
                &super::auth_support::parse_role(parent),
            )?;
            set_role_parent(state, role_name, Some(parent)).await?;

            state.audit_record(
                AuditEvent::PrivilegeChange,
                Some(identity.tenant_id),
                &identity.username,
                &format!("altered role '{role_name}': set inherit '{parent}'"),
            );

            Ok(status("ALTER ROLE"))
        }
    }
}

/// Set (`parent = Some`) or clear (`parent = None`) a custom role's
/// inheritance parent.
///
/// Shared by `ALTER ROLE <name> SET INHERIT <parent>` and the role-to-role
/// form of `GRANT <role> TO <role>` / `REVOKE <role> FROM <role>` so every
/// inheritance mutation goes through one catalog-propose path. The caller
/// is responsible for the `require_tenant_admin` privilege check and for
/// emitting the audit record.
pub async fn set_role_parent(
    state: &SharedState,
    role_name: &str,
    parent: Option<&str>,
) -> Result<(), DdlError> {
    // The record is built under the DDL preparation lock, from the roles as
    // they stand there. A parent set by a concurrent statement is part of
    // that read, so two opposite grants cannot both pass the cycle check.
    let mut deferred_err: Option<DdlError> = None;
    let batch = propose_catalog_batch_async(state, |_catalog| {
        let visible = super::role_checks::visible_roles(state);
        let created_at = state
            .roles
            .get_role(role_name)
            .map_or_else(now_secs, |role| role.created_at);
        match plan_role_parent(&visible, role_name, parent, created_at) {
            Ok(stored) => Ok(vec![CatalogEntry::PutRole(Box::new(stored))]),
            Err(err) => {
                deferred_err = Some(err);
                Ok(Vec::new())
            }
        }
    })
    .await
    .map_err(|e| DdlError::from_error_in_context("metadata propose", &e))?;
    if let Some(err) = deferred_err {
        return Err(err);
    }
    match batch.outcome {
        BatchOutcome::Replicated { .. } => {
            super::role_checks::confirm_role(state, role_name, parent)
        }
        BatchOutcome::Buffered => Ok(()),
        BatchOutcome::Empty => Err(DdlError::internal(
            "the role parent write planned no catalog entry without an error",
        )),
    }
}

fn now_secs() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs()
}

/// The record that gives role `role_name` the parent `parent`, built against
/// `visible`. A cycle, a missing parent, or a missing role is refused.
/// `created_at` is the time the role was created, which the record keeps.
fn plan_role_parent(
    visible: &HashMap<String, CustomRole>,
    role_name: &str,
    parent: Option<&str>,
    created_at: u64,
) -> Result<StoredRole, DdlError> {
    let old_role = visible
        .get(role_name)
        .ok_or_else(|| DdlError::new("42704", format!("role '{role_name}' not found")))?;

    if let Some(parent) = parent {
        if !crate::control::security::role_assignment::is_builtin_role_name(parent) {
            let Some(parent_role) = visible.get(parent) else {
                return Err(DdlError::new(
                    "42704",
                    format!("parent role '{parent}' does not exist"),
                ));
            };
            if parent_role.tenant_id != old_role.tenant_id {
                return Err(DdlError::new(
                    "42704",
                    format!("parent role '{parent}' does not exist"),
                ));
            }
        }
        // Reject self-inheritance and multi-hop cycles, and enforce the
        // inheritance-depth cap, the same invariant `CREATE ROLE` checks.
        crate::control::security::role::check_inheritance_cycle_against(role_name, parent, visible)
            .map_err(|e| DdlError::new("42P16", e.to_string()))?;
    }

    Ok(StoredRole {
        name: role_name.to_string(),
        tenant_id: old_role.tenant_id.as_u64(),
        parent: parent.unwrap_or("").to_string(),
        created_at,
    })
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use super::*;
    use crate::control::cluster::test_one_node::boot;
    use crate::control::security::identity::{DatabaseSet, Role};
    use crate::types::TenantId;

    fn role(name: &str, parent: Option<&str>) -> (String, CustomRole) {
        (
            name.to_string(),
            CustomRole {
                name: name.to_string(),
                tenant_id: TenantId::new(1),
                parent: parent.map(str::to_string),
                created_at: 0,
            },
        )
    }

    #[test]
    fn a_new_parent_keeps_the_role_creation_time() {
        let visible: HashMap<_, _> = [role("a", None), role("b", None)].into();
        let stored = plan_role_parent(&visible, "a", Some("b"), 777).expect("plan");
        assert_eq!(stored.created_at, 777);
        assert_eq!(stored.parent, "b");
        assert_eq!(stored.tenant_id, 1);
    }

    #[test]
    fn clearing_the_parent_keeps_the_role_creation_time() {
        let visible: HashMap<_, _> = [role("a", Some("b")), role("b", None)].into();
        let stored = plan_role_parent(&visible, "a", None, 555).expect("plan");
        assert_eq!(stored.created_at, 555);
        assert_eq!(stored.parent, "");
    }

    #[test]
    fn a_parent_that_already_inherits_the_role_is_a_cycle() {
        let visible: HashMap<_, _> = [role("a", Some("b")), role("b", None)].into();
        let refused = plan_role_parent(&visible, "b", Some("a"), 1).expect_err("cycle");
        assert_eq!(refused.sqlstate, "42P16");
    }

    #[test]
    fn a_missing_role_or_parent_is_refused() {
        let visible: HashMap<_, _> = [role("a", None)].into();
        let no_role = plan_role_parent(&visible, "gone", Some("a"), 1).expect_err("role");
        assert_eq!(no_role.sqlstate, "42704");
        let no_parent = plan_role_parent(&visible, "a", Some("gone"), 1).expect_err("parent");
        assert_eq!(no_parent.sqlstate, "42704");
    }

    fn superuser() -> AuthenticatedIdentity {
        AuthenticatedIdentity::new_internal_service(
            1,
            "nodedb",
            TenantId::new(1),
            vec![Role::Superuser],
            true,
            None,
            DatabaseSet::All,
        )
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn concurrent_create_role_same_name_serializes_cleanly() {
        let cluster = boot().await;
        let state = Arc::clone(&cluster.state);
        let s_a = Arc::clone(&state);
        let s_b = Arc::clone(&state);
        let id_a = superuser();
        let id_b = superuser();

        let (res_a, res_b) = tokio::join!(
            create_role(&s_a, &id_a, &["CREATE", "ROLE", "auditor"]),
            create_role(&s_b, &id_b, &["CREATE", "ROLE", "auditor"]),
        );

        let ok_count = usize::from(res_a.is_ok()) + usize::from(res_b.is_ok());
        assert_eq!(ok_count, 1, "exactly one wins: {res_a:?} / {res_b:?}");
        let err = res_a.err().or_else(|| res_b.err()).expect("loser error");
        assert_eq!(err.sqlstate, "42710");
        assert!(state.roles.get_role("auditor").is_some());
        cluster.shutdown().await;
    }
}
