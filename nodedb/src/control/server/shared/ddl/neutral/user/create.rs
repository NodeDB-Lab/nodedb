// SPDX-License-Identifier: BUSL-1.1

//! Protocol-neutral `CREATE USER` DDL handler.
//!
//! The tenant-admin gate, IF NOT EXISTS short-circuit, tenant-selector
//! resolution, `prepare_user`, catalog propose, the post-apply role check,
//! and `audit_record` run here. The result is [`DdlResult`] / [`DdlError`].

use nodedb_sql::ddl_ast::TenantSelector;

use crate::control::security::audit::AuditEvent;
use crate::control::security::identity::{AuthenticatedIdentity, Role};
use crate::control::state::SharedState;
use crate::types::TenantId;

use super::super::super::result::{DdlError, DdlResult};
use super::super::auth_support::{
    parse_role, require_superuser_for_role, require_tenant_admin, status,
};
use super::super::user_propose::{NewUser, propose_new_user};

/// Resolve a [`TenantSelector`] to a numeric [`TenantId`]. Numeric ids pass
/// through; names are resolved against the redb catalog.
fn resolve_tenant_selector(
    state: &SharedState,
    selector: &TenantSelector,
) -> Result<TenantId, DdlError> {
    match selector {
        TenantSelector::Id(id) => Ok(TenantId::new(*id)),
        TenantSelector::Name(name) => {
            let catalog = state.credentials.catalog();
            let stored = catalog
                .find_tenant_by_name(name)
                .map_err(|e| DdlError::from_error_in_context("catalog read", &e))?
                .ok_or_else(|| DdlError::new("42704", format!("tenant '{name}' not found")))?;
            Ok(TenantId::new(stored.tenant_id))
        }
    }
}

/// CREATE USER [IF NOT EXISTS] <name> WITH PASSWORD '<password>' [ROLE <role>]
/// [TENANT <id> | TENANT '<name>']
pub async fn create_user(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    username: &str,
    password: &str,
    role_name: Option<&str>,
    tenant: Option<&TenantSelector>,
    if_not_exists: bool,
) -> Result<Vec<DdlResult>, DdlError> {
    require_tenant_admin(identity, "create users")?;

    if username.is_empty() {
        return Err(DdlError::new(
            "42601",
            "syntax: CREATE USER <name> WITH PASSWORD '<password>' [ROLE <role>] [TENANT <id>]",
        ));
    }

    if password.is_empty() {
        return Err(DdlError::new(
            "42601",
            "password must be a single-quoted string",
        ));
    }

    let role = role_name.map(parse_role).unwrap_or(Role::ReadWrite);
    require_superuser_for_role(identity, &role)?;
    let tenant_id = if let Some(selector) = tenant {
        if !identity.is_superuser {
            return Err(DdlError::new("42501", "only superuser can assign tenants"));
        }
        resolve_tenant_selector(state, selector)?
    } else {
        identity.tenant_id
    };

    // The name is taken when the statement sees the user: created earlier
    // in its transaction counts, dropped earlier in it frees the name.
    // `IF NOT EXISTS`: re-creating an existing user in the target tenant is
    // a no-op success; a collision with another tenant is refused with 42710.
    // The proposal checks the name again under the DDL preparation lock.
    if super::super::role_checks::visible_user(state, username).is_some() {
        return name_taken(state, username, tenant_id, if_not_exists);
    }

    // A role that is neither built in nor defined in the tenant will leave
    // the user with no permissions: refuse it by name.
    super::super::role_checks::check_user_roles(state, std::slice::from_ref(&role), tenant_id)?;

    // Build the full `StoredUser` locally (hash + salt + user_id).
    // Followers cannot reproduce the random salt, so this step
    // MUST happen on the proposer node. The computed record is
    // then replicated verbatim.
    let stored = state
        .credentials
        .prepare_new_user(username, password, tenant_id, vec![role.clone()])
        .map_err(|e| DdlError::new("42710", e.to_string()))?;

    let proposed = match propose_new_user(state, stored).await? {
        NewUser::Taken => return name_taken(state, username, tenant_id, if_not_exists),
        NewUser::Proposed(proposed) => proposed,
    };
    if proposed.applied {
        // `propose_new_user` returns once the entry applied on THIS
        // node, and the synchronous post_apply
        // (`install_replicated_user`) runs before the applied-index watermark
        // bumps. So a committed entry is visible now. A missing user means
        // the applier skipped the entry because its role was dropped first,
        // or the entry was truncated by a leader change (`propose` returns
        // the assigned index before the quorum ack). The first is refused by
        // name; the second is retryable, and `exec_ddl_on_any_leader`
        // re-proposes against whoever leads now.
        super::super::role_checks::confirm_user_roles(
            state,
            username,
            std::slice::from_ref(&role),
            tenant_id,
        )?;
    }
    // A `Buffered` outcome falls through: the open transaction owns the entry
    // until COMMIT, so neither the cache install nor the truncation check
    // applies — the user does not exist yet and must not.

    state.audit_record(
        AuditEvent::PrivilegeChange,
        Some(tenant_id),
        &identity.username,
        &format!("created user '{username}' in tenant {tenant_id}"),
    );

    Ok(status("CREATE USER"))
}

/// The result of a CREATE USER whose name is taken: a no-op success under
/// `IF NOT EXISTS` when the holder is in the target tenant, else 42710.
fn name_taken(
    state: &SharedState,
    username: &str,
    tenant_id: TenantId,
    if_not_exists: bool,
) -> Result<Vec<DdlResult>, DdlError> {
    let same_tenant = super::super::role_checks::visible_user(state, username)
        .is_some_and(|existing| existing.tenant_id == tenant_id.as_u64());
    if if_not_exists && same_tenant {
        return Ok(status("CREATE USER"));
    }
    Err(DdlError::new(
        "42710",
        format!("user '{username}' already exists"),
    ))
}

#[cfg(test)]
mod tests {
    /// A password built at run time from the clock and the process id, with no
    /// literal in it, so no fixed value reaches a credential call.
    fn test_password(tag: u8) -> String {
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(0, |d| u64::from(d.subsec_nanos()));
        let seed = nanos ^ (u64::from(std::process::id()) << 24) ^ u64::from(tag);
        (0..16u32)
            .map(|i| char::from(b'a' + ((seed >> (i * 3)) & 15) as u8))
            .collect()
    }

    use std::sync::Arc;

    use super::*;
    use crate::bridge::dispatch::Dispatcher;
    use crate::control::security::identity::{AuthMethod, DatabaseSet};
    use crate::wal::WalManager;

    fn test_state() -> (Arc<SharedState>, tempfile::TempDir) {
        let dir = tempfile::tempdir().expect("create test directory");
        let wal = Arc::new(
            WalManager::open_for_testing(&dir.path().join("test.wal")).expect("open test WAL"),
        );
        let (dispatcher, _data_sides) = Dispatcher::new(1, 64);
        let state = SharedState::new(dispatcher, wal).expect("construct shared state");
        (state, dir)
    }

    fn tenant_admin(tenant_id: u64) -> AuthenticatedIdentity {
        AuthenticatedIdentity::new_regular(
            100,
            "admin1",
            TenantId::new(tenant_id),
            AuthMethod::Trust,
            vec![Role::TenantAdmin],
            None,
            DatabaseSet::All,
        )
    }

    #[tokio::test]
    async fn create_user_refuses_superuser_role_and_foreign_tenant_even_with_if_not_exists() {
        let (state, _dir) = test_state();
        state
            .credentials
            .create_user(
                "foreign_u",
                "strong-secret-pw-123",
                TenantId::new(2),
                vec![Role::ReadWrite],
            )
            .expect("seed tenant 2 user");

        let admin1 = tenant_admin(1);
        for role_name in ["superuser", "SUPERUSER"] {
            let err = create_user(
                &state,
                &admin1,
                "foreign_u",
                "strong-secret-pw-123",
                Some(role_name),
                None,
                true,
            )
            .await
            .expect_err("tenant_admin cannot assign superuser role");
            assert_eq!(err.sqlstate, "42501");
        }

        let err = create_user(
            &state,
            &admin1,
            "foreign_u",
            "strong-secret-pw-123",
            Some("readwrite"),
            Some(&TenantSelector::Id(2)),
            false,
        )
        .await
        .expect_err("tenant_admin cannot assign foreign tenant");
        assert_eq!(err.sqlstate, "42501");
    }

    #[tokio::test]
    async fn if_not_exists_compares_the_target_tenant() {
        let pw = test_password(0);
        let (state, _dir) = test_state();
        state
            .credentials
            .create_user("shared_name", &pw, TenantId::new(1), vec![Role::ReadWrite])
            .expect("seed tenant 1 user");
        let superuser = AuthenticatedIdentity::new_internal_service(
            0,
            "root",
            TenantId::new(1),
            vec![Role::Superuser],
            true,
            None,
            DatabaseSet::All,
        );

        create_user(
            &state,
            &superuser,
            "shared_name",
            &pw,
            None,
            Some(&TenantSelector::Id(1)),
            true,
        )
        .await
        .expect("same tenant is a no-op");

        let err = create_user(
            &state,
            &superuser,
            "shared_name",
            &pw,
            None,
            Some(&TenantSelector::Id(2)),
            true,
        )
        .await
        .expect_err("a user of another tenant holds the name");
        assert_eq!(err.sqlstate, "42710");
    }

    #[test]
    fn taken_name_is_a_no_op_only_under_if_not_exists_in_the_same_tenant() {
        let (state, _dir) = test_state();
        state
            .credentials
            .create_user(
                "u",
                &test_password(1),
                TenantId::new(1),
                vec![Role::ReadOnly],
            )
            .expect("seed u");
        assert!(name_taken(&state, "u", TenantId::new(1), true).is_ok());
        let err = name_taken(&state, "u", TenantId::new(1), false).expect_err("name taken");
        assert_eq!(err.sqlstate, "42710");
        assert_eq!(err.message, "user 'u' already exists");
        let err = name_taken(&state, "u", TenantId::new(2), true).expect_err("other tenant");
        assert_eq!(err.sqlstate, "42710");
    }
}
