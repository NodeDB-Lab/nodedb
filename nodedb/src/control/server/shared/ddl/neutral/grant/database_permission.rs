// SPDX-License-Identifier: BUSL-1.1

//! Protocol-neutral handlers for database-level GRANT and REVOKE statements.
//!
//! ```sql
//! GRANT ALL ON DATABASE <name> TO <user>;
//! GRANT CREATE COLLECTION ON DATABASE <name> TO <user>;
//! GRANT SELECT ON DATABASE <name> TO <user>;
//! REVOKE ALL ON DATABASE <name> FROM <user>;
//! ```
//!
//! The tenant-admin gate, catalog resolution of the database id and grantee
//! user record, `ALL` privilege expansion, catalog propose + single-node
//! fallback, and `audit_record` run here. The result is the protocol-neutral
//! [`DdlResult`] / [`DdlError`].
//!
//! Grants are stored in `_system.database_grants`. They are also reflected
//! into the user's `accessible_databases` set — new grants add the database
//! to the set; all privileges revoked removes it.

use crate::control::catalog_entry::CatalogEntry;
use crate::control::metadata_proposer::propose_catalog_entry_async;
use crate::control::security::audit::AuditEvent;
use crate::control::security::catalog::StoredUser;
use crate::control::security::identity::AuthenticatedIdentity;
use crate::control::state::SharedState;
use nodedb_types::id::DatabaseId;

use super::super::super::result::{DdlError, DdlResult};
use super::super::auth_support::{require_database_owner_or_higher, require_superuser_for_target};
use super::support::status;

/// Expand `privilege` into the canonical keys persisted in `_system.database_grants`.
///
/// `ALL` expands to every database privilege. `CREATE COLLECTION` maps to
/// `"CREATE_COLLECTION"` so `GRANT CREATE COLLECTION ON DATABASE ...` matches
/// what `authorize_database_permission` queries. `SELECT` and `CONNECT` map to
/// themselves.
///
/// Any other name is refused with `42601`. A stored grant row of any name
/// opens the database to its grantee.
fn resolve_database_privileges(privilege: &str) -> Result<Vec<&'static str>, DdlError> {
    Ok(if privilege.eq_ignore_ascii_case("ALL") {
        vec!["ALL", "CREATE_COLLECTION", "SELECT"]
    } else if privilege.eq_ignore_ascii_case("CREATE COLLECTION")
        || privilege.eq_ignore_ascii_case("CREATE_COLLECTION")
    {
        vec!["CREATE_COLLECTION"]
    } else if privilege.eq_ignore_ascii_case("SELECT") {
        vec!["SELECT"]
    } else if privilege.eq_ignore_ascii_case("CONNECT") {
        vec!["CONNECT"]
    } else {
        return Err(DdlError::new(
            "42601",
            format!("unknown database permission: {privilege}"),
        ));
    })
}

/// Resolve `db_name` and `grantee`, enforcing database ownership (or cluster_admin / superuser)
/// before revealing missing databases and tenant-scoping `grantee` for non-superusers.
fn authorize_and_resolve_database_grant(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    db_name: &str,
    grantee: &str,
    action: &str,
    target_action: &str,
) -> Result<(DatabaseId, StoredUser), DdlError> {
    let catalog = state.credentials.catalog();

    let db_id = catalog
        .get_database_id_by_name(db_name)
        .map_err(|e| DdlError::from_error_in_context("catalog lookup", &e))?;

    require_database_owner_or_higher(state, identity, db_id, action)?;

    let db_id = db_id
        .ok_or_else(|| DdlError::new("42704", format!("database '{db_name}' does not exist")))?;

    // Resolve the target user_id from the grantee name, scoped to the caller's
    // tenant unless superuser. A user created earlier in the transaction counts.
    let user_record = super::super::role_checks::visible_user_in(state, identity, grantee)
        .ok_or_else(|| DdlError::new("42704", format!("user '{grantee}' does not exist")))?;
    require_superuser_for_target(identity, &user_record, target_action)?;
    Ok((db_id, user_record))
}

/// Handle `GRANT <privilege> ON DATABASE <name> TO <user>`.
///
/// Accepted privileges: `ALL`, `CREATE COLLECTION`, `SELECT`.
pub async fn grant_database(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    privilege: &str,
    db_name: &str,
    grantee: &str,
) -> Result<Vec<DdlResult>, DdlError> {
    let (db_id, user_record) = authorize_and_resolve_database_grant(
        state,
        identity,
        db_name,
        grantee,
        &format!("GRANT ON DATABASE {db_name}"),
        "grant database permissions to",
    )?;

    let privileges = resolve_database_privileges(privilege)?;

    for priv_name in &privileges {
        propose_catalog_entry_async(
            state,
            &CatalogEntry::PutDatabaseGrant {
                db_id: db_id.as_u64(),
                user_id: user_record.user_id,
                privilege: (*priv_name).to_string(),
            },
        )
        .await
        .map_err(|e| DdlError::from_error_in_context("catalog propose", &e))?;
    }

    state.audit_record(
        AuditEvent::PrivilegeChange,
        Some(identity.tenant_id),
        &identity.username,
        &format!("GRANT {} ON DATABASE {} TO {}", privilege, db_name, grantee),
    );

    Ok(status("GRANT"))
}

/// Handle `REVOKE <privilege> ON DATABASE <name> FROM <user>`.
pub async fn revoke_database(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    privilege: &str,
    db_name: &str,
    grantee: &str,
) -> Result<Vec<DdlResult>, DdlError> {
    let (db_id, user_record) = authorize_and_resolve_database_grant(
        state,
        identity,
        db_name,
        grantee,
        &format!("REVOKE ON DATABASE {db_name}"),
        "revoke database permissions from",
    )?;

    let privileges = resolve_database_privileges(privilege)?;

    for priv_name in &privileges {
        propose_catalog_entry_async(
            state,
            &CatalogEntry::DeleteDatabaseGrant {
                db_id: db_id.as_u64(),
                user_id: user_record.user_id,
                privilege: (*priv_name).to_string(),
            },
        )
        .await
        .map_err(|e| DdlError::from_error_in_context("catalog propose", &e))?;
    }

    state.audit_record(
        AuditEvent::PrivilegeChange,
        Some(identity.tenant_id),
        &identity.username,
        &format!(
            "REVOKE {} ON DATABASE {} FROM {}",
            privilege, db_name, grantee
        ),
    );

    Ok(status("REVOKE"))
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use super::*;
    use crate::bridge::dispatch::Dispatcher;
    use crate::control::security::catalog::database_types::{DatabaseDescriptor, DatabaseStatus};
    use crate::control::security::identity::{AuthMethod, DatabaseSet, Role};
    use crate::types::TenantId;
    use crate::wal::WalManager;

    fn seed_databases_and_users(state: &SharedState) -> (DatabaseId, DatabaseId, u64) {
        let catalog = state.credentials.catalog();
        let db_a = DatabaseId::new(2);
        let db_b = DatabaseId::new(3);
        for (id, name) in [(db_a, "db_a"), (db_b, "db_b")] {
            catalog
                .put_database(&DatabaseDescriptor {
                    id,
                    name: name.into(),
                    status: DatabaseStatus::Active,
                    created_at_lsn: 1,
                    quota_ref: 0,
                    parent_clone: None,
                    mirror_origin: None,
                    audit_dml: nodedb_types::AuditDmlMode::None,
                    idle_session_timeout_secs: 0,
                })
                .expect("put database");
        }
        let secret = uuid::Uuid::new_v4().to_string();
        let uid_a = state
            .credentials
            .create_user("user_a", &secret, TenantId::new(1), vec![Role::ReadWrite])
            .expect("create user_a");
        state
            .credentials
            .create_user("user_b", &secret, TenantId::new(2), vec![Role::ReadOnly])
            .expect("create user_b");
        state
            .credentials
            .create_user("su_user", &secret, TenantId::new(1), vec![Role::Superuser])
            .expect("create su_user");
        (db_a, db_b, uid_a)
    }

    fn test_state() -> (tempfile::TempDir, Arc<SharedState>) {
        let dir = tempfile::tempdir().expect("tempdir");
        let wal =
            Arc::new(WalManager::open_for_testing(&dir.path().join("db-perm.wal")).expect("wal"));
        let (dispatcher, _sides) = Dispatcher::new(1, 16);
        let state = SharedState::new(dispatcher, wal).expect("state");
        (dir, state)
    }

    fn user(id: u64, name: &str, tenant_id: u64, roles: Vec<Role>) -> AuthenticatedIdentity {
        AuthenticatedIdentity::new_regular(
            id,
            name,
            TenantId::new(tenant_id),
            AuthMethod::ScramSha256,
            roles,
            None,
            DatabaseSet::All,
        )
    }

    #[tokio::test]
    async fn database_grant_and_revoke_enforce_ownership_and_tenant_scoping() {
        let (_dir, state) = test_state();
        let (db_a, db_b, _) = seed_databases_and_users(&state);

        let bare_ta = user(10, "ta1", 1, vec![Role::TenantAdmin]);
        let ta_with_other_db = user(
            11,
            "ta1_b",
            1,
            vec![Role::TenantAdmin, Role::DatabaseOwner(db_b)],
        );
        let owner_a = user(12, "owner_a", 1, vec![Role::DatabaseOwner(db_a)]);
        let ca = user(13, "ca", 1, vec![Role::ClusterAdmin]);

        // Bare TenantAdmin and non-owning DatabaseOwner cannot grant/revoke on existing or missing DBs.
        for caller in [&bare_ta, &ta_with_other_db] {
            for db in ["db_a", "nonexistent_db"] {
                let err_g = grant_database(&state, caller, "SELECT", db, "user_a")
                    .await
                    .expect_err("non-owner must not grant on database");
                assert_eq!(err_g.sqlstate, "42501");

                let err_r = revoke_database(&state, caller, "SELECT", db, "user_a")
                    .await
                    .expect_err("non-owner must not revoke on database");
                assert_eq!(err_r.sqlstate, "42501");
            }
        }

        // DatabaseOwner(db_a) and ClusterAdmin in tenant 1 cannot touch foreign-tenant users or superusers.
        for caller in [&owner_a, &ca] {
            let err_foreign = grant_database(&state, caller, "SELECT", "db_a", "user_b")
                .await
                .expect_err("foreign tenant grantee must be hidden");
            assert_eq!(err_foreign.sqlstate, "42704");

            let err_su = grant_database(&state, caller, "SELECT", "db_a", "su_user")
                .await
                .expect_err("non-superuser cannot grant on superuser");
            assert_eq!(err_su.sqlstate, "42501");
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn database_owner_and_superuser_can_grant_and_revoke_database_privileges() {
        let cluster = crate::control::cluster::test_one_node::boot().await;
        let state = &cluster.state;
        let (db_a, _, uid_a) = seed_databases_and_users(state);

        let owner_a = user(12, "owner_a", 1, vec![Role::DatabaseOwner(db_a)]);
        grant_database(state, &owner_a, "SELECT", "db_a", "user_a")
            .await
            .expect("database_owner can grant on own database");
        assert!(
            state
                .credentials
                .catalog()
                .has_database_grant(db_a, uid_a, "SELECT")
                .expect("read grant")
        );

        revoke_database(state, &owner_a, "SELECT", "db_a", "user_a")
            .await
            .expect("database_owner can revoke on own database");
        assert!(
            !state
                .credentials
                .catalog()
                .has_database_grant(db_a, uid_a, "SELECT")
                .expect("read grant")
        );

        let su = AuthenticatedIdentity::new_internal_service(
            1,
            "nodedb",
            TenantId::new(0),
            vec![Role::Superuser],
            true,
            None,
            DatabaseSet::All,
        );
        let uid_b = state
            .credentials
            .stored_user("user_b")
            .expect("user_b")
            .user_id;
        grant_database(state, &su, "CREATE COLLECTION", "db_a", "user_b")
            .await
            .expect("superuser can grant across tenants");
        assert!(
            state
                .credentials
                .catalog()
                .has_database_grant(db_a, uid_b, "CREATE_COLLECTION")
                .expect("read cross-tenant grant")
        );

        cluster.shutdown().await;
    }

    #[test]
    fn unknown_database_privilege_is_refused() {
        for name in ["BOGUS", "SELECT, CREATE COLLECTION", ""] {
            let err = resolve_database_privileges(name).expect_err("unknown privilege");
            assert_eq!(err.sqlstate, "42601");
        }
        assert_eq!(
            resolve_database_privileges("create collection").unwrap(),
            vec!["CREATE_COLLECTION"]
        );
        assert_eq!(
            resolve_database_privileges("connect").unwrap(),
            vec!["CONNECT"]
        );
    }
}
