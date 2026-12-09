// SPDX-License-Identifier: BUSL-1.1

//! Handler for `ALTER TENANT <name> IN DATABASE <db> SET QUOTA (...)`.
//!
//! Loads the tenant's stored `QuotaRecord` (or `QuotaRecord::DEFAULT`), merges
//! the partial spec, validates the result, and replicates it to
//! `_system.tenant_quotas` through the metadata raft group. Post-apply pushes
//! the record into live enforcement on every node: the admission registry's
//! tenant connection cap and the memory governor's tenant byte ceiling.

use nodedb_sql::ddl_ast::AlterTenantOperation;
use nodedb_types::QuotaRecord;

use crate::control::catalog_entry::entry::CatalogEntry;
use crate::control::security::audit::AuditEvent;
use crate::control::security::identity::AuthenticatedIdentity;
use crate::control::state::SharedState;

use super::super::super::result::{DdlError, DdlResult};
use super::super::replicate::propose_and_apply_async;
use super::support::{authorize_and_resolve_tenant_in_database, status};

/// Handle `ALTER TENANT <name> IN DATABASE <db> SET QUOTA (...)`.
pub async fn handle_alter_tenant_quota(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    name: &str,
    database: &str,
    operation: &AlterTenantOperation,
) -> Result<Vec<DdlResult>, DdlError> {
    let (db_id, tenant_id) = authorize_and_resolve_tenant_in_database(
        state,
        identity,
        name,
        database,
        "alter tenant quota",
    )?;

    let catalog = state.credentials.catalog();
    let AlterTenantOperation::SetQuota(spec) = operation;

    // Load existing record (or DEFAULT) and keep a verbatim copy so the audit
    // entry records the exact before/after; the catalog layer enforces the
    // sum-of-tenant-quotas ≤ database-quota invariant on `check_tenant_quota`.
    let before = catalog
        .get_tenant_quota(db_id, tenant_id)
        .map_err(|e| DdlError::from_error_in_context("quota read failed", &e))?
        .unwrap_or(QuotaRecord::DEFAULT);
    let mut record = before.clone();
    record.merge(spec);

    catalog
        .check_tenant_quota(db_id, tenant_id, &record)
        .map_err(|e| DdlError::from_error(&e))?;

    // Replicated: every node writes the row and installs the quota in its live
    // enforcement components via post-apply.
    propose_and_apply_async(
        state,
        &CatalogEntry::PutTenantQuota {
            db_id: db_id.as_u64(),
            tenant_id: tenant_id.as_u64(),
            record: Box::new(record.clone()),
        },
    )
    .await?;

    state.audit_record(
        AuditEvent::AdminAction,
        Some(tenant_id),
        &identity.username,
        &format!(
            "ALTER TENANT {name} IN DATABASE {database} SET QUOTA — before: [{}] — after: [{}]",
            before.audit_summary(),
            record.audit_summary()
        ),
    );

    Ok(status("ALTER TENANT"))
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use nodedb_types::{DatabaseId, QuotaSpec, TenantId};

    use super::*;
    use crate::bridge::dispatch::Dispatcher;
    use crate::control::security::catalog::StoredTenant;
    use crate::control::security::identity::{AuthMethod, DatabaseSet, Role};
    use crate::wal::WalManager;

    fn seed_tenants(state: &SharedState) {
        let catalog = state.credentials.catalog();
        catalog
            .bootstrap_default_database()
            .expect("bootstrap default");
        for (id, name, admin) in [(1, "alpha", "ta_alpha"), (2, "beta", "ta_beta")] {
            catalog
                .put_tenant(&StoredTenant {
                    tenant_id: id,
                    name: name.into(),
                    created_at: 0,
                    is_active: true,
                    admin_username: admin.into(),
                })
                .expect("put tenant");
        }
    }

    fn test_state() -> (tempfile::TempDir, Arc<SharedState>) {
        let dir = tempfile::tempdir().expect("tempdir");
        let wal = Arc::new(
            WalManager::open_for_testing(&dir.path().join("alter-quota.wal")).expect("wal"),
        );
        let (dispatcher, _sides) = Dispatcher::new(1, 16);
        let state = SharedState::new(dispatcher, wal).expect("state");
        seed_tenants(&state);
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

    fn qps_op(max_qps: u32) -> AlterTenantOperation {
        AlterTenantOperation::SetQuota(QuotaSpec {
            max_qps: Some(max_qps),
            ..QuotaSpec::default()
        })
    }

    #[tokio::test]
    async fn tenant_admin_cannot_alter_foreign_or_unknown_tenant_quota() {
        let (_dir, state) = test_state();
        let ta_alpha = user(10, "ta_alpha", 1, vec![Role::TenantAdmin]);
        let rw_alpha = user(11, "rw_alpha", 1, vec![Role::ReadWrite]);
        let owner_alpha = user(
            12,
            "owner_alpha",
            1,
            vec![Role::DatabaseOwner(DatabaseId::DEFAULT)],
        );

        let err_foreign =
            handle_alter_tenant_quota(&state, &ta_alpha, "beta", "default", &qps_op(500))
                .await
                .expect_err("tenant_admin must not alter another tenant's quota");
        let err_unknown = handle_alter_tenant_quota(
            &state,
            &ta_alpha,
            "missing_tenant",
            "missing_db",
            &qps_op(500),
        )
        .await
        .expect_err("tenant_admin must get identical refusal for unknown tenant/db");
        assert_eq!(err_foreign.sqlstate, "42501");
        assert_eq!(err_foreign.sqlstate, err_unknown.sqlstate);
        assert_eq!(err_foreign.message, err_unknown.message);

        for non_admin in [&rw_alpha, &owner_alpha] {
            let err =
                handle_alter_tenant_quota(&state, non_admin, "alpha", "default", &qps_op(500))
                    .await
                    .expect_err("non-admin must be denied");
            assert_eq!(err.sqlstate, "42501");
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn tenant_admin_own_tenant_and_cluster_admin_or_superuser_cross_tenant_succeed() {
        let cluster = crate::control::cluster::test_one_node::boot().await;
        let state = &cluster.state;
        seed_tenants(state);

        let ta_alpha = user(10, "ta_alpha", 1, vec![Role::TenantAdmin]);
        handle_alter_tenant_quota(state, &ta_alpha, "alpha", "default", &qps_op(100))
            .await
            .expect("tenant_admin can alter own tenant quota");

        let ca = user(13, "ca", 1, vec![Role::ClusterAdmin]);
        handle_alter_tenant_quota(state, &ca, "beta", "default", &qps_op(200))
            .await
            .expect("cluster_admin can alter another tenant's quota");

        let su = AuthenticatedIdentity::new_internal_service(
            1,
            "su",
            TenantId::new(0),
            vec![Role::Superuser],
            true,
            None,
            DatabaseSet::All,
        );
        handle_alter_tenant_quota(state, &su, "beta", "default", &qps_op(300))
            .await
            .expect("superuser can alter any tenant's quota");

        let stored = state
            .credentials
            .catalog()
            .get_tenant_quota(DatabaseId::DEFAULT, TenantId::new(2))
            .expect("read quota")
            .expect("beta quota stored");
        assert_eq!(stored.max_qps, 300);

        cluster.shutdown().await;
    }
}
