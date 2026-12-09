// SPDX-License-Identifier: BUSL-1.1

//! `CREATE TENANT [IF NOT EXISTS] <name> [ID <id>] [WITH ADMIN <user>]`
//! handler.
//!
//! The handler runs the superuser gate (inline, no audit on denial — distinct
//! from `neutral::database::gate::require_superuser`, which does audit), the
//! `CatalogEntry::PutTenant` propose / single-node fallback, the auto-created
//! `tenant_admin` user, and the `TenantCreated` audit record. The result is
//! the protocol-neutral [`DdlResult`].

use crate::control::catalog_entry::CatalogEntry;
use crate::control::metadata_proposer::propose_catalog_batch_async;
use crate::control::security::audit::AuditEvent;
use crate::control::security::catalog::StoredTenant;
use crate::control::security::identity::{AuthenticatedIdentity, Role};
use crate::control::server::shared::session::ddl_buffer;
use crate::control::state::SharedState;
use crate::types::TenantId;

use super::super::super::result::{DdlError, DdlResult};
use super::super::auth_support::strip_if_not_exists;
use super::support::{ddl_err, status};

/// Optional `ID <id>` and `WITH ADMIN <user>` clauses parsed from the
/// tokens that follow the tenant name.
struct TenantOptions<'a> {
    explicit_id: Option<u64>,
    admin_override: Option<&'a str>,
}

/// Scan the tokens after the tenant name for `ID <id>` and `WITH ADMIN
/// <user>`. Both clauses are optional and order-independent.
fn parse_tenant_options<'a>(rest: &[&'a str]) -> Result<TenantOptions<'a>, DdlError> {
    let mut explicit_id = None;
    let mut admin_override = None;
    let mut i = 0;
    while i < rest.len() {
        if rest[i].eq_ignore_ascii_case("ID") && i + 1 < rest.len() {
            let id: u64 = rest[i + 1]
                .parse()
                .map_err(|_| ddl_err("42601", "TENANT ID must be a numeric value"))?;
            explicit_id = Some(id);
            i += 2;
        } else if rest[i].eq_ignore_ascii_case("WITH")
            && i + 2 < rest.len()
            && rest[i + 1].eq_ignore_ascii_case("ADMIN")
        {
            admin_override = Some(rest[i + 2]);
            i += 3;
        } else {
            i += 1;
        }
    }
    Ok(TenantOptions {
        explicit_id,
        admin_override,
    })
}

/// The default username auto-provisioned as a tenant's `tenant_admin`
/// when `CREATE TENANT` is run without an explicit `WITH ADMIN <user>`
/// clause. Defined once here so the `DROP TENANT` cleanup path can
/// identify and remove this lifecycle-owned account without the
/// convention drifting between the two sites.
pub(super) fn default_admin_username(tenant_name: &str) -> String {
    format!("{tenant_name}_admin")
}

/// Generate a unique initial password for an auto-provisioned tenant admin.
fn generated_admin_password(name: &str, tenant_id: TenantId) -> String {
    use sha2::{Digest, Sha256};

    let mut hasher = Sha256::new();
    hasher.update(name.as_bytes());
    hasher.update(tenant_id.as_u64().to_le_bytes());
    hasher.update(uuid::Uuid::new_v4().as_bytes());
    let hash = hasher.finalize();
    format!("ndb_{}", hex::encode(&hash[..12]))
}

/// `CREATE TENANT [IF NOT EXISTS] <name> [ID <id>] [WITH ADMIN <user>]`
///
/// Creates a tenant with default quotas. Only superuser can create tenants.
/// `name` is for display; the numeric ID is what's used internally. With
/// `IF NOT EXISTS`, re-creating an existing tenant is a no-op success.
pub async fn create_tenant(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    parts: &[&str],
) -> Result<Vec<DdlResult>, DdlError> {
    if !identity.is_superuser {
        return Err(ddl_err(
            "42501",
            "permission denied: only superuser can create tenants",
        ));
    }

    let (if_not_exists, parts) = strip_if_not_exists(parts, 2);

    if parts.len() < 3 {
        return Err(ddl_err(
            "42601",
            "syntax: CREATE TENANT [IF NOT EXISTS] <name> [ID <id>] [WITH ADMIN <user>]",
        ));
    }
    if ddl_buffer::is_active() {
        return Err(ddl_err(
            "0A000",
            "CREATE TENANT is not allowed inside an explicit transaction",
        ));
    }

    let name = parts[2];
    let opts = parse_tenant_options(&parts[3..])?;
    let admin_name = opts
        .admin_override
        .map_or_else(|| default_admin_username(name), str::to_string);

    let mut deferred_err: Option<DdlError> = None;
    let mut if_not_exists_noop = false;
    let mut planned: Option<(
        TenantId,
        StoredTenant,
        crate::control::security::catalog::StoredUser,
    )> = None;

    // Run uniqueness checks, ID allocation, admin preparation, and proposal
    // under the serialized DDL preparation lock and cluster lease so concurrent
    // CREATE TENANT requests cannot collide on duplicate IDs or names.
    propose_catalog_batch_async(state, |catalog| {
        if catalog.find_tenant_by_name(name)?.is_some() {
            if if_not_exists {
                if_not_exists_noop = true;
            } else {
                deferred_err = Some(ddl_err("42710", format!("tenant '{name}' already exists")));
            }
            return Ok(Vec::new());
        }

        if let Some(explicit_id) = opts.explicit_id
            && catalog
                .load_all_tenants()?
                .iter()
                .any(|existing| existing.tenant_id == explicit_id)
        {
            deferred_err = Some(ddl_err(
                "42710",
                format!("tenant id '{explicit_id}' already exists"),
            ));
            return Ok(Vec::new());
        }

        if catalog.get_user(&admin_name)?.is_some()
            || state.credentials.get_user(&admin_name).is_some()
        {
            deferred_err = Some(ddl_err(
                "42710",
                format!("user '{admin_name}' already exists"),
            ));
            return Ok(Vec::new());
        }

        let tenant_id = match opts.explicit_id {
            Some(id) => TenantId::new(id),
            None => TenantId::new(catalog.allocate_tenant_id()?),
        };

        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_secs();
        let stored = StoredTenant {
            tenant_id: tenant_id.as_u64(),
            name: name.to_string(),
            created_at: now,
            is_active: true,
            admin_username: admin_name.clone(),
        };

        let admin_password = generated_admin_password(name, tenant_id);
        let admin = match state.credentials.prepare_user(
            &admin_name,
            &admin_password,
            tenant_id,
            vec![Role::TenantAdmin],
        ) {
            Ok(admin) => admin,
            Err(err) => {
                deferred_err = Some(ddl_err("42710", format!("create tenant admin: {err}")));
                return Ok(Vec::new());
            }
        };

        let entry = CatalogEntry::PutTenantWithAdmin {
            tenant: Box::new(stored.clone()),
            admin: Box::new(admin.clone()),
        };
        planned = Some((tenant_id, stored, admin));
        Ok(vec![entry])
    })
    .await
    .map_err(|e| DdlError::from_error_in_context("metadata propose", &e))?;

    if if_not_exists_noop {
        return Ok(status("CREATE TENANT"));
    }
    if let Some(err) = deferred_err {
        return Err(err);
    }
    let Some((tenant_id, stored, admin)) = planned else {
        return Err(DdlError::internal(
            "CREATE TENANT planned no catalog entry without an error",
        ));
    };

    let catalog = state.credentials.catalog();
    let tenant_applied = catalog
        .load_all_tenants()
        .map_err(|e| DdlError::from_error_in_context("catalog read", &e))?
        .into_iter()
        .any(|persisted| persisted == stored);
    let admin_applied = catalog
        .get_user(&admin_name)
        .map_err(|e| DdlError::from_error_in_context("catalog read", &e))?
        .is_some_and(|persisted| persisted == admin);
    if !tenant_applied || !admin_applied {
        if if_not_exists
            && catalog
                .find_tenant_by_name(name)
                .map_err(|e| DdlError::from_error_in_context("catalog read", &e))?
                .is_some()
        {
            return Ok(status("CREATE TENANT"));
        }
        return Err(ddl_err(
            "42710",
            "tenant or administrator identity already exists",
        ));
    }
    tracing::info!(tenant = %name, admin = %admin_name, "auto-created tenant admin");

    state.audit_record(
        AuditEvent::TenantCreated,
        Some(tenant_id),
        &identity.username,
        &format!("created tenant '{name}' (id {tenant_id}) with admin '{admin_name}'"),
    );

    Ok(status("CREATE TENANT"))
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use crate::control::cluster::test_one_node::boot;
    use crate::control::security::identity::{AuthenticatedIdentity, DatabaseSet, Role};
    use crate::types::TenantId;

    use super::*;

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
    async fn concurrent_create_tenant_same_name_serializes_without_wasting_ids() {
        let cluster = boot().await;
        let state = Arc::clone(&cluster.state);
        let id_a = superuser();
        let id_b = superuser();
        let state_a = Arc::clone(&state);
        let state_b = Arc::clone(&state);

        let (res_a, res_b) = tokio::join!(
            create_tenant(&state_a, &id_a, &["CREATE", "TENANT", "acme"]),
            create_tenant(&state_b, &id_b, &["CREATE", "TENANT", "acme"]),
        );

        let ok_count = usize::from(res_a.is_ok()) + usize::from(res_b.is_ok());
        assert_eq!(
            ok_count, 1,
            "exactly one caller wins: {res_a:?} / {res_b:?}"
        );
        let err = res_a.err().or_else(|| res_b.err()).expect("loser error");
        assert_eq!(err.sqlstate, "42710");

        let catalog = state.credentials.catalog();
        let acme = catalog
            .find_tenant_by_name("acme")
            .expect("read tenant")
            .expect("acme created");
        // No leaked tenant ID from the losing request.
        assert_eq!(
            acme.tenant_id,
            crate::control::security::catalog::tenant_id_hwm::FIRST_USER_TENANT_ID
        );
        assert_eq!(
            catalog
                .allocate_tenant_id()
                .expect("next tenant id allocation"),
            acme.tenant_id + 1
        );

        cluster.shutdown().await;
    }
}
