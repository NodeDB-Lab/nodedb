// SPDX-License-Identifier: BUSL-1.1

//! Uncommitted-DDL overlay for the records an `ALTER` rewrites whole and no
//! registry overlays: database descriptors, quotas, scope grants, auth users
//! and OIDC providers.
//!
//! A rewrite inside an open transaction starts from the row its earlier
//! statements left. Started from the committed row, the second of two changes
//! drops the first. Each function takes the committed row and returns the row
//! the transaction sees.

use nodedb_types::QuotaRecord;

use crate::control::catalog_entry::CatalogEntry;
use crate::control::security::catalog::database_types::DatabaseDescriptor;
use crate::control::security::catalog::{StoredAuthUser, StoredOidcProvider, StoredScopeGrant};
use crate::types::{DatabaseId, TenantId};

use super::presence::visible_in_block;

/// The descriptor of database `id`.
pub fn resolve_database(
    id: DatabaseId,
    committed: Option<DatabaseDescriptor>,
) -> Option<DatabaseDescriptor> {
    visible_in_block(committed, |entry| match entry {
        CatalogEntry::PutDatabase(row) if row.id == id => Some(Some((**row).clone())),
        CatalogEntry::DeleteDatabase { db_id } if *db_id == id.as_u64() => Some(None),
        _ => None,
    })
}

/// The quota of database `id`.
pub fn resolve_database_quota(
    id: DatabaseId,
    committed: Option<QuotaRecord>,
) -> Option<QuotaRecord> {
    visible_in_block(committed, |entry| match entry {
        CatalogEntry::PutDatabaseQuota { db_id, record } if *db_id == id.as_u64() => {
            Some(Some((**record).clone()))
        }
        CatalogEntry::DeleteDatabaseQuota { db_id } if *db_id == id.as_u64() => Some(None),
        _ => None,
    })
}

/// The quota of tenant `tenant` in database `database`.
pub fn resolve_tenant_quota(
    database: DatabaseId,
    tenant: TenantId,
    committed: Option<QuotaRecord>,
) -> Option<QuotaRecord> {
    let ours =
        |db_id: u64, tenant_id: u64| db_id == database.as_u64() && tenant_id == tenant.as_u64();
    visible_in_block(committed, |entry| match entry {
        CatalogEntry::PutTenantQuota {
            db_id,
            tenant_id,
            record,
        } if ours(*db_id, *tenant_id) => Some(Some((**record).clone())),
        CatalogEntry::DeleteTenantQuota { db_id, tenant_id } if ours(*db_id, *tenant_id) => {
            Some(None)
        }
        _ => None,
    })
}

/// The grant of scope `scope` to grantee `grantee_id` of type `grantee_type`.
pub fn resolve_scope_grant(
    scope: &str,
    grantee_type: &str,
    grantee_id: &str,
    committed: Option<StoredScopeGrant>,
) -> Option<StoredScopeGrant> {
    let wanted = (scope, grantee_type, grantee_id);
    visible_in_block(committed, |entry| match entry {
        CatalogEntry::PutScopeGrant(row)
            if (
                row.scope_name.as_str(),
                row.grantee_type.as_str(),
                row.grantee_id.as_str(),
            ) == wanted =>
        {
            Some(Some((**row).clone()))
        }
        CatalogEntry::DeleteScopeGrant {
            scope_name,
            grantee_type,
            grantee_id,
        } if (
            scope_name.as_str(),
            grantee_type.as_str(),
            grantee_id.as_str(),
        ) == wanted =>
        {
            Some(None)
        }
        _ => None,
    })
}

/// The auth user `id`.
pub fn resolve_auth_user(id: &str, committed: Option<StoredAuthUser>) -> Option<StoredAuthUser> {
    visible_in_block(committed, |entry| match entry {
        CatalogEntry::PutAuthUser(row) if row.id == id => Some(Some((**row).clone())),
        CatalogEntry::DeleteAuthUser { id: gone } if gone == id => Some(None),
        _ => None,
    })
}

/// The OIDC provider `name`.
pub fn resolve_oidc_provider(
    name: &str,
    committed: Option<StoredOidcProvider>,
) -> Option<StoredOidcProvider> {
    visible_in_block(committed, |entry| match entry {
        CatalogEntry::PutOidcProvider(row) if row.provider_name == name => {
            Some(Some((**row).clone()))
        }
        CatalogEntry::DeleteOidcProvider { name: gone } if gone == name => Some(None),
        _ => None,
    })
}
