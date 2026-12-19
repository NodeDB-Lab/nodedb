// SPDX-License-Identifier: BUSL-1.1

//! Apply push provider catalog entries to `SystemCatalog` redb.

use nodedb_types::DatabaseId;

use crate::control::security::catalog::SystemCatalog;
use crate::event::push::EncryptedFcmProvider;

pub fn put(row: &EncryptedFcmProvider, catalog: &SystemCatalog) -> crate::Result<()> {
    catalog.put_push_provider(row)
}

pub fn remove(
    database_id: DatabaseId,
    tenant_id: u64,
    provider: &str,
    catalog: &SystemCatalog,
) -> crate::Result<()> {
    catalog
        .delete_push_provider(database_id, tenant_id, provider)
        .map(|_| ())
}
