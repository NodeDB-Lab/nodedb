// SPDX-License-Identifier: BUSL-1.1

//! Apply `RecordWalTombstone` catalog entries to `SystemCatalog` redb.

use crate::control::security::catalog::{SystemCatalog, catalog_err};

pub fn record(
    database_id: u64,
    tenant_id: u64,
    collection: &str,
    purge_lsn: u64,
    catalog: &SystemCatalog,
) -> crate::Result<()> {
    catalog
        .record_wal_tombstone(database_id, tenant_id, collection, purge_lsn)
        .map_err(|e| {
            catalog_err(
                &format!(
                    "record_wal_tombstone for '{collection}' \
                     (database {database_id}, tenant {tenant_id}, purge_lsn {purge_lsn})"
                ),
                e,
            )
        })
}

#[cfg(test)]
#[path = "wal_tombstone_tests.rs"]
mod tests;
