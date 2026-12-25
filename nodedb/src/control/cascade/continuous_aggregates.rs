// SPDX-License-Identifier: BUSL-1.1

//! The continuous aggregates that read a collection.
//!
//! An aggregate keeps its definition and its folded values under the source
//! name. Left behind by a drop, it would serve the rows of the next collection
//! of that name to its own owner, so it blocks the drop.

use crate::control::catalog_entry::CatalogEntry;
use crate::control::catalog_overlay::{RowChange, resolve_rows};
use crate::control::security::catalog::SystemCatalog;
use crate::types::DatabaseId;

/// Names of the continuous aggregates whose source is `collection`, as the
/// statement sees them: the DDL its own block buffered counts.
pub fn find_continuous_aggregates_on(
    catalog: &SystemCatalog,
    database_id: DatabaseId,
    tenant_id: u64,
    collection: &str,
) -> crate::Result<Vec<String>> {
    let database = database_id.as_u64();
    let aggregates = resolve_rows(
        catalog.list_continuous_aggregates(database, tenant_id)?,
        |row| (row.database_id, row.tenant_id, row.name.clone()),
        |entry| match entry {
            CatalogEntry::PutContinuousAggregate(row) => Some(RowChange::Put((**row).clone())),
            CatalogEntry::DeleteContinuousAggregate {
                database_id,
                tenant_id,
                name,
                ..
            } => Some(RowChange::Delete((*database_id, *tenant_id, name.clone()))),
            _ => None,
        },
    );
    Ok(aggregates
        .into_iter()
        .filter(|row| {
            row.database_id == database && row.tenant_id == tenant_id && row.source == collection
        })
        .map(|row| row.name)
        .collect())
}
