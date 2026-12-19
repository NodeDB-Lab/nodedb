// SPDX-License-Identifier: BUSL-1.1

//! Database-name uniqueness over a batch of catalog entries, in order.
//!
//! A transaction buffers its DDL and applies it at COMMIT. Two statements of
//! the batch, or a statement and a database committed meanwhile, can claim
//! one database name. The applier refuses the later claim without a side
//! effect, so the COMMIT would report success while the database is missing.
//! This check replays the batch's database entries over the committed
//! catalog, in order, and refuses the whole batch before anything is written.

use std::collections::HashMap;

use crate::control::security::catalog::SystemCatalog;
use crate::types::DatabaseId;

use super::entry::CatalogEntry;

/// Refuse the batch when a database entry takes a name another database
/// holds, counting the renames, creations and drops earlier in the batch.
pub fn check_batch<'a>(
    entries: impl IntoIterator<Item = &'a CatalogEntry>,
    catalog: &SystemCatalog,
) -> crate::Result<()> {
    // `None` marks a name an earlier entry of the batch released.
    let mut names: HashMap<String, Option<DatabaseId>> = HashMap::new();
    for entry in entries {
        let descriptor = match entry {
            CatalogEntry::DeleteDatabase { db_id } => {
                release_names(&mut names, DatabaseId::new(*db_id), catalog)?;
                continue;
            }
            CatalogEntry::PutDatabase(descriptor) => descriptor.as_ref(),
            CatalogEntry::CloneDatabase {
                target_descriptor, ..
            } => target_descriptor.as_ref(),
            _ => continue,
        };
        let holder = match names.get(&descriptor.name) {
            Some(holder) => *holder,
            None => catalog.get_database_id_by_name(&descriptor.name)?,
        };
        if holder.is_some_and(|id| id != descriptor.id) {
            return Err(crate::Error::BadRequest {
                detail: format!("database '{}' already exists", descriptor.name),
            });
        }
        // The database moves to its new name. It leaves every name it holds at
        // this point of the batch, a committed one and one an earlier entry
        // gave it, as a drop does.
        release_names(&mut names, descriptor.id, catalog)?;
        names.insert(descriptor.name.clone(), Some(descriptor.id));
    }
    Ok(())
}

/// Free every name database `id` holds at this point of the batch.
fn release_names(
    names: &mut HashMap<String, Option<DatabaseId>>,
    id: DatabaseId,
    catalog: &SystemCatalog,
) -> crate::Result<()> {
    for holder in names.values_mut().filter(|holder| **holder == Some(id)) {
        *holder = None;
    }
    // A committed name an earlier entry already moved or released stays as
    // that entry left it.
    if let Some(current) = catalog.get_database(id)? {
        names.entry(current.name).or_insert(None);
    }
    Ok(())
}
