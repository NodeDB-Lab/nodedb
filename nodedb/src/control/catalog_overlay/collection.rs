// SPDX-License-Identifier: BUSL-1.1

//! Uncommitted-DDL overlay for collections.
//!
//! DDL inside an explicit transaction is buffered per connection and lands in
//! the catalog only at COMMIT. Without an overlay every later statement in that
//! same transaction resolves names against the committed catalog and misses its
//! own `CREATE`. [`resolve_collection`] replays the connection's buffered
//! entries over a committed catalog read, so the transaction sees its own DDL
//! in statement order while every other session still sees only committed
//! state.
//!
//! The overlay is derived from the buffer, never a second copy of it: ROLLBACK
//! discards the buffer and the overlay vanishes with it, and COMMIT takes the
//! buffer before flushing, so the flush itself reads the committed catalog.

use nodedb_types::DatabaseId;

use crate::control::catalog_entry::CatalogEntry;
use crate::control::security::catalog::StoredCollection;
use crate::control::server::shared::session::ddl_buffer;

/// True when `entry` mutates the collection `(database_id, tenant_id, name)`.
/// Names are compared exactly — the DDL layer has already normalized them, and
/// a near-match must miss rather than shadow an unrelated collection.
fn targets(entry: &CatalogEntry, database_id: DatabaseId, tenant_id: u64, name: &str) -> bool {
    match entry {
        CatalogEntry::PutCollection(stored) | CatalogEntry::PutCollectionIfAbsent(stored) => {
            stored.database_id == database_id
                && stored.tenant_id == tenant_id
                && stored.name == name
        }
        CatalogEntry::DeactivateCollection {
            database_id: entry_db,
            tenant_id: entry_tenant,
            name: entry_name,
            ..
        }
        | CatalogEntry::PurgeCollection {
            database_id: entry_db,
            tenant_id: entry_tenant,
            name: entry_name,
            ..
        } => *entry_db == database_id.as_u64() && *entry_tenant == tenant_id && entry_name == name,
        _ => false,
    }
}

/// Replay one buffered entry over the state resolved so far.
fn step(current: Option<StoredCollection>, entry: &CatalogEntry) -> Option<StoredCollection> {
    match entry {
        CatalogEntry::PutCollection(stored) => Some((**stored).clone()),
        CatalogEntry::PutCollectionIfAbsent(stored) => {
            Some(current.unwrap_or_else(|| (**stored).clone()))
        }
        CatalogEntry::DeactivateCollection {
            descriptor_version,
            modification_hlc,
            ..
        } => current.map(|mut stored| {
            stored.is_active = false;
            // Mirror the committed apply, or a transaction reads back ordering
            // metadata its own COMMIT will not produce. Version `0` is the
            // pre-stamping sentinel — buffered entries are stamped at flush,
            // so in-transaction the row keeps what it already had.
            if *descriptor_version != 0 {
                stored.descriptor_version = *descriptor_version;
                stored.modification_hlc = *modification_hlc;
            }
            stored
        }),
        CatalogEntry::PurgeCollection { .. } => None,
        _ => current,
    }
}

/// Resolve one collection through this connection's uncommitted DDL.
///
/// `committed` is what the catalog itself holds; it is returned unchanged
/// outside a transaction and outside any connection scope.
pub fn resolve_collection(
    database_id: DatabaseId,
    tenant_id: u64,
    name: &str,
    committed: Option<StoredCollection>,
) -> Option<StoredCollection> {
    super::core::resolve(
        committed,
        |entry| targets(entry, database_id, tenant_id, name),
        step,
    )
}

/// Merge this connection's uncommitted DDL into a committed tenant listing.
///
/// A buffered create appends, a buffered ALTER replaces in place, a buffered
/// soft-drop flips `is_active`, and a buffered purge removes the row.
pub fn resolve_tenant_collections(
    database_id: DatabaseId,
    tenant_id: u64,
    committed: Vec<StoredCollection>,
) -> Vec<StoredCollection> {
    let overlaid = ddl_buffer::with_buffered(|buffered| {
        let mut rows = committed.clone();
        for item in buffered {
            merge_row(&mut rows, database_id, tenant_id, &item.entry);
        }
        rows
    });
    overlaid.unwrap_or(committed)
}

/// Apply one buffered entry to a tenant listing.
fn merge_row(
    rows: &mut Vec<StoredCollection>,
    database_id: DatabaseId,
    tenant_id: u64,
    entry: &CatalogEntry,
) {
    let Some(name) = collection_name(entry) else {
        return;
    };
    if !targets(entry, database_id, tenant_id, name) {
        return;
    }
    match rows.iter().position(|row| row.name == name) {
        // Replaced in place so a buffered ALTER keeps the listing's order.
        Some(index) => match step(Some(rows[index].clone()), entry) {
            Some(resolved) => rows[index] = resolved,
            None => {
                rows.remove(index);
            }
        },
        None => {
            if let Some(resolved) = step(None, entry) {
                rows.push(resolved);
            }
        }
    }
}

/// The collection name a buffered entry mutates, when it mutates one.
fn collection_name(entry: &CatalogEntry) -> Option<&str> {
    match entry {
        CatalogEntry::PutCollection(stored) | CatalogEntry::PutCollectionIfAbsent(stored) => {
            Some(stored.name.as_str())
        }
        CatalogEntry::DeactivateCollection { name, .. }
        | CatalogEntry::PurgeCollection { name, .. } => Some(name.as_str()),
        _ => None,
    }
}

#[cfg(test)]
#[path = "collection_tests.rs"]
mod tests;
