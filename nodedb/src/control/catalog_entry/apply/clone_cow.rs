// SPDX-License-Identifier: BUSL-1.1

//! Apply clone copy-on-write catalog entries.
//!
//! Each row is keyed by the clone collection's database-qualified name. A
//! row is written only while that collection is still a clone: once it is
//! materialized, purged, or dropped, the rows it had are gone and a replay of
//! an older entry writes nothing. Every write is an upsert, so a re-delivery
//! leaves the same state.

use nodedb_types::DatabaseId;

use crate::control::planner::sql_plan_convert::convert::db_qualified;
use crate::control::security::catalog::SystemCatalog;

/// The clone collection a copy-on-write entry names.
#[derive(Debug, Clone, Copy)]
pub struct CloneTarget<'a> {
    pub database_id: u64,
    pub tenant_id: u64,
    pub collection: &'a str,
}

impl CloneTarget<'_> {
    /// The database-qualified key the copy-on-write tables use, or `None`
    /// when the collection is no longer a clone.
    fn live_key(&self, catalog: &SystemCatalog) -> crate::Result<Option<String>> {
        let database_id = DatabaseId::new(self.database_id);
        let is_clone = catalog
            .get_collection(database_id, self.tenant_id, self.collection)?
            .is_some_and(|coll| coll.cloned_from.is_some());
        Ok(is_clone.then(|| db_qualified(database_id, self.collection)))
    }
}

/// Apply `PutCloneCopyup`.
pub fn put_copyup(
    target: CloneTarget<'_>,
    source_surrogate: u32,
    target_surrogate: u32,
    catalog: &SystemCatalog,
) -> crate::Result<()> {
    if let Some(key) = target.live_key(catalog)? {
        catalog.put_clone_copyup(&key, source_surrogate, target_surrogate)?;
    }
    Ok(())
}

/// Apply `PutCloneTombstone`.
pub fn put_tombstone(
    target: CloneTarget<'_>,
    source_surrogate: u32,
    catalog: &SystemCatalog,
) -> crate::Result<()> {
    if let Some(key) = target.live_key(catalog)? {
        catalog.put_clone_tombstone(&key, source_surrogate)?;
    }
    Ok(())
}

/// Apply `PutKvCloneTombstone`.
pub fn put_kv_tombstone(
    target: CloneTarget<'_>,
    kv_key: &str,
    catalog: &SystemCatalog,
) -> crate::Result<()> {
    if let Some(key) = target.live_key(catalog)? {
        catalog.put_kv_clone_tombstone(&key, kv_key)?;
    }
    Ok(())
}

#[cfg(test)]
#[path = "clone_cow_tests.rs"]
mod tests;
