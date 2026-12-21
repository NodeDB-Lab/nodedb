// SPDX-License-Identifier: BUSL-1.1

//! The newest system-time ordinal a KV collection holds: the start of a
//! live row or the end of an ended version, deletes included.

use nodedb_types::DatabaseId;

use super::KvEngine;
use crate::engine::kv::engine_helpers::table_key;

/// The newest ordinal one KV collection holds.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct KvCollectionNewest {
    pub database_id: DatabaseId,
    pub tenant_id: u64,
    /// The collection name as the table was created with it.
    pub collection: String,
    pub newest: i64,
}

impl KvEngine {
    /// The newest ordinal any version or delete of `collection` names.
    /// `None` when the collection holds neither.
    pub fn collection_newest_ordinal(
        &self,
        database_id: u64,
        tenant_id: u64,
        collection: &str,
    ) -> Option<i64> {
        let tkey = table_key(database_id, tenant_id, collection);
        if !self.table_identity_matches(tkey, database_id, tenant_id, collection) {
            return None;
        }
        self.tables.get(&tkey)?.max_ordinal()
    }

    /// The newest ordinal of every collection that holds a version.
    pub fn newest_ordinal_by_collection(&self) -> Vec<KvCollectionNewest> {
        self.live_collections()
            .filter_map(|coll| {
                Some(KvCollectionNewest {
                    database_id: coll.database_id,
                    tenant_id: coll.tenant_id,
                    collection: coll.collection.to_string(),
                    newest: coll.table?.max_ordinal()?,
                })
            })
            .collect()
    }
}

#[cfg(test)]
#[path = "newest_tests.rs"]
mod tests;
