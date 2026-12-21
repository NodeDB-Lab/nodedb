// SPDX-License-Identifier: BUSL-1.1

//! Checkpoint export / restore for sorted indexes.
//!
//! A sorted index registration has no durable home outside the WAL: its only
//! record is the `kv_register_sorted_index` WAL record, which a checkpoint's
//! replay floor gates out of a WAL that truncation then deletes. So a checkpoint
//! that publishes rows must publish the registrations with them, in the same
//! generation, or a restart silently comes back with the rows and no index.
//!
//! Content is exported as raw `(sort_key, primary_key)` pairs rather than
//! rebuilt from the restored rows. Reinstalling the exported keys verbatim
//! reproduces the tree that was live, with no second pass over the rows.

use super::super::engine_helpers::table_key;
use super::index::SortedIndex;
use super::manager::{SortedIndexDef, SortedIndexManager, index_key};
use super::tree::OrderStatTree;

/// One sorted index as a checkpoint sees it: its definition plus its full tree
/// content in sort order.
pub struct SortedIndexSnapshot<'a> {
    /// The registration to reinstate.
    pub def: &'a SortedIndexDef,
    /// Every `(sort_key, primary_key)` pair in the tree.
    pub entries: Vec<(Vec<u8>, Vec<u8>)>,
}

impl SortedIndexManager {
    /// Every sorted index registered on `table_key`, with its content.
    ///
    /// Skips index keys with no live index — unreachable while `register` and
    /// `drop` maintain both maps together, and an entry naming an index that is
    /// not there carries nothing to export.
    pub fn export_for_table(&self, table_key: u64) -> Vec<SortedIndexSnapshot<'_>> {
        let Some(idx_keys) = self.collection_indexes.get(&table_key) else {
            return Vec::new();
        };
        idx_keys
            .iter()
            .filter_map(|idx_key| {
                let idx = self.indexes.get(idx_key)?;
                let mut entries = Vec::with_capacity(idx.tree.count() as usize);
                idx.tree.for_each_in_order(|sort_key, primary_key| {
                    entries.push((sort_key.to_vec(), primary_key.to_vec()));
                    true
                });
                Some(SortedIndexSnapshot {
                    def: &idx.def,
                    entries,
                })
            })
            .collect()
    }

    /// Reinstate a registration and its exported content verbatim.
    ///
    /// The checkpoint-restore counterpart of [`SortedIndexManager::register`],
    /// which differs only in where the tree comes from: `register` derives it by
    /// backfilling from the collection's rows, this one installs the exact pairs
    /// the checkpoint captured.
    ///
    /// Restoring over an existing registration REPLACES it, on the same terms
    /// and for the same reasons as `register` — a checkpoint load that lands on
    /// a manager already holding the name (a later generation over an earlier
    /// one) reinstates the generation being loaded, and leaves exactly one
    /// binding behind.
    pub fn restore(
        &mut self,
        database_id: u64,
        tenant_id: u64,
        def: SortedIndexDef,
        entries: &[(Vec<u8>, Vec<u8>)],
    ) {
        self.drop(database_id, tenant_id, &def.name);

        let idx_key = index_key(database_id, tenant_id, &def.name);
        let tbl_key = table_key(database_id, tenant_id, &def.collection);

        let mut tree = OrderStatTree::new();
        for (sort_key, primary_key) in entries {
            tree.insert(sort_key.clone(), primary_key.clone());
        }

        self.collection_indexes
            .entry(tbl_key)
            .or_default()
            .insert(idx_key.clone());
        self.indexes.insert(idx_key, SortedIndex { def, tree });
    }
}

#[cfg(test)]
#[path = "checkpoint_tests.rs"]
mod tests;
