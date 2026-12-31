// SPDX-License-Identifier: BUSL-1.1

//! Row reads and collection purge.

use loro::LoroValue;

use super::core::{TenantCrdtEngine, loro_root};

impl TenantCrdtEngine {
    /// Read a single row's fields as a `LoroValue`, or `None` if absent.
    pub fn read_row(&self, collection: &str, row_id: &str) -> Option<LoroValue> {
        self.collections
            .get(collection)
            .and_then(|state| state.read_row(loro_root(collection), row_id))
    }

    /// Read a single row with its nested containers (a block list) resolved.
    pub fn read_row_deep(&self, collection: &str, row_id: &str) -> Option<LoroValue> {
        self.collections
            .get(collection)
            .and_then(|state| state.read_row_deep(loro_root(collection), row_id))
    }

    /// Check if a row exists in a collection's document store.
    pub fn row_exists(&self, collection: &str, row_id: &str) -> bool {
        self.collections
            .get(collection)
            .is_some_and(|state| state.row_exists(loro_root(collection), row_id))
    }

    /// The id of every row the collection's document holds.
    pub fn row_ids(&self, collection: &str) -> Vec<String> {
        self.collections
            .get(collection)
            .map_or_else(Vec::new, |state| state.row_ids(loro_root(collection)))
    }

    /// Snapshot of `collection`'s oplog version vector, if initialized.
    pub fn oplog_vv(&self, collection: &str) -> Option<loro::VersionVector> {
        self.collections
            .get(collection)
            .map(nodedb_crdt::state::CrdtState::oplog_vv)
    }

    /// Export compact Loro update bytes added to `collection` since `from_vv`.
    /// Returns an empty vector if the collection has no CRDT state or the export
    /// exceeds `max_bytes`.
    pub fn export_updates_from_bounded(
        &self,
        collection: &str,
        from_vv: Option<&loro::VersionVector>,
        max_bytes: usize,
    ) -> Vec<u8> {
        let Some(state) = self.collections.get(collection) else {
            return Vec::new();
        };
        let bytes = match from_vv {
            Some(vv) => state.export_updates_from(vv),
            None => state.export_snapshot(),
        };
        match bytes {
            Ok(b) if b.len() <= max_bytes => b,
            _ => Vec::new(),
        }
    }

    /// Number of entries in the dead-letter queue.
    pub fn dlq_len(&self) -> usize {
        self.validator.dlq().len()
    }

    /// Purge all CRDT state for a single collection.
    ///
    /// Four things happen:
    /// 1. The collection's Loro doc and its retained validation candidate
    ///    are dropped. A Loro doc keeps every value its rows ever held in its
    ///    op history, and a snapshot export carries that history, so a doc
    ///    with only its rows deleted still holds the purged data.
    /// 2. The collection's conflict-resolution policy is removed from
    ///    the policy registry.
    /// 3. The collection's installed constraints and their version fence
    ///    are cleared — otherwise a re-created collection of the same name
    ///    would be validated against the dropped collection's constraints,
    ///    and (because its constraint version restarts at 1) its fresh
    ///    constraint install would be rejected as stale by the fence.
    /// 4. Any dead-letter entries (rejected deltas) scoped to this
    ///    collection are dropped — otherwise a re-created collection
    ///    of the same name would inherit unrelated rejected deltas.
    ///
    /// Returns the number of CRDT rows removed. Idempotent.
    pub fn purge_collection(&mut self, collection: &str) -> crate::Result<usize> {
        let removed = self
            .collections
            .remove(collection)
            .map_or(0, |state| state.row_ids(loro_root(collection)).len());
        self.apply_candidates.remove(collection);
        self.validator.policies_mut().remove(collection);
        self.validator.clear_collection_constraints(collection);
        self.constraint_versions.remove(collection);
        let dlq_dropped = self
            .validator
            .dlq_mut()
            .purge_collection(self.tenant_id.as_u64(), collection);
        if dlq_dropped > 0 {
            tracing::debug!(
                tenant = self.tenant_id.as_u64(),
                collection,
                dlq_dropped,
                "crdt: dropped DLQ entries scoped to purged collection"
            );
        }
        Ok(removed)
    }
}

#[cfg(test)]
#[path = "rows_tests.rs"]
mod tests;
