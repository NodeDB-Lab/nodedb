// SPDX-License-Identifier: BUSL-1.1

//! Reinstating a KV row's versions exactly as a checkpoint recorded them.

use super::history_merge::KvHistoryOverlap;
use super::write_scope::KvWriteScope;
use super::{KvEngine, KvIdentityConflict};
use crate::engine::kv::engine_helpers::table_key;
use crate::engine::kv::hash_table::KvSnapshotTable;
use crate::engine::kv::history::HistoryVersion;
use crate::engine::kv::{KvPutParams, KvWriteRefusal};

/// Refusal of [`KvEngine::restore_key_history`].
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum KvRestoreHistoryError {
    #[error(transparent)]
    Overlap(#[from] KvHistoryOverlap),
    #[error(transparent)]
    IdentityConflict(#[from] KvIdentityConflict),
}

impl KvEngine {
    /// The tenant-snapshot form of `collection`'s table: every live row at
    /// its ordinal and every ended version. `None` when no table exists.
    pub fn export_snapshot(
        &self,
        database_id: u64,
        tenant_id: u64,
        collection: &str,
    ) -> Option<KvSnapshotTable> {
        let tkey = table_key(database_id, tenant_id, collection);
        if !self.table_identity_matches(tkey, database_id, tenant_id, collection) {
            return None;
        }
        self.tables.get(&tkey).map(|table| table.export_snapshot())
    }

    /// Install a live row whose value was set at ordinal `sys_from`, with
    /// the absolute expiry `expire_at_ms`, through the write path so expiry
    /// and indexes stay maintained. The ordinal folds into the clock.
    ///
    /// A key that holds a version or a delete above `sys_from` keeps its
    /// current state: the row installs as an ended version, from `sys_from`
    /// to the next stored version or delete, and the version before it ends
    /// at `sys_from`.
    pub fn restore_live_row(
        &mut self,
        params: KvPutParams<'_>,
        expire_at_ms: u64,
        sys_from: i64,
    ) -> Result<(), KvWriteRefusal> {
        // Both branches install the row, so both size and identity are checked
        // before observing the ordinal or writing.
        KvWriteRefusal::check(
            params.collection,
            params.key,
            params.value,
            params.surrogate,
        )?;
        let tkey = table_key(params.database_id, params.tenant_id, params.collection);
        self.register_table_identity(
            tkey,
            params.database_id,
            params.tenant_id,
            params.collection,
        )?;
        self.observe_ordinal(sys_from);
        let next = self
            .tables
            .get(&tkey)
            .and_then(|table| table.next_version_above(params.key, sys_from));
        if let Some(sys_to) = next {
            self.table_for_write_or_create(
                tkey,
                params.database_id,
                params.tenant_id,
                params.collection,
            )?
            .splice_history(
                params.key,
                HistoryVersion {
                    sys_from,
                    sys_to,
                    value: params.value.to_vec(),
                    expire_at_ms,
                    surrogate: params.surrogate,
                },
            );
            self.recharge_table(tkey);
            return Ok(());
        }
        // The recorded ordinal stamps the row whatever scope is open.
        let prior = self.write_scope;
        self.write_scope = KvWriteScope::Fixed(sys_from);
        self.observe_ordinal(sys_from);
        let written = self.put_with_absolute_expiry(params, expire_at_ms);
        self.write_scope = prior;
        written.map(|_| ())
    }

    /// Install the ended versions of `key` a checkpoint or a restore
    /// recorded, by the merge rule of [`KvEngine::merge_key_history`]: a
    /// version the key already stores installs once, and an overlap or
    /// table-key conflict refuses the whole set with nothing written. The
    /// collection's table is created when it holds no live row. Every
    /// installed ordinal folds into the clock.
    pub fn restore_key_history(
        &mut self,
        database_id: u64,
        tenant_id: u64,
        collection: &str,
        key: &[u8],
        versions: Vec<HistoryVersion>,
    ) -> Result<(), KvRestoreHistoryError> {
        let tkey = table_key(database_id, tenant_id, collection);
        self.check_table_identity(tkey, database_id, tenant_id, collection)?;
        let versions = self.merge_key_history(database_id, tenant_id, collection, key, versions)?;
        let Some(newest) = versions.iter().map(|v| v.sys_to).max() else {
            return Ok(());
        };
        self.observe_ordinal(newest);
        let table = self.table_for_write_or_create(tkey, database_id, tenant_id, collection)?;
        table.restore_history(key, versions);
        self.recharge_table(tkey);
        Ok(())
    }

    /// Every ended version of `key`, oldest first. Empty when the table or
    /// the key holds none.
    pub fn key_history(
        &self,
        database_id: u64,
        tenant_id: u64,
        collection: &str,
        key: &[u8],
    ) -> Vec<HistoryVersion> {
        let tkey = table_key(database_id, tenant_id, collection);
        if !self.table_identity_matches(tkey, database_id, tenant_id, collection) {
            return Vec::new();
        }
        self.tables
            .get(&tkey)
            .map(|table| table.history().versions_of(key).to_vec())
            .unwrap_or_default()
    }

    /// The newest ordinal a version or a delete of `key` names. `None` when
    /// the table or the key holds neither.
    pub fn key_newest_ordinal(
        &self,
        database_id: u64,
        tenant_id: u64,
        collection: &str,
        key: &[u8],
    ) -> Option<i64> {
        let tkey = table_key(database_id, tenant_id, collection);
        if !self.table_identity_matches(tkey, database_id, tenant_id, collection) {
            return None;
        }
        self.tables.get(&tkey)?.newest_ordinal_of(key)
    }

    /// End the live row of `key` at ordinal `sys_to`, as a delete stamped
    /// there. The ordinal folds into the clock. Returns whether a live row
    /// ended.
    pub fn end_live_row_at(
        &mut self,
        database_id: u64,
        tenant_id: u64,
        collection: &str,
        key: &[u8],
        sys_to: i64,
    ) -> bool {
        let tkey = table_key(database_id, tenant_id, collection);
        if !self.table_identity_matches(tkey, database_id, tenant_id, collection) {
            return false;
        }
        // The given ordinal stamps the delete whatever scope is open.
        let prior = self.write_scope;
        self.write_scope = KvWriteScope::Fixed(sys_to);
        self.observe_ordinal(sys_to);
        let ended = self.delete(database_id, tenant_id, collection, &[key.to_vec()], 0);
        self.write_scope = prior;
        ended > 0
    }

    /// Make `versions` the whole ended history of `key`, as a rollback puts
    /// back the history a restore found.
    pub fn replace_key_history(
        &mut self,
        database_id: u64,
        tenant_id: u64,
        collection: &str,
        key: &[u8],
        versions: Vec<HistoryVersion>,
    ) -> Result<(), KvIdentityConflict> {
        let tkey = table_key(database_id, tenant_id, collection);
        self.check_table_identity(tkey, database_id, tenant_id, collection)?;
        if versions.is_empty() && !self.tables.contains_key(&tkey) {
            return Ok(());
        }
        self.table_for_write_or_create(tkey, database_id, tenant_id, collection)?
            .replace_history(key, versions);
        self.recharge_table(tkey);
        Ok(())
    }
}

#[cfg(test)]
#[path = "versioned_restore_tests.rs"]
mod tests;
