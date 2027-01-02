// SPDX-License-Identifier: BUSL-1.1

//! Reversing one KV write of a key exactly, as a transaction rollback does.
//!
//! The reversal removes the version the write set and the ended version it
//! appended to history, and reinstalls the prior live version at the
//! ordinal that set it. It draws no ordinal and ends no version, so the key's
//! newest ordinal, its history, and every read at any cut answer as before
//! the write. Expiry and secondary and sorted indexes follow the live entry.

use super::KvEngine;
use super::reads::{KvEntryImage, KvKeyRef};
use crate::engine::kv::engine_helpers::{
    decode_document_value, expiry_key, extract_all_field_values_from_msgpack, table_key,
};
use crate::engine::kv::entry::NO_EXPIRY;
use crate::engine::kv::hash_table::LiveVersion;
use crate::engine::kv::{KvWriteRefusal, UnboundKvWrite};

impl KvEngine {
    /// Put `target` back to the state it held before one write. `prior` is
    /// the live version the key stored before the write
    /// ([`KvEngine::stored_image`]), `None` when it stored none. Writes of a
    /// key reverse newest first. A `prior` with no bound surrogate, or a
    /// colliding table identity, is refused and nothing changes.
    pub fn restore_key_version(
        &mut self,
        target: KvKeyRef<'_>,
        prior: Option<&KvEntryImage>,
    ) -> Result<(), KvWriteRefusal> {
        let KvKeyRef {
            database_id,
            tenant_id,
            collection,
            key,
        } = target;
        if let Some(prior) = prior {
            UnboundKvWrite::check(collection, prior.surrogate)?;
        }
        let tkey = table_key(database_id, tenant_id, collection);
        self.check_table_identity(tkey, database_id, tenant_id, collection)?;
        if prior.is_none() && !self.tables.contains_key(&tkey) {
            return Ok(());
        }
        self.register_table_identity(tkey, database_id, tenant_id, collection)?;
        let composite = expiry_key(database_id, tenant_id, collection, key);
        let current_meta = self.tables.get(&tkey).and_then(|t| t.get_entry_meta(key));
        if let Some(meta) = current_meta
            && meta.has_ttl
        {
            self.expiry.cancel(&composite, meta.expire_at_ms);
        }

        let table = self.table_for_write_or_create(tkey, database_id, tenant_id, collection)?;
        let removed = table.restore_version(
            key,
            prior.map(|p| LiveVersion {
                value: &p.value,
                expire_at_ms: p.expire_at_ms,
                surrogate: p.surrogate,
                sys_from: p.sys_from,
            }),
        );
        self.recharge_table(tkey);

        if let Some(prior) = prior
            && prior.expire_at_ms != NO_EXPIRY
        {
            // A truncate leaves its rows' wheel entries behind: the stale
            // one leaves first, so the key holds one entry.
            self.expiry.cancel(&composite, prior.expire_at_ms);
            self.expiry.insert(composite, prior.expire_at_ms);
        }

        if let Some(idx_set) = self.indexes.get_mut(&tkey)
            && !idx_set.is_empty()
        {
            if let Some(old) = &removed {
                let fields = extract_all_field_values_from_msgpack(old);
                let refs: Vec<(&str, &[u8])> = fields
                    .iter()
                    .map(|(k, v)| (k.as_str(), v.as_slice()))
                    .collect();
                idx_set.on_delete(key, &refs);
            }
            if let Some(prior) = prior {
                let fields = extract_all_field_values_from_msgpack(&prior.value);
                let refs: Vec<(&str, &[u8])> = fields
                    .iter()
                    .map(|(k, v)| (k.as_str(), v.as_slice()))
                    .collect();
                idx_set.on_put(key, &refs, None);
            }
        }
        if self.sorted_indexes.has_indexes(tkey) {
            if removed.is_some() {
                self.sorted_indexes.on_delete(tkey, key);
            }
            if let Some(prior) = prior {
                let document = decode_document_value(&prior.value);
                self.sorted_indexes
                    .on_put_value(tkey, key, document.as_ref());
            }
        }
        Ok(())
    }
}

#[cfg(test)]
#[path = "undo_tests.rs"]
mod tests;
