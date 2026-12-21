// SPDX-License-Identifier: BUSL-1.1

//! Redaction policy persistence in the system catalog.
//!
//! `RedactionPolicy` (the runtime shape) carries `Vec<RedactionRule>`, and
//! `RedactionRule::mode` is a `RedactionMode` enum with a `Mask(String)`
//! payload — serde-only shapes that don't fit zerompk's `ToMessagePack`
//! derive. `StoredRedactionPolicy` flattens the rule list into a single
//! JSON string (via sonic_rs) so the whole record can be msgpack-encoded
//! by zerompk like every other catalog row.
//!
//! Conversions: [`StoredRedactionPolicy::from_runtime`] for serialization,
//! [`StoredRedactionPolicy::to_runtime`] for replay on apply / boot.

use redb::{ReadableDatabase, ReadableTable, TableDefinition};

use crate::control::security::redaction::{RedactionPolicy, RedactionRule};

use super::types::{SystemCatalog, catalog_err};

/// Table: `"{tenant_id}:{collection}:{for_role}"` → MessagePack
/// `StoredRedactionPolicy`.
pub(super) const REDACTION_POLICIES: TableDefinition<&str, &[u8]> =
    TableDefinition::new("_system.redaction_policies");

/// Catalog-shape redaction policy. `rules_json` is the sonic_rs-encoded
/// version of the runtime `Vec<RedactionRule>` so zerompk can derive the
/// encoder for the rest of the record.
#[derive(zerompk::ToMessagePack, zerompk::FromMessagePack, Debug, Clone)]
#[msgpack(map)]
pub struct StoredRedactionPolicy {
    pub tenant_id: u64,
    /// `db_qualified` collection — the storage/lookup key. Never shown to a
    /// user; see `display_collection`.
    pub collection: String,
    /// The collection name as the user wrote it, unqualified. Display-only.
    /// Never empty.
    pub display_collection: String,
    pub for_role: String,
    pub name: String,
    /// JSON-serialized `Vec<RedactionRule>`.
    pub rules_json: String,
}

impl StoredRedactionPolicy {
    pub fn from_runtime(p: &RedactionPolicy) -> crate::Result<Self> {
        let rules_json =
            sonic_rs::to_string(&p.rules).map_err(|e| catalog_err("ser redaction rules", e))?;
        Ok(Self {
            tenant_id: p.tenant_id,
            collection: p.collection.clone(),
            display_collection: p.display_collection.clone(),
            for_role: p.for_role.clone(),
            name: p.name.clone(),
            rules_json,
        })
    }

    pub fn to_runtime(&self) -> crate::Result<RedactionPolicy> {
        let rules: Vec<RedactionRule> = sonic_rs::from_str(&self.rules_json)
            .map_err(|e| catalog_err("deser redaction rules", e))?;
        // Every writer stores the display name, so an empty one marks a
        // malformed row.
        if self.display_collection.is_empty() {
            return Err(catalog_err(
                "deser redaction",
                format!(
                    "policy '{}' on '{}' has an empty display_collection",
                    self.name, self.collection
                ),
            ));
        }
        Ok(RedactionPolicy {
            name: self.name.clone(),
            tenant_id: self.tenant_id,
            collection: self.collection.clone(),
            display_collection: self.display_collection.clone(),
            for_role: self.for_role.clone(),
            rules,
        })
    }

    fn redb_key(&self) -> String {
        redaction_key(self.tenant_id, &self.collection, &self.for_role)
    }
}

fn redaction_key(tenant_id: u64, collection: &str, for_role: &str) -> String {
    format!("{tenant_id}:{collection}:{for_role}")
}

impl SystemCatalog {
    /// Insert or overwrite a redaction policy record.
    pub fn put_redaction_policy(&self, stored: &StoredRedactionPolicy) -> crate::Result<()> {
        let key = stored.redb_key();
        let bytes = zerompk::to_msgpack_vec(stored).map_err(|e| catalog_err("ser redaction", e))?;
        let write_txn = self
            .db
            .begin_write()
            .map_err(|e| catalog_err("write txn", e))?;
        {
            let mut table = write_txn
                .open_table(REDACTION_POLICIES)
                .map_err(|e| catalog_err("open redaction_policies", e))?;
            table
                .insert(key.as_str(), bytes.as_slice())
                .map_err(|e| catalog_err("insert redaction", e))?;
        }
        write_txn
            .commit()
            .map_err(|e| catalog_err("commit redaction", e))
    }

    /// Delete a redaction policy. Returns `true` if a row was removed.
    pub fn delete_redaction_policy(
        &self,
        tenant_id: u64,
        collection: &str,
        for_role: &str,
    ) -> crate::Result<bool> {
        let key = redaction_key(tenant_id, collection, for_role);
        let write_txn = self
            .db
            .begin_write()
            .map_err(|e| catalog_err("write txn", e))?;
        let existed;
        {
            let mut table = write_txn
                .open_table(REDACTION_POLICIES)
                .map_err(|e| catalog_err("open redaction_policies", e))?;
            existed = table
                .remove(key.as_str())
                .map_err(|e| catalog_err("remove redaction", e))?
                .is_some();
        }
        write_txn
            .commit()
            .map_err(|e| catalog_err("commit redaction", e))?;
        Ok(existed)
    }

    /// Read a single redaction policy by full key.
    pub fn get_redaction_policy(
        &self,
        tenant_id: u64,
        collection: &str,
        for_role: &str,
    ) -> crate::Result<Option<StoredRedactionPolicy>> {
        let key = redaction_key(tenant_id, collection, for_role);
        let read_txn = self
            .db
            .begin_read()
            .map_err(|e| catalog_err("read txn", e))?;
        let table = read_txn
            .open_table(REDACTION_POLICIES)
            .map_err(|e| catalog_err("open redaction_policies", e))?;
        match table.get(key.as_str()) {
            Ok(Some(value)) => {
                let s: StoredRedactionPolicy = zerompk::from_msgpack(value.value())
                    .map_err(|e| catalog_err("deser redaction", e))?;
                Ok(Some(s))
            }
            Ok(None) => Ok(None),
            Err(e) => Err(catalog_err("get redaction", e)),
        }
    }

    /// Every redaction policy attached to one collection of one tenant.
    ///
    /// `collection` is the database-qualified name the key carries. The scan
    /// is bounded to that collection's key prefix.
    pub fn list_redaction_policies_for_collection(
        &self,
        tenant_id: u64,
        collection: &str,
    ) -> crate::Result<Vec<StoredRedactionPolicy>> {
        let prefix = format!("{tenant_id}:{collection}:");
        let read_txn = self
            .db
            .begin_read()
            .map_err(|e| catalog_err("read txn", e))?;
        let table = read_txn
            .open_table(REDACTION_POLICIES)
            .map_err(|e| catalog_err("open redaction_policies", e))?;
        let mut out = Vec::new();
        for entry in table
            .range(prefix.as_str()..)
            .map_err(|e| catalog_err("range redaction_policies", e))?
        {
            let (key, value) = entry.map_err(|e| catalog_err("read redaction", e))?;
            if !key.value().starts_with(prefix.as_str()) {
                break;
            }
            let s: StoredRedactionPolicy = zerompk::from_msgpack(value.value())
                .map_err(|e| catalog_err("deser redaction", e))?;
            out.push(s);
        }
        Ok(out)
    }

    /// Load every redaction policy across every tenant. Used by boot replay.
    pub fn load_all_redaction_policies(&self) -> crate::Result<Vec<StoredRedactionPolicy>> {
        let read_txn = self
            .db
            .begin_read()
            .map_err(|e| catalog_err("read txn", e))?;
        let table = read_txn
            .open_table(REDACTION_POLICIES)
            .map_err(|e| catalog_err("open redaction_policies", e))?;
        let mut out = Vec::new();
        for entry in table
            .range(..)
            .map_err(|e| catalog_err("range redaction_policies", e))?
        {
            let (_, value) = entry.map_err(|e| catalog_err("read redaction", e))?;
            let s: StoredRedactionPolicy = zerompk::from_msgpack(value.value())
                .map_err(|e| catalog_err("deser redaction", e))?;
            out.push(s);
        }
        Ok(out)
    }
}

#[cfg(test)]
#[path = "redaction_tests.rs"]
mod tests;
