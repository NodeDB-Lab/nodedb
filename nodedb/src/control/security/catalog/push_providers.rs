// SPDX-License-Identifier: BUSL-1.1

//! Push provider configuration rows in the system catalog.
//!
//! `_system.push_providers` keys on `"{database_id}:{tenant_id}:{provider}"`
//! and holds one MessagePack `EncryptedFcmProvider` per row. Private keys are
//! sealed before proposal, so the table never holds plaintext secrets.

use nodedb_types::DatabaseId;
use redb::{ReadableDatabase, ReadableTable, TableDefinition};

use super::types::{SystemCatalog, catalog_err};
use crate::event::push::{EncryptedFcmProvider, PushProviderKey};

/// Table: `"{database_id}:{tenant_id}:{provider}"` -> MessagePack `EncryptedFcmProvider`.
pub(super) const PUSH_PROVIDERS: TableDefinition<&str, &[u8]> =
    TableDefinition::new("_system.push_providers");

fn row_key(database_id: DatabaseId, tenant_id: u64, provider: &str) -> String {
    PushProviderKey {
        database_id,
        tenant_id,
        provider: provider.to_string(),
    }
    .catalog_key()
}

impl SystemCatalog {
    /// Store `provider`, replacing any existing row for the same key.
    pub fn put_push_provider(&self, provider: &EncryptedFcmProvider) -> crate::Result<()> {
        let key = provider.key().catalog_key();
        let bytes = zerompk::to_msgpack_vec(provider)
            .map_err(|e| catalog_err("serialize push provider", e))?;
        let txn = self
            .db
            .begin_write()
            .map_err(|e| catalog_err("push provider write txn", e))?;
        {
            let mut table = txn
                .open_table(PUSH_PROVIDERS)
                .map_err(|e| catalog_err("open push_providers", e))?;
            table
                .insert(key.as_str(), bytes.as_slice())
                .map_err(|e| catalog_err("insert push provider", e))?;
        }
        txn.commit()
            .map_err(|e| catalog_err("push provider commit", e))
    }

    /// Remove a push provider row. Returns whether it existed.
    pub fn delete_push_provider(
        &self,
        database_id: DatabaseId,
        tenant_id: u64,
        provider: &str,
    ) -> crate::Result<bool> {
        let key = row_key(database_id, tenant_id, provider);
        let txn = self
            .db
            .begin_write()
            .map_err(|e| catalog_err("push provider write txn", e))?;
        let removed = {
            let mut table = txn
                .open_table(PUSH_PROVIDERS)
                .map_err(|e| catalog_err("open push_providers", e))?;
            table
                .remove(key.as_str())
                .map_err(|e| catalog_err("remove push provider", e))?
                .is_some()
        };
        txn.commit()
            .map_err(|e| catalog_err("push provider commit", e))?;
        Ok(removed)
    }

    /// Fetch a single push provider row.
    pub fn get_push_provider(
        &self,
        database_id: DatabaseId,
        tenant_id: u64,
        provider: &str,
    ) -> crate::Result<Option<EncryptedFcmProvider>> {
        let key = row_key(database_id, tenant_id, provider);
        let txn = self
            .db
            .begin_read()
            .map_err(|e| catalog_err("push provider read txn", e))?;
        let table = txn
            .open_table(PUSH_PROVIDERS)
            .map_err(|e| catalog_err("open push_providers", e))?;
        let Some(row) = table
            .get(key.as_str())
            .map_err(|e| catalog_err("read push provider", e))?
        else {
            return Ok(None);
        };
        zerompk::from_msgpack(row.value())
            .map(Some)
            .map_err(|e| catalog_err("decode push provider", e))
    }

    /// List every push provider row for `(database_id, tenant_id)`.
    pub fn list_push_providers(
        &self,
        database_id: DatabaseId,
        tenant_id: u64,
    ) -> crate::Result<Vec<EncryptedFcmProvider>> {
        let prefix = format!("{}:{}:", database_id.as_u64(), tenant_id);
        let txn = self
            .db
            .begin_read()
            .map_err(|e| catalog_err("push provider read txn", e))?;
        let table = txn
            .open_table(PUSH_PROVIDERS)
            .map_err(|e| catalog_err("open push_providers", e))?;
        let mut out = Vec::new();
        for row in table
            .range(prefix.as_str()..)
            .map_err(|e| catalog_err("range push_providers", e))?
        {
            let (key, value) = row.map_err(|e| catalog_err("read push provider", e))?;
            if !key.value().starts_with(&prefix) {
                break;
            }
            let item: EncryptedFcmProvider = zerompk::from_msgpack(value.value())
                .map_err(|e| catalog_err("decode push provider", e))?;
            out.push(item);
        }
        Ok(out)
    }

    /// Load every push provider row across all databases and tenants.
    pub fn list_all_push_providers(&self) -> crate::Result<Vec<EncryptedFcmProvider>> {
        let txn = self
            .db
            .begin_read()
            .map_err(|e| catalog_err("push provider read txn", e))?;
        let table = txn
            .open_table(PUSH_PROVIDERS)
            .map_err(|e| catalog_err("open push_providers", e))?;
        let mut out = Vec::new();
        for row in table
            .iter()
            .map_err(|e| catalog_err("iter push_providers", e))?
        {
            let (_, value) = row.map_err(|e| catalog_err("read push provider", e))?;
            let item: EncryptedFcmProvider = zerompk::from_msgpack(value.value())
                .map_err(|e| catalog_err("decode push provider", e))?;
            out.push(item);
        }
        Ok(out)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn row(db: u64, tenant_id: u64, provider: &str) -> EncryptedFcmProvider {
        EncryptedFcmProvider {
            database_id: DatabaseId::new(db),
            tenant_id,
            provider: provider.into(),
            project_id: "demo-project".into(),
            client_email: "fcm@demo.iam.gserviceaccount.com".into(),
            private_key_id: "kid-1".into(),
            sealed_private_key_pem: vec![1, 2, 3, 4],
            updated_at_ms: 100,
        }
    }

    #[test]
    fn push_provider_rows_round_trip() {
        let dir = tempfile::tempdir().expect("tempdir");
        let catalog = SystemCatalog::open(&dir.path().join("system.redb")).expect("catalog");
        catalog.put_push_provider(&row(1, 10, "fcm")).expect("put");
        catalog.put_push_provider(&row(2, 10, "fcm")).expect("put");
        assert_eq!(
            catalog
                .get_push_provider(DatabaseId::new(1), 10, "fcm")
                .expect("get"),
            Some(row(1, 10, "fcm"))
        );
        assert_eq!(
            catalog
                .list_push_providers(DatabaseId::new(1), 10)
                .expect("list")
                .len(),
            1
        );
        assert_eq!(
            catalog.list_all_push_providers().expect("list all").len(),
            2
        );
        assert!(
            catalog
                .delete_push_provider(DatabaseId::new(1), 10, "fcm")
                .expect("delete")
        );
        assert!(
            !catalog
                .delete_push_provider(DatabaseId::new(1), 10, "fcm")
                .expect("delete again")
        );
        assert_eq!(
            catalog
                .get_push_provider(DatabaseId::new(1), 10, "fcm")
                .expect("get"),
            None
        );
    }
}
