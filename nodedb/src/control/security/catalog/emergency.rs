// SPDX-License-Identifier: BUSL-1.1

//! The persisted emergency lockdown, one row in `_system.metadata`.
//!
//! The row travels in the replicated catalog image, so a node that joins
//! late or restarts reads the same lockdown the other nodes hold.

use redb::{ReadableDatabase, ReadableTable};

use super::types::{METADATA, SystemCatalog, catalog_err};

const LOCKDOWN_KEY: &str = "emergency_lockdown";

/// A lockdown that survives a restart.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct StoredEmergencyLockdown {
    /// The reason the superuser gave.
    pub reason: String,
    /// The superuser who started the lockdown.
    pub set_by: String,
    /// Wall-clock milliseconds at the leader when it proposed the lockdown.
    pub set_at_ms: u64,
}

impl SystemCatalog {
    /// Write the persisted lockdown row.
    pub fn put_emergency_lockdown(&self, record: &StoredEmergencyLockdown) -> crate::Result<()> {
        let bytes = sonic_rs::to_vec(record).map_err(|e| crate::Error::Internal {
            detail: format!("encode emergency lockdown row: {e}"),
        })?;
        let write_txn = self
            .db
            .begin_write()
            .map_err(|e| catalog_err("write txn", e))?;
        {
            let mut table = write_txn
                .open_table(METADATA)
                .map_err(|e| catalog_err("open metadata", e))?;
            table
                .insert(LOCKDOWN_KEY, bytes.as_slice())
                .map_err(|e| catalog_err("insert emergency lockdown", e))?;
        }
        write_txn.commit().map_err(|e| catalog_err("commit", e))
    }

    /// Remove the persisted lockdown row. A missing row is not an error.
    pub fn clear_emergency_lockdown(&self) -> crate::Result<()> {
        let write_txn = self
            .db
            .begin_write()
            .map_err(|e| catalog_err("write txn", e))?;
        {
            let mut table = write_txn
                .open_table(METADATA)
                .map_err(|e| catalog_err("open metadata", e))?;
            table
                .remove(LOCKDOWN_KEY)
                .map_err(|e| catalog_err("remove emergency lockdown", e))?;
        }
        write_txn.commit().map_err(|e| catalog_err("commit", e))
    }

    /// Read the persisted lockdown row. An unreadable row is an error, so the
    /// caller can start locked instead of open.
    pub fn load_emergency_lockdown(&self) -> crate::Result<Option<StoredEmergencyLockdown>> {
        let read_txn = self
            .db
            .begin_read()
            .map_err(|e| catalog_err("read txn", e))?;
        let table = read_txn
            .open_table(METADATA)
            .map_err(|e| catalog_err("open metadata", e))?;
        let Some(value) = table
            .get(LOCKDOWN_KEY)
            .map_err(|e| catalog_err("get emergency lockdown", e))?
        else {
            return Ok(None);
        };
        sonic_rs::from_slice(value.value())
            .map(Some)
            .map_err(|e| crate::Error::Internal {
                detail: format!("decode emergency lockdown row: {e}"),
            })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn catalog() -> (SystemCatalog, tempfile::TempDir) {
        let dir = tempfile::tempdir().expect("create test directory");
        let catalog = SystemCatalog::open(&dir.path().join("system.redb")).expect("open catalog");
        (catalog, dir)
    }

    #[test]
    fn a_lockdown_row_round_trips_and_clears() {
        let (catalog, _dir) = catalog();
        assert_eq!(catalog.load_emergency_lockdown().expect("load"), None);

        let record = StoredEmergencyLockdown {
            reason: "incident".into(),
            set_by: "root".into(),
            set_at_ms: 42,
        };
        catalog.put_emergency_lockdown(&record).expect("put");
        assert_eq!(
            catalog.load_emergency_lockdown().expect("load"),
            Some(record)
        );

        catalog.clear_emergency_lockdown().expect("clear");
        assert_eq!(catalog.load_emergency_lockdown().expect("load"), None);
        catalog.clear_emergency_lockdown().expect("clear twice");
    }

    #[test]
    fn an_unreadable_row_is_an_error() {
        let (catalog, _dir) = catalog();
        let write_txn = catalog.db.begin_write().expect("write txn");
        {
            let mut table = write_txn.open_table(METADATA).expect("open");
            table
                .insert(LOCKDOWN_KEY, b"not json".as_slice())
                .expect("insert");
        }
        write_txn.commit().expect("commit");
        assert!(catalog.load_emergency_lockdown().is_err());
    }
}
