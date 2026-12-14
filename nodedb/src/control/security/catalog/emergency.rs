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

const RECOVERY_KEY_KEY: &str = "emergency_recovery_key";
const TWO_PERSON_KEY: &str = "two_person_enrolled";

/// The recovery key an `EMERGENCY UNLOCK WITH KEY` checks. The row holds an
/// Argon2id hash. The key itself is shown once and never stored.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct StoredRecoveryKey {
    /// Argon2id hash of the key, PHC string format.
    pub hash: String,
    /// The superuser who set the key.
    pub set_by: String,
    /// Wall-clock milliseconds at the leader when it proposed the key.
    pub set_at_ms: u64,
}

/// The record that two-person mode is on. Only a config change and a restart
/// remove it.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct StoredTwoPersonLatch {
    /// Wall-clock milliseconds when this node enrolled.
    pub enrolled_at_ms: u64,
}

impl SystemCatalog {
    /// Write the persisted lockdown row.
    pub fn put_emergency_lockdown(&self, record: &StoredEmergencyLockdown) -> crate::Result<()> {
        self.put_metadata_json(LOCKDOWN_KEY, record)
    }

    /// Remove the persisted lockdown row. A missing row is not an error.
    pub fn clear_emergency_lockdown(&self) -> crate::Result<()> {
        self.clear_metadata_key(LOCKDOWN_KEY)
    }

    /// Read the persisted lockdown row. An unreadable row is an error, so the
    /// caller can start locked instead of open.
    pub fn load_emergency_lockdown(&self) -> crate::Result<Option<StoredEmergencyLockdown>> {
        self.load_metadata_json(LOCKDOWN_KEY)
    }

    /// Write the recovery key row.
    pub fn put_recovery_key(&self, record: &StoredRecoveryKey) -> crate::Result<()> {
        self.put_metadata_json(RECOVERY_KEY_KEY, record)
    }

    /// Remove the recovery key row. A missing row is not an error.
    pub fn clear_recovery_key(&self) -> crate::Result<()> {
        self.clear_metadata_key(RECOVERY_KEY_KEY)
    }

    /// Read the recovery key row.
    pub fn load_recovery_key(&self) -> crate::Result<Option<StoredRecoveryKey>> {
        self.load_metadata_json(RECOVERY_KEY_KEY)
    }

    /// Record that two-person mode is on.
    pub fn put_two_person_latch(&self, record: &StoredTwoPersonLatch) -> crate::Result<()> {
        self.put_metadata_json(TWO_PERSON_KEY, record)
    }

    /// Remove the two-person record. A missing row is not an error.
    pub fn clear_two_person_latch(&self) -> crate::Result<()> {
        self.clear_metadata_key(TWO_PERSON_KEY)
    }

    /// Read the two-person record.
    pub fn load_two_person_latch(&self) -> crate::Result<Option<StoredTwoPersonLatch>> {
        self.load_metadata_json(TWO_PERSON_KEY)
    }

    fn put_metadata_json<T: serde::Serialize>(&self, key: &str, record: &T) -> crate::Result<()> {
        let bytes = sonic_rs::to_vec(record).map_err(|e| crate::Error::Internal {
            detail: format!("encode {key} row: {e}"),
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
                .insert(key, bytes.as_slice())
                .map_err(|e| catalog_err("insert emergency row", e))?;
        }
        write_txn.commit().map_err(|e| catalog_err("commit", e))
    }

    fn clear_metadata_key(&self, key: &str) -> crate::Result<()> {
        let write_txn = self
            .db
            .begin_write()
            .map_err(|e| catalog_err("write txn", e))?;
        {
            let mut table = write_txn
                .open_table(METADATA)
                .map_err(|e| catalog_err("open metadata", e))?;
            table
                .remove(key)
                .map_err(|e| catalog_err("remove emergency row", e))?;
        }
        write_txn.commit().map_err(|e| catalog_err("commit", e))
    }

    fn load_metadata_json<T: serde::de::DeserializeOwned>(
        &self,
        key: &str,
    ) -> crate::Result<Option<T>> {
        let read_txn = self
            .db
            .begin_read()
            .map_err(|e| catalog_err("read txn", e))?;
        let table = read_txn
            .open_table(METADATA)
            .map_err(|e| catalog_err("open metadata", e))?;
        let Some(value) = table
            .get(key)
            .map_err(|e| catalog_err("get emergency row", e))?
        else {
            return Ok(None);
        };
        sonic_rs::from_slice(value.value())
            .map(Some)
            .map_err(|e| crate::Error::Internal {
                detail: format!("decode {key} row: {e}"),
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

    #[test]
    fn the_recovery_key_row_round_trips_and_clears() {
        let (catalog, _dir) = catalog();
        assert_eq!(catalog.load_recovery_key().expect("load"), None);
        let record = StoredRecoveryKey {
            hash: "$argon2id$v=19$stub".into(),
            set_by: "root".into(),
            set_at_ms: 5,
        };
        catalog.put_recovery_key(&record).expect("put");
        assert_eq!(catalog.load_recovery_key().expect("load"), Some(record));
        catalog.clear_recovery_key().expect("clear");
        assert_eq!(catalog.load_recovery_key().expect("load"), None);
    }

    #[test]
    fn the_two_person_record_round_trips_and_clears() {
        let (catalog, _dir) = catalog();
        assert_eq!(catalog.load_two_person_latch().expect("load"), None);
        let record = StoredTwoPersonLatch { enrolled_at_ms: 9 };
        catalog.put_two_person_latch(&record).expect("put");
        assert_eq!(catalog.load_two_person_latch().expect("load"), Some(record));
        catalog.clear_two_person_latch().expect("clear");
        assert_eq!(catalog.load_two_person_latch().expect("load"), None);
    }
}
