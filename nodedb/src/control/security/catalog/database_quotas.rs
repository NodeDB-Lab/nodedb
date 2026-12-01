// SPDX-License-Identifier: BUSL-1.1

//! Catalog persistence for per-database resource quotas.
//!
//! Quotas are stored in `_system.database_quotas` (keyed by `DatabaseId`).
//! At write time, the sum of all database quotas is compared against a
//! cluster-wide global ceiling when one is configured; if no ceiling has been
//! set, the check is skipped — an unconfigured ceiling means the operator
//! accepts the default of "no global limit".

use nodedb_types::{DatabaseId, QuotaRecord};
use redb::{ReadableDatabase, ReadableTable};

use super::types::{DATABASE_QUOTAS, SystemCatalog, catalog_err};

/// Decoded database quota rows paired with the raw keys that failed to decode.
type LossyDatabaseQuotas = (Vec<(DatabaseId, QuotaRecord)>, Vec<u64>);

/// Optional global resource ceiling against which the sum of all database
/// quotas is validated at write time.
///
/// All fields default to `0`, which means "no ceiling configured" and
/// causes the corresponding check to be skipped.
#[derive(Debug, Clone, Default)]
pub struct GlobalQuotaCeiling {
    /// Maximum total `max_memory_bytes` across all databases. 0 = unlimited.
    pub max_memory_bytes: u64,
    /// Maximum total `max_storage_bytes` across all databases. 0 = unlimited.
    pub max_storage_bytes: u64,
    /// Maximum total `max_qps` across all databases. 0 = unlimited.
    pub max_qps: u64,
    /// Maximum total `max_connections` across all databases. 0 = unlimited.
    pub max_connections: u64,
}

impl SystemCatalog {
    // ── database_quotas ───────────────────────────────────────────────────────

    /// Retrieve the quota record for a database. Returns `None` if no explicit
    /// quota has been configured (callers fall back to `QuotaRecord::DEFAULT`).
    pub fn get_database_quota(&self, db_id: DatabaseId) -> crate::Result<Option<QuotaRecord>> {
        let txn = self
            .db
            .begin_read()
            .map_err(|e| catalog_err("database_quotas read txn", e))?;
        let table = txn
            .open_table(DATABASE_QUOTAS)
            .map_err(|e| catalog_err("open database_quotas", e))?;
        match table
            .get(db_id.as_u64())
            .map_err(|e| catalog_err("get database_quotas", e))?
        {
            Some(v) => {
                let record: QuotaRecord = zerompk::from_msgpack(v.value())
                    .map_err(|e| catalog_err("deser QuotaRecord", e))?;
                Ok(Some(record))
            }
            None => Ok(None),
        }
    }

    /// Validate a database quota record against its own invariants and the
    /// global ceiling, then write it. Leader-side entry point.
    pub fn put_database_quota(
        &self,
        db_id: DatabaseId,
        record: &QuotaRecord,
        ceiling: &GlobalQuotaCeiling,
    ) -> crate::Result<()> {
        self.check_database_quota(db_id, record, ceiling)?;
        self.write_database_quota(db_id, record)
    }

    /// Leader-side gate ahead of a replicated write: record invariants plus
    /// the sum-of-database-quotas ceiling. Writes nothing.
    pub fn check_database_quota(
        &self,
        db_id: DatabaseId,
        record: &QuotaRecord,
        ceiling: &GlobalQuotaCeiling,
    ) -> crate::Result<()> {
        // Validate the record itself.
        record.validate().map_err(|e| crate::Error::BadRequest {
            detail: e.to_string(),
        })?;

        // Check sum-of-all-database-quotas ≤ global ceiling, if configured.
        if ceiling.max_memory_bytes > 0
            || ceiling.max_storage_bytes > 0
            || ceiling.max_qps > 0
            || ceiling.max_connections > 0
        {
            self.check_database_quota_ceiling(Some(db_id), &[record], ceiling)?;
        }
        Ok(())
    }

    /// Check the quotas of several databases not yet in the catalog, together.
    ///
    /// Each record is validated, and the sum of every existing quota plus all
    /// of `records` must fit `ceiling`. A restore runs this before it creates
    /// any of the databases, so a refusal leaves the catalog unchanged.
    pub fn check_new_database_quotas(
        &self,
        records: &[&QuotaRecord],
        ceiling: &GlobalQuotaCeiling,
    ) -> crate::Result<()> {
        for record in records {
            record.validate().map_err(|e| crate::Error::BadRequest {
                detail: e.to_string(),
            })?;
        }
        if ceiling.max_memory_bytes > 0
            || ceiling.max_storage_bytes > 0
            || ceiling.max_qps > 0
            || ceiling.max_connections > 0
        {
            self.check_database_quota_ceiling(None, records, ceiling)?;
        }
        Ok(())
    }

    /// Write a database quota record consensus already accepted. No validation
    /// and no ceiling check — a rejection here diverges nodes.
    pub fn write_database_quota(
        &self,
        db_id: DatabaseId,
        record: &QuotaRecord,
    ) -> crate::Result<()> {
        let bytes =
            zerompk::to_msgpack_vec(record).map_err(|e| catalog_err("serialize QuotaRecord", e))?;
        let txn = self
            .db
            .begin_write()
            .map_err(|e| catalog_err("database_quotas write txn", e))?;
        {
            let mut table = txn
                .open_table(DATABASE_QUOTAS)
                .map_err(|e| catalog_err("open database_quotas write", e))?;
            table
                .insert(db_id.as_u64(), bytes.as_slice())
                .map_err(|e| catalog_err("insert database_quotas", e))?;
        }
        txn.commit()
            .map_err(|e| catalog_err("database_quotas commit", e))
    }

    /// Remove the quota record for a database. Idempotent.
    pub fn delete_database_quota(&self, db_id: DatabaseId) -> crate::Result<()> {
        let txn = self
            .db
            .begin_write()
            .map_err(|e| catalog_err("database_quotas delete txn", e))?;
        {
            let mut table = txn
                .open_table(DATABASE_QUOTAS)
                .map_err(|e| catalog_err("open database_quotas delete", e))?;
            table
                .remove(db_id.as_u64())
                .map_err(|e| catalog_err("remove database_quotas", e))?;
        }
        txn.commit()
            .map_err(|e| catalog_err("database_quotas delete commit", e))
    }

    /// List all database quota records. Fails closed: one undecodable row
    /// errors the whole call, so the ceiling check never sums a partial set.
    pub fn list_database_quotas(&self) -> crate::Result<Vec<(DatabaseId, QuotaRecord)>> {
        let txn = self
            .db
            .begin_read()
            .map_err(|e| catalog_err("list_database_quotas read txn", e))?;
        let table = txn
            .open_table(DATABASE_QUOTAS)
            .map_err(|e| catalog_err("open database_quotas list", e))?;
        let mut out = Vec::new();
        let iter = table
            .iter()
            .map_err(|e| catalog_err("iter database_quotas", e))?;
        for row in iter {
            let (k, v) = row.map_err(|e| catalog_err("iter database_quotas row", e))?;
            let record: QuotaRecord = zerompk::from_msgpack(v.value())
                .map_err(|e| catalog_err("deser list_database_quotas row", e))?;
            out.push((DatabaseId::new(k.value()), record));
        }
        Ok(out)
    }

    /// List database quota records, tolerating rows that fail to decode.
    /// Returns the decoded rows plus the raw keys of the skipped rows.
    pub fn list_database_quotas_lossy(&self) -> crate::Result<LossyDatabaseQuotas> {
        let txn = self
            .db
            .begin_read()
            .map_err(|e| catalog_err("list_database_quotas_lossy read txn", e))?;
        let table = txn
            .open_table(DATABASE_QUOTAS)
            .map_err(|e| catalog_err("open database_quotas lossy list", e))?;
        let iter = table
            .iter()
            .map_err(|e| catalog_err("iter database_quotas lossy", e))?;
        let mut out = Vec::new();
        let mut skipped = Vec::new();
        for row in iter {
            let (k, v) = row.map_err(|e| catalog_err("iter database_quotas lossy row", e))?;
            let decoded: Result<QuotaRecord, _> = zerompk::from_msgpack(v.value());
            match decoded {
                Ok(record) => out.push((DatabaseId::new(k.value()), record)),
                Err(_) => skipped.push(k.value()),
            }
        }
        Ok((out, skipped))
    }

    /// Write raw bytes as a database quota row, bypassing serialization.
    #[cfg(test)]
    pub(crate) fn write_raw_database_quota(
        &self,
        db_id: DatabaseId,
        bytes: &[u8],
    ) -> crate::Result<()> {
        let txn = self
            .db
            .begin_write()
            .map_err(|e| catalog_err("raw database_quotas write txn", e))?;
        {
            let mut table = txn
                .open_table(DATABASE_QUOTAS)
                .map_err(|e| catalog_err("open database_quotas raw write", e))?;
            table
                .insert(db_id.as_u64(), bytes)
                .map_err(|e| catalog_err("insert raw database_quotas", e))?;
        }
        txn.commit()
            .map_err(|e| catalog_err("raw database_quotas commit", e))
    }

    // ── sum-of-quotas validation ──────────────────────────────────────────────

    /// Validate that the proposed quota for `db_id` does not push the cluster-wide
    /// sum past any non-zero ceiling dimension.
    fn check_database_quota_ceiling(
        &self,
        replaced: Option<DatabaseId>,
        proposed: &[&QuotaRecord],
        ceiling: &GlobalQuotaCeiling,
    ) -> crate::Result<()> {
        let all = self.list_database_quotas()?;

        // Sum existing records, excluding the row being overwritten (if any).
        let mut sum_memory: u64 = 0;
        let mut sum_storage: u64 = 0;
        let mut sum_qps: u64 = 0;
        let mut sum_connections: u64 = 0;

        for (id, rec) in &all {
            if Some(*id) == replaced {
                continue; // Will be replaced by `proposed`.
            }
            sum_memory = sum_memory.saturating_add(rec.max_memory_bytes);
            sum_storage = sum_storage.saturating_add(rec.max_storage_bytes);
            sum_qps = sum_qps.saturating_add(rec.max_qps as u64);
            sum_connections = sum_connections.saturating_add(rec.max_connections as u64);
        }

        // Add the proposed values.
        for rec in proposed {
            sum_memory = sum_memory.saturating_add(rec.max_memory_bytes);
            sum_storage = sum_storage.saturating_add(rec.max_storage_bytes);
            sum_qps = sum_qps.saturating_add(rec.max_qps as u64);
            sum_connections = sum_connections.saturating_add(rec.max_connections as u64);
        }

        if ceiling.max_memory_bytes > 0 && sum_memory > ceiling.max_memory_bytes {
            return Err(crate::Error::QuotaOvercommit {
                field: "max_memory_bytes".into(),
                detail: format!(
                    "total {sum_memory} exceeds global ceiling {}",
                    ceiling.max_memory_bytes
                ),
            });
        }
        if ceiling.max_storage_bytes > 0 && sum_storage > ceiling.max_storage_bytes {
            return Err(crate::Error::QuotaOvercommit {
                field: "max_storage_bytes".into(),
                detail: format!(
                    "total {sum_storage} exceeds global ceiling {}",
                    ceiling.max_storage_bytes
                ),
            });
        }
        if ceiling.max_qps > 0 && sum_qps > ceiling.max_qps {
            return Err(crate::Error::QuotaOvercommit {
                field: "max_qps".into(),
                detail: format!("total {sum_qps} exceeds global ceiling {}", ceiling.max_qps),
            });
        }
        if ceiling.max_connections > 0 && sum_connections > ceiling.max_connections {
            return Err(crate::Error::QuotaOvercommit {
                field: "max_connections".into(),
                detail: format!(
                    "total {sum_connections} exceeds global ceiling {}",
                    ceiling.max_connections
                ),
            });
        }

        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use nodedb_types::PriorityClass;

    fn open_catalog() -> (tempfile::TempDir, SystemCatalog) {
        let dir = tempfile::tempdir().unwrap();
        let cat = SystemCatalog::open(&dir.path().join("system.redb")).unwrap();
        (dir, cat)
    }

    fn no_ceiling() -> GlobalQuotaCeiling {
        GlobalQuotaCeiling::default()
    }

    fn sample_record() -> QuotaRecord {
        QuotaRecord {
            max_memory_bytes: 1073741824,
            max_storage_bytes: 10737418240,
            max_qps: 1000,
            max_connections: 100,
            cache_weight: 2,
            priority_class: PriorityClass::Standard,
            maintenance_cpu_pct: 25,
            max_concurrent_requests: 0,
            max_vector_dim: 0,
            max_graph_depth: 0,
            deactivated_collection_retention_days: None,
            max_spill_bytes: 0,
        }
    }

    /// Bytes redb accepts as a value but zerompk cannot decode.
    const CORRUPT: &[u8] = &[0xc1, 0xc1, 0xc1];

    #[test]
    fn lossy_list_returns_good_rows_and_reports_bad_key() {
        let (_dir, cat) = open_catalog();
        cat.write_database_quota(DatabaseId::new(1), &sample_record())
            .unwrap();
        cat.write_raw_database_quota(DatabaseId::new(2), CORRUPT)
            .unwrap();

        let (rows, skipped) = cat.list_database_quotas_lossy().unwrap();

        assert_eq!(rows.len(), 1, "the decodable row survives");
        assert_eq!(rows[0].0, DatabaseId::new(1));
        assert_eq!(skipped, vec![2], "the undecodable key is reported");
    }

    #[test]
    fn strict_list_errors_on_a_bad_row() {
        let (_dir, cat) = open_catalog();
        cat.write_database_quota(DatabaseId::new(1), &sample_record())
            .unwrap();
        cat.write_raw_database_quota(DatabaseId::new(2), CORRUPT)
            .unwrap();

        cat.list_database_quotas()
            .expect_err("the ceiling check must never sum a partial set");
    }

    #[test]
    fn get_missing_returns_none() {
        let (_dir, cat) = open_catalog();
        assert!(
            cat.get_database_quota(DatabaseId::DEFAULT)
                .unwrap()
                .is_none()
        );
    }

    #[test]
    fn put_get_roundtrip() {
        let (_dir, cat) = open_catalog();
        let r = sample_record();
        cat.put_database_quota(DatabaseId::DEFAULT, &r, &no_ceiling())
            .unwrap();
        let got = cat
            .get_database_quota(DatabaseId::DEFAULT)
            .unwrap()
            .unwrap();
        assert_eq!(got, r);
    }

    #[test]
    fn delete_is_idempotent() {
        let (_dir, cat) = open_catalog();
        cat.put_database_quota(DatabaseId::DEFAULT, &sample_record(), &no_ceiling())
            .unwrap();
        cat.delete_database_quota(DatabaseId::DEFAULT).unwrap();
        assert!(
            cat.get_database_quota(DatabaseId::DEFAULT)
                .unwrap()
                .is_none()
        );
        cat.delete_database_quota(DatabaseId::DEFAULT).unwrap(); // second delete is no-op
    }

    #[test]
    fn ceiling_overcommit_rejected() {
        let (_dir, cat) = open_catalog();
        let ceiling = GlobalQuotaCeiling {
            max_memory_bytes: 2_000_000_000,
            ..Default::default()
        };
        let r1 = QuotaRecord {
            max_memory_bytes: 1_500_000_000,
            ..QuotaRecord::DEFAULT
        };
        cat.put_database_quota(DatabaseId::new(1), &r1, &ceiling)
            .unwrap();

        // Second database pushes total to 3 GB, exceeding 2 GB ceiling.
        let r2 = QuotaRecord {
            max_memory_bytes: 1_500_000_000,
            ..QuotaRecord::DEFAULT
        };
        let err = cat
            .put_database_quota(DatabaseId::new(2), &r2, &ceiling)
            .unwrap_err();
        assert!(matches!(err, crate::Error::QuotaOvercommit { .. }));
    }

    #[test]
    fn update_existing_does_not_double_count() {
        let (_dir, cat) = open_catalog();
        let ceiling = GlobalQuotaCeiling {
            max_memory_bytes: 2_000_000_000,
            ..Default::default()
        };
        let r = QuotaRecord {
            max_memory_bytes: 1_500_000_000,
            ..QuotaRecord::DEFAULT
        };
        cat.put_database_quota(DatabaseId::new(1), &r, &ceiling)
            .unwrap();
        // Updating the same database to 1.8 GB succeeds (replaces, not adds).
        let r2 = QuotaRecord {
            max_memory_bytes: 1_800_000_000,
            ..QuotaRecord::DEFAULT
        };
        cat.put_database_quota(DatabaseId::new(1), &r2, &ceiling)
            .unwrap();
    }
}
