// SPDX-License-Identifier: BUSL-1.1

//! Catalog persistence for per-tenant resource quotas within a database.
//!
//! Quotas are stored in `_system.tenant_quotas` keyed by `(DatabaseId, TenantId)`.
//! At write time the sum of all tenant quotas within the database is checked
//! against that database's quota ceiling; if no database quota is configured,
//! the check is skipped.

use nodedb_types::{DatabaseId, QuotaRecord, TenantId};
use redb::{ReadableDatabase, ReadableTable};

use super::database_quotas::GlobalQuotaCeiling;
use super::types::{SystemCatalog, TENANT_QUOTAS, catalog_err};

/// Decoded tenant quota rows paired with the raw keys that failed to decode.
type LossyTenantQuotas = (Vec<(DatabaseId, TenantId, QuotaRecord)>, Vec<(u64, u64)>);

impl SystemCatalog {
    // ── tenant_quotas ─────────────────────────────────────────────────────────

    /// Retrieve the quota record for a specific tenant in a database.
    /// Returns `None` if no explicit quota has been configured.
    pub fn get_tenant_quota(
        &self,
        db_id: DatabaseId,
        tenant_id: TenantId,
    ) -> crate::Result<Option<QuotaRecord>> {
        let txn = self
            .db
            .begin_read()
            .map_err(|e| catalog_err("tenant_quotas read txn", e))?;
        let table = txn
            .open_table(TENANT_QUOTAS)
            .map_err(|e| catalog_err("open tenant_quotas", e))?;
        let key = (db_id.as_u64(), tenant_id.as_u64());
        match table
            .get(key)
            .map_err(|e| catalog_err("get tenant_quotas", e))?
        {
            Some(v) => {
                let record: QuotaRecord = zerompk::from_msgpack(v.value())
                    .map_err(|e| catalog_err("deser tenant QuotaRecord", e))?;
                Ok(Some(record))
            }
            None => Ok(None),
        }
    }

    /// Validate a tenant quota record against its own invariants and the
    /// database quota ceiling, then write it. Leader-side entry point.
    pub fn put_tenant_quota(
        &self,
        db_id: DatabaseId,
        tenant_id: TenantId,
        record: &QuotaRecord,
    ) -> crate::Result<()> {
        self.check_tenant_quota(db_id, tenant_id, record)?;
        self.write_tenant_quota(db_id, tenant_id, record)
    }

    /// Leader-side gate ahead of a replicated write: record invariants plus
    /// the sum-of-tenant-quotas ceiling. Writes nothing.
    pub fn check_tenant_quota(
        &self,
        db_id: DatabaseId,
        tenant_id: TenantId,
        record: &QuotaRecord,
    ) -> crate::Result<()> {
        // Validate the record itself.
        record.validate().map_err(|e| crate::Error::BadRequest {
            detail: e.to_string(),
        })?;

        // Check sum-of-tenant-quotas ≤ database quota.
        self.check_tenant_quota_ceiling(db_id, tenant_id, record)
    }

    /// Write a tenant quota record consensus already accepted. No validation
    /// and no ceiling check — a rejection here diverges nodes.
    pub fn write_tenant_quota(
        &self,
        db_id: DatabaseId,
        tenant_id: TenantId,
        record: &QuotaRecord,
    ) -> crate::Result<()> {
        let bytes = zerompk::to_msgpack_vec(record)
            .map_err(|e| catalog_err("serialize tenant QuotaRecord", e))?;
        let key = (db_id.as_u64(), tenant_id.as_u64());
        let txn = self
            .db
            .begin_write()
            .map_err(|e| catalog_err("tenant_quotas write txn", e))?;
        {
            let mut table = txn
                .open_table(TENANT_QUOTAS)
                .map_err(|e| catalog_err("open tenant_quotas write", e))?;
            table
                .insert(key, bytes.as_slice())
                .map_err(|e| catalog_err("insert tenant_quotas", e))?;
        }
        txn.commit()
            .map_err(|e| catalog_err("tenant_quotas commit", e))
    }

    /// Remove the quota record for a tenant within a database. Idempotent.
    pub fn delete_tenant_quota(&self, db_id: DatabaseId, tenant_id: TenantId) -> crate::Result<()> {
        let key = (db_id.as_u64(), tenant_id.as_u64());
        let txn = self
            .db
            .begin_write()
            .map_err(|e| catalog_err("tenant_quotas delete txn", e))?;
        {
            let mut table = txn
                .open_table(TENANT_QUOTAS)
                .map_err(|e| catalog_err("open tenant_quotas delete", e))?;
            table
                .remove(key)
                .map_err(|e| catalog_err("remove tenant_quotas", e))?;
        }
        txn.commit()
            .map_err(|e| catalog_err("tenant_quotas delete commit", e))
    }

    /// List all tenant quota records for a specific database.
    pub fn list_tenant_quotas_for_database(
        &self,
        db_id: DatabaseId,
    ) -> crate::Result<Vec<(TenantId, QuotaRecord)>> {
        let txn = self
            .db
            .begin_read()
            .map_err(|e| catalog_err("list_tenant_quotas read txn", e))?;
        let table = txn
            .open_table(TENANT_QUOTAS)
            .map_err(|e| catalog_err("open tenant_quotas list", e))?;

        let low = (db_id.as_u64(), 0u64);
        let high = (db_id.as_u64(), u64::MAX);
        let range = table
            .range(low..=high)
            .map_err(|e| catalog_err("range tenant_quotas", e))?;

        let mut out = Vec::new();
        for row in range {
            let (k, v) = row.map_err(|e| catalog_err("iter tenant_quotas row", e))?;
            let (_, tid) = k.value();
            let record: QuotaRecord = zerompk::from_msgpack(v.value())
                .map_err(|e| catalog_err("deser list_tenant_quotas row", e))?;
            out.push((TenantId::new(tid), record));
        }
        Ok(out)
    }

    /// List all tenant quota records across all databases. Fails closed: one
    /// undecodable row errors the whole call, so no check sums a partial set.
    pub fn list_all_tenant_quotas(
        &self,
    ) -> crate::Result<Vec<(DatabaseId, TenantId, QuotaRecord)>> {
        let txn = self
            .db
            .begin_read()
            .map_err(|e| catalog_err("list_all_tenant_quotas read txn", e))?;
        let table = txn
            .open_table(TENANT_QUOTAS)
            .map_err(|e| catalog_err("open tenant_quotas list_all", e))?;
        let iter = table
            .iter()
            .map_err(|e| catalog_err("iter tenant_quotas all", e))?;
        let mut out = Vec::new();
        for row in iter {
            let (k, v) = row.map_err(|e| catalog_err("iter tenant_quotas all row", e))?;
            let (db, tid) = k.value();
            let record: QuotaRecord = zerompk::from_msgpack(v.value())
                .map_err(|e| catalog_err("deser list_all_tenant_quotas row", e))?;
            out.push((DatabaseId::new(db), TenantId::new(tid), record));
        }
        Ok(out)
    }

    /// List tenant quota records, tolerating rows that fail to decode.
    /// Returns the decoded rows plus the raw keys of the skipped rows.
    pub fn list_all_tenant_quotas_lossy(&self) -> crate::Result<LossyTenantQuotas> {
        let txn = self
            .db
            .begin_read()
            .map_err(|e| catalog_err("list_all_tenant_quotas_lossy read txn", e))?;
        let table = txn
            .open_table(TENANT_QUOTAS)
            .map_err(|e| catalog_err("open tenant_quotas lossy list", e))?;
        let iter = table
            .iter()
            .map_err(|e| catalog_err("iter tenant_quotas lossy", e))?;
        let mut out = Vec::new();
        let mut skipped = Vec::new();
        for row in iter {
            let (k, v) = row.map_err(|e| catalog_err("iter tenant_quotas lossy row", e))?;
            let (db, tid) = k.value();
            let decoded: Result<QuotaRecord, _> = zerompk::from_msgpack(v.value());
            match decoded {
                Ok(record) => out.push((DatabaseId::new(db), TenantId::new(tid), record)),
                Err(_) => skipped.push((db, tid)),
            }
        }
        Ok((out, skipped))
    }

    /// Write raw bytes as a tenant quota row, bypassing serialization.
    #[cfg(test)]
    pub(crate) fn write_raw_tenant_quota(
        &self,
        db_id: DatabaseId,
        tenant_id: TenantId,
        bytes: &[u8],
    ) -> crate::Result<()> {
        let txn = self
            .db
            .begin_write()
            .map_err(|e| catalog_err("raw tenant_quotas write txn", e))?;
        {
            let mut table = txn
                .open_table(TENANT_QUOTAS)
                .map_err(|e| catalog_err("open tenant_quotas raw write", e))?;
            table
                .insert((db_id.as_u64(), tenant_id.as_u64()), bytes)
                .map_err(|e| catalog_err("insert raw tenant_quotas", e))?;
        }
        txn.commit()
            .map_err(|e| catalog_err("raw tenant_quotas commit", e))
    }

    // ── sum-of-tenant-quotas validation ──────────────────────────────────────

    /// Check a tenant quota for a database the caller creates with
    /// `db_quota`, before either exists in the catalog.
    ///
    /// `others` holds every other tenant quota the caller installs in the
    /// same new database. Their sum plus `record` must fit `db_quota`.
    pub fn check_tenant_quota_in_new_database(
        db_quota: Option<&QuotaRecord>,
        others: &[&QuotaRecord],
        record: &QuotaRecord,
    ) -> crate::Result<()> {
        record.validate().map_err(|e| crate::Error::BadRequest {
            detail: e.to_string(),
        })?;
        match db_quota {
            Some(db_quota) => tenant_sum_fits(db_quota, others.iter().copied(), record),
            None => Ok(()),
        }
    }

    fn check_tenant_quota_ceiling(
        &self,
        db_id: DatabaseId,
        tenant_id: TenantId,
        proposed: &QuotaRecord,
    ) -> crate::Result<()> {
        // Load the database's own quota. If none is set, no ceiling to check.
        let db_quota = match self.get_database_quota(db_id)? {
            Some(q) => q,
            None => return Ok(()),
        };
        let tenants = self.list_tenant_quotas_for_database(db_id)?;
        tenant_sum_fits(
            &db_quota,
            tenants
                .iter()
                .filter(|(tid, _)| *tid != tenant_id)
                .map(|(_, rec)| rec),
            proposed,
        )
    }
}

/// Whether the tenant quotas `others` plus `proposed` fit the database quota.
fn tenant_sum_fits<'a>(
    db_quota: &QuotaRecord,
    others: impl Iterator<Item = &'a QuotaRecord>,
    proposed: &QuotaRecord,
) -> crate::Result<()> {
    // Build a GlobalQuotaCeiling from the database quota's non-zero limits.
    let ceiling = GlobalQuotaCeiling {
        max_memory_bytes: db_quota.max_memory_bytes,
        max_storage_bytes: db_quota.max_storage_bytes,
        max_qps: db_quota.max_qps as u64,
        max_connections: db_quota.max_connections as u64,
    };

    // If all dimensions are zero, the database quota imposes no limits.
    if ceiling.max_memory_bytes == 0
        && ceiling.max_storage_bytes == 0
        && ceiling.max_qps == 0
        && ceiling.max_connections == 0
    {
        return Ok(());
    }

    let mut sum_memory: u64 = 0;
    let mut sum_storage: u64 = 0;
    let mut sum_qps: u64 = 0;
    let mut sum_connections: u64 = 0;

    for rec in others {
        sum_memory = sum_memory.saturating_add(rec.max_memory_bytes);
        sum_storage = sum_storage.saturating_add(rec.max_storage_bytes);
        sum_qps = sum_qps.saturating_add(rec.max_qps as u64);
        sum_connections = sum_connections.saturating_add(rec.max_connections as u64);
    }

    sum_memory = sum_memory.saturating_add(proposed.max_memory_bytes);
    sum_storage = sum_storage.saturating_add(proposed.max_storage_bytes);
    sum_qps = sum_qps.saturating_add(proposed.max_qps as u64);
    sum_connections = sum_connections.saturating_add(proposed.max_connections as u64);

    if ceiling.max_memory_bytes > 0 && sum_memory > ceiling.max_memory_bytes {
        return Err(crate::Error::QuotaOvercommit {
            field: "max_memory_bytes".into(),
            detail: format!(
                "tenant sum {sum_memory} exceeds database quota {}",
                ceiling.max_memory_bytes
            ),
        });
    }
    if ceiling.max_storage_bytes > 0 && sum_storage > ceiling.max_storage_bytes {
        return Err(crate::Error::QuotaOvercommit {
            field: "max_storage_bytes".into(),
            detail: format!(
                "tenant sum {sum_storage} exceeds database quota {}",
                ceiling.max_storage_bytes
            ),
        });
    }
    if ceiling.max_qps > 0 && sum_qps > ceiling.max_qps {
        return Err(crate::Error::QuotaOvercommit {
            field: "max_qps".into(),
            detail: format!(
                "tenant sum {sum_qps} exceeds database quota {}",
                ceiling.max_qps
            ),
        });
    }
    if ceiling.max_connections > 0 && sum_connections > ceiling.max_connections {
        return Err(crate::Error::QuotaOvercommit {
            field: "max_connections".into(),
            detail: format!(
                "tenant sum {sum_connections} exceeds database quota {}",
                ceiling.max_connections
            ),
        });
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use nodedb_types::PriorityClass;

    use crate::control::security::catalog::database_quotas::GlobalQuotaCeiling;

    fn open_catalog() -> (tempfile::TempDir, SystemCatalog) {
        let dir = tempfile::tempdir().unwrap();
        let cat = SystemCatalog::open(&dir.path().join("system.redb")).unwrap();
        (dir, cat)
    }

    fn sample_record() -> QuotaRecord {
        QuotaRecord {
            max_memory_bytes: 536870912,
            max_storage_bytes: 1073741824,
            max_qps: 500,
            max_connections: 50,
            cache_weight: 1,
            priority_class: PriorityClass::Standard,
            maintenance_cpu_pct: 25,
            max_concurrent_requests: 64,
            max_vector_dim: 1536,
            max_graph_depth: 8,
            deactivated_collection_retention_days: Some(14),
            max_spill_bytes: 0,
        }
    }

    /// Two tenants that each fit a new database's quota alone are refused
    /// together when their sum exceeds it.
    #[test]
    fn new_database_sums_every_tenant_quota() {
        let mut db = sample_record();
        db.max_connections = 50;
        let mut first = sample_record();
        first.max_connections = 30;
        let mut second = sample_record();
        second.max_connections = 30;

        SystemCatalog::check_tenant_quota_in_new_database(Some(&db), &[], &first)
            .expect("one tenant fits");
        SystemCatalog::check_tenant_quota_in_new_database(Some(&db), &[], &second)
            .expect("the other fits alone");
        let err = SystemCatalog::check_tenant_quota_in_new_database(Some(&db), &[&first], &second)
            .expect_err("the two tenants together exceed the database quota");
        assert!(matches!(err, crate::Error::QuotaOvercommit { .. }), "{err}");
    }

    /// Bytes redb accepts as a value but zerompk cannot decode.
    const CORRUPT: &[u8] = &[0xc1, 0xc1, 0xc1];

    #[test]
    fn lossy_list_returns_good_rows_and_reports_bad_key() {
        let (_dir, cat) = open_catalog();
        let db = DatabaseId::new(1);
        cat.write_tenant_quota(db, TenantId::new(1), &sample_record())
            .unwrap();
        cat.write_raw_tenant_quota(db, TenantId::new(2), CORRUPT)
            .unwrap();

        let (rows, skipped) = cat.list_all_tenant_quotas_lossy().unwrap();

        assert_eq!(rows.len(), 1, "the decodable row survives");
        assert_eq!(rows[0].1, TenantId::new(1));
        assert_eq!(skipped, vec![(1, 2)], "the undecodable key is reported");
    }

    #[test]
    fn strict_list_errors_on_a_bad_row() {
        let (_dir, cat) = open_catalog();
        let db = DatabaseId::new(1);
        cat.write_tenant_quota(db, TenantId::new(1), &sample_record())
            .unwrap();
        cat.write_raw_tenant_quota(db, TenantId::new(2), CORRUPT)
            .unwrap();

        cat.list_all_tenant_quotas()
            .expect_err("a partial set must never reach the ceiling check");
    }

    #[test]
    fn get_missing_returns_none() {
        let (_dir, cat) = open_catalog();
        assert!(
            cat.get_tenant_quota(DatabaseId::DEFAULT, TenantId::new(1))
                .unwrap()
                .is_none()
        );
    }

    #[test]
    fn put_get_roundtrip() {
        let (_dir, cat) = open_catalog();
        let r = sample_record();
        cat.put_tenant_quota(DatabaseId::DEFAULT, TenantId::new(1), &r)
            .unwrap();
        let got = cat
            .get_tenant_quota(DatabaseId::DEFAULT, TenantId::new(1))
            .unwrap()
            .unwrap();
        assert_eq!(got, r);
    }

    #[test]
    fn put_get_roundtrip_carries_every_field() {
        let (_dir, cat) = open_catalog();
        let r = sample_record();
        cat.put_tenant_quota(DatabaseId::DEFAULT, TenantId::new(2), &r)
            .unwrap();
        let got = cat
            .get_tenant_quota(DatabaseId::DEFAULT, TenantId::new(2))
            .unwrap()
            .unwrap();

        assert_eq!(got.max_memory_bytes, 536870912);
        assert_eq!(got.max_storage_bytes, 1073741824);
        assert_eq!(got.max_qps, 500);
        assert_eq!(got.max_connections, 50);
        assert_eq!(got.cache_weight, 1);
        assert_eq!(got.priority_class, PriorityClass::Standard);
        assert_eq!(got.maintenance_cpu_pct, 25);
        assert_eq!(got.max_concurrent_requests, 64);
        assert_eq!(got.max_vector_dim, 1536);
        assert_eq!(got.max_graph_depth, 8);
        assert_eq!(got.deactivated_collection_retention_days, Some(14));
    }

    #[test]
    fn retention_override_of_zero_survives_the_roundtrip() {
        let (_dir, cat) = open_catalog();
        let r = QuotaRecord {
            deactivated_collection_retention_days: Some(0),
            ..QuotaRecord::DEFAULT
        };
        cat.put_tenant_quota(DatabaseId::DEFAULT, TenantId::new(3), &r)
            .unwrap();
        let got = cat
            .get_tenant_quota(DatabaseId::DEFAULT, TenantId::new(3))
            .unwrap()
            .unwrap();
        assert_eq!(
            got.deactivated_collection_retention_days,
            Some(0),
            "an explicit zero must stay distinct from inherit"
        );
    }

    #[test]
    fn list_for_database_scoped() {
        let (_dir, cat) = open_catalog();
        let r = sample_record();
        cat.put_tenant_quota(DatabaseId::new(1), TenantId::new(10), &r)
            .unwrap();
        cat.put_tenant_quota(DatabaseId::new(2), TenantId::new(20), &r)
            .unwrap();

        let list1 = cat
            .list_tenant_quotas_for_database(DatabaseId::new(1))
            .unwrap();
        assert_eq!(list1.len(), 1);
        assert_eq!(list1[0].0, TenantId::new(10));

        let list2 = cat
            .list_tenant_quotas_for_database(DatabaseId::new(2))
            .unwrap();
        assert_eq!(list2.len(), 1);
        assert_eq!(list2[0].0, TenantId::new(20));
    }

    #[test]
    fn tenant_overcommit_rejected_when_db_quota_set() {
        let (_dir, cat) = open_catalog();

        // Set a database quota of 1 GB memory.
        let db_quota = QuotaRecord {
            max_memory_bytes: 1_000_000_000,
            ..QuotaRecord::DEFAULT
        };
        cat.put_database_quota(
            DatabaseId::new(1),
            &db_quota,
            &GlobalQuotaCeiling::default(),
        )
        .unwrap();

        // First tenant gets 700 MB.
        let t1 = QuotaRecord {
            max_memory_bytes: 700_000_000,
            ..QuotaRecord::DEFAULT
        };
        cat.put_tenant_quota(DatabaseId::new(1), TenantId::new(1), &t1)
            .unwrap();

        // Second tenant tries 400 MB → total 1.1 GB > 1 GB.
        let t2 = QuotaRecord {
            max_memory_bytes: 400_000_000,
            ..QuotaRecord::DEFAULT
        };
        let err = cat
            .put_tenant_quota(DatabaseId::new(1), TenantId::new(2), &t2)
            .unwrap_err();
        assert!(matches!(err, crate::Error::QuotaOvercommit { .. }));
    }

    #[test]
    fn no_db_quota_skips_check() {
        let (_dir, cat) = open_catalog();
        // No database quota set → no ceiling → any tenant quota is accepted.
        let t = QuotaRecord {
            max_memory_bytes: u64::MAX,
            ..QuotaRecord::DEFAULT
        };
        cat.put_tenant_quota(DatabaseId::new(1), TenantId::new(1), &t)
            .unwrap();
    }
}
