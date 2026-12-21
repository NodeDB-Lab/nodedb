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
