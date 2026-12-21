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
