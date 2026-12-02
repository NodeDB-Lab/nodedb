// SPDX-License-Identifier: BUSL-1.1

use super::*;

fn t(id: u64) -> TenantId {
    TenantId::new(id)
}

#[test]
fn default_quota_applied() {
    let isolation = TenantIsolation::new(TenantQuota::default());
    let quota = isolation.quota(t(1));
    assert_eq!(quota.max_concurrent_requests, 100);
}

#[test]
fn custom_quota_overrides_default() {
    let mut isolation = TenantIsolation::new(TenantQuota::default());
    isolation.set_quota(
        t(1),
        TenantQuota {
            max_concurrent_requests: 50,
            ..Default::default()
        },
    );
    assert_eq!(isolation.quota(t(1)).max_concurrent_requests, 50);
    assert_eq!(isolation.quota(t(2)).max_concurrent_requests, 100); // default
}

#[test]
fn quota_check_allowed() {
    let isolation = TenantIsolation::new(TenantQuota::default());
    assert!(isolation.check(t(1)).is_allowed());
}

#[test]
fn quota_check_concurrency_exceeded() {
    let mut isolation = TenantIsolation::new(TenantQuota {
        max_concurrent_requests: 2,
        ..Default::default()
    });

    isolation.request_start(t(1));
    isolation.request_start(t(1));
    assert_eq!(
        isolation.check(t(1)),
        QuotaCheck::ConcurrencyExceeded {
            active: 2,
            limit: 2,
        }
    );

    isolation.request_end(t(1));
    assert!(isolation.check(t(1)).is_allowed());
}

#[test]
fn zero_ceilings_mean_no_limit() {
    let mut isolation = TenantIsolation::new(TenantQuota::default());
    isolation.set_quota(t(1), TenantQuota::from(&nodedb_types::QuotaRecord::DEFAULT));
    isolation.update_memory(t(1), u64::MAX);
    isolation.update_storage(t(1), u64::MAX);
    for _ in 0..1000 {
        isolation.request_start(t(1));
    }
    assert!(
        isolation.check(t(1)).is_allowed(),
        "an all-zero record must impose no ceiling at all"
    );
}

#[test]
fn quota_record_projects_every_dimension() {
    let record = nodedb_types::QuotaRecord {
        max_memory_bytes: 1 << 30,
        max_storage_bytes: 1 << 34,
        max_qps: 250,
        max_connections: 7,
        max_concurrent_requests: 64,
        max_vector_dim: 1536,
        max_graph_depth: 8,
        deactivated_collection_retention_days: Some(14),
        max_spill_bytes: 64 * 1024 * 1024,
        ..nodedb_types::QuotaRecord::DEFAULT
    };
    let quota = TenantQuota::from(&record);
    assert_eq!(quota.max_memory_bytes, 1 << 30);
    assert_eq!(quota.max_storage_bytes, 1 << 34);
    assert_eq!(quota.max_qps, 250);
    assert_eq!(quota.max_connections, 7);
    assert_eq!(quota.max_concurrent_requests, 64);
    assert_eq!(quota.max_vector_dim, 1536);
    assert_eq!(quota.max_graph_depth, 8);
    assert_eq!(quota.deactivated_collection_retention_days, Some(14));
    assert_eq!(quota.max_spill_bytes, 64 * 1024 * 1024);
}

#[test]
fn quota_check_rate_limited() {
    let mut isolation = TenantIsolation::new(TenantQuota {
        max_qps: 3,
        ..Default::default()
    });

    for _ in 0..3 {
        isolation.request_start(t(1));
        isolation.request_end(t(1));
    }

    assert_eq!(
        isolation.check(t(1)),
        QuotaCheck::RateLimited { qps: 3, limit: 3 }
    );

    isolation.reset_rate_counters();
    assert!(isolation.check(t(1)).is_allowed());
}

#[test]
fn quota_check_memory_exceeded() {
    let mut isolation = TenantIsolation::new(TenantQuota {
        max_memory_bytes: 1000,
        ..Default::default()
    });

    isolation.update_memory(t(1), 1001);
    assert!(matches!(
        isolation.check(t(1)),
        QuotaCheck::MemoryExceeded { .. }
    ));
}

#[test]
fn request_rejected_tracking() {
    let mut isolation = TenantIsolation::new(TenantQuota::default());
    isolation.request_rejected(t(1));
    isolation.request_rejected(t(1));
    assert_eq!(isolation.usage(t(1)).unwrap().rejected_requests, 2);
}

#[test]
fn multi_tenant_isolation() {
    let mut isolation = TenantIsolation::new(TenantQuota {
        max_concurrent_requests: 1,
        ..Default::default()
    });

    isolation.request_start(t(1));
    // Tenant 1 is at limit.
    assert!(!isolation.check(t(1)).is_allowed());
    // Tenant 2 is unaffected.
    assert!(isolation.check(t(2)).is_allowed());
}

const MIB: u64 = 1024 * 1024;

#[test]
fn default_cap_clears_typical_fresh_boot_footprint() {
    // Single-tenant attribution at ~113 MiB (typical post-boot jemalloc
    // footprint on a 2-core data plane) must clear the default cap.
    let mut iso = TenantIsolation::new(TenantQuota::default());
    iso.request_start(t(1));
    iso.request_end(t(1));
    iso.update_memory(t(1), 113 * MIB);

    let check = iso.check(t(1));
    assert!(
        check.is_allowed(),
        "default tenant quota must clear a 113 MiB fresh-boot footprint; got {check:?}"
    );
}

#[test]
fn default_cap_clears_quarter_gibibyte_footprint() {
    // 256 MiB attributed to a single tenant — still well under the cap.
    let mut iso = TenantIsolation::new(TenantQuota::default());
    iso.request_start(t(1));
    iso.request_end(t(1));
    iso.update_memory(t(1), 256 * MIB);
    assert!(
        iso.check(t(1)).is_allowed(),
        "default tenant quota must clear a 256 MiB attribution; got {:?}",
        iso.check(t(1))
    );
}

#[test]
fn default_cap_remains_at_least_one_gib() {
    let q = TenantQuota::default();
    assert!(
        q.max_memory_bytes >= 1024 * MIB,
        "default tenant memory cap must remain >= 1 GiB; got {} bytes",
        q.max_memory_bytes
    );
}
