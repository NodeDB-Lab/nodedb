use std::sync::Arc;

use super::*;
use crate::bridge::dispatch::Dispatcher;
use crate::control::catalog_entry::post_apply::database;
use crate::control::security::catalog::database_types::{DatabaseDescriptor, DatabaseStatus};
use crate::wal::WalManager;

/// Shared state with a live admission registry.
fn make_state() -> (Arc<SharedState>, tempfile::TempDir) {
    let dir = tempfile::tempdir().expect("tmpdir");
    let wal = Arc::new(WalManager::open_for_testing(&dir.path().join("test.wal")).expect("wal"));
    let (dispatcher, _data_sides) = Dispatcher::new(1, 64);
    let shared = SharedState::new(dispatcher, wal).expect("shared state");
    (shared, dir)
}

fn capped(max_connections: u32) -> QuotaRecord {
    QuotaRecord {
        max_connections,
        ..QuotaRecord::DEFAULT
    }
}

#[test]
fn release_database_scope_clears_database_and_tenant_caps() {
    let (shared, _dir) = make_state();
    let db = DatabaseId::new(9);
    let other = DatabaseId::new(10);
    let tenant = TenantId::new(4);
    put_database(db, &capped(2), &shared);
    put_tenant(db, tenant, &capped(2), &shared);
    put_database(other, &capped(2), &shared);

    release_database_scope(db, &shared);

    let registry = &shared.admission_registry;
    assert_eq!(registry.database_live_connections(db), None);
    assert_eq!(registry.tenant_live_connections(db, tenant), None);
    assert_eq!(registry.database_live_connections(other), Some(0));
}

fn limited(max_storage_bytes: u64) -> QuotaRecord {
    QuotaRecord {
        max_storage_bytes,
        ..QuotaRecord::DEFAULT
    }
}

fn descriptor(id: DatabaseId) -> DatabaseDescriptor {
    DatabaseDescriptor {
        id,
        name: "metrics_db".to_string(),
        status: DatabaseStatus::Active,
        created_at_lsn: 1,
        quota_ref: 0,
        parent_clone: None,
        mirror_origin: None,
        audit_dml: nodedb_types::AuditDmlMode::None,
        idle_session_timeout_secs: 0,
    }
}

#[test]
fn database_put_creates_the_metrics_entry() {
    let (shared, _dir) = make_state();
    let db = DatabaseId::new(21);
    assert!(shared.database_metrics.get(db).is_none());

    database::put(descriptor(db), Arc::clone(&shared));

    assert!(shared.database_metrics.get(db).is_some());
}

#[test]
fn database_delete_removes_the_metrics_entry() {
    let (shared, _dir) = make_state();
    let db = DatabaseId::new(22);
    database::put(descriptor(db), Arc::clone(&shared));

    database::delete(db.as_u64(), Arc::clone(&shared));

    assert!(shared.database_metrics.get(db).is_none());
}

#[test]
fn put_database_sets_the_storage_limit() {
    let (shared, _dir) = make_state();
    let db = DatabaseId::new(23);
    database::put(descriptor(db), Arc::clone(&shared));

    put_database(db, &limited(4096), &shared);

    assert_eq!(shared.database_metrics.storage_limit(db), 4096);
}

#[test]
fn quota_before_database_keeps_the_storage_limit() {
    let (shared, _dir) = make_state();
    let db = DatabaseId::new(24);

    put_database(db, &limited(8192), &shared);
    database::put(descriptor(db), Arc::clone(&shared));

    assert_eq!(shared.database_metrics.storage_limit(db), 8192);
}

#[test]
fn delete_database_resets_the_storage_limit_to_zero() {
    let (shared, _dir) = make_state();
    let db = DatabaseId::new(25);
    put_database(db, &limited(4096), &shared);

    delete_database(db, &shared);

    assert_eq!(shared.database_metrics.storage_limit(db), 0);
    assert!(shared.database_metrics.get(db).is_some());
}

#[test]
fn delete_database_does_not_create_a_metrics_entry() {
    let (shared, _dir) = make_state();
    let db = DatabaseId::new(26);

    delete_database(db, &shared);

    assert!(shared.database_metrics.get(db).is_none());
}

#[test]
fn put_tenant_installs_the_record_into_the_isolation_view() {
    let (shared, _dir) = make_state();
    let db = DatabaseId::new(3);
    let tenant = TenantId::new(11);
    let record = QuotaRecord {
        max_vector_dim: 1536,
        max_graph_depth: 8,
        max_concurrent_requests: 64,
        deactivated_collection_retention_days: Some(14),
        ..QuotaRecord::DEFAULT
    };

    put_tenant(db, tenant, &record, &shared);

    let tenants = shared.tenants.lock().unwrap_or_else(|p| p.into_inner());
    let live = tenants.quota(tenant);
    assert_eq!(live.max_vector_dim, 1536);
    assert_eq!(live.max_graph_depth, 8);
    assert_eq!(live.max_concurrent_requests, 64);
    assert_eq!(live.deactivated_collection_retention_days, Some(14));
}

#[test]
fn delete_tenant_returns_the_isolation_view_to_the_default() {
    let (shared, _dir) = make_state();
    let db = DatabaseId::new(3);
    let tenant = TenantId::new(12);
    put_tenant(
        db,
        tenant,
        &QuotaRecord {
            max_graph_depth: 8,
            ..QuotaRecord::DEFAULT
        },
        &shared,
    );

    delete_tenant(db, tenant, &shared);

    let tenants = shared.tenants.lock().unwrap_or_else(|p| p.into_inner());
    assert_eq!(
        tenants.quota(tenant).max_graph_depth,
        crate::control::security::tenant::TenantQuota::default().max_graph_depth,
        "dropping the row restores the default quota"
    );
}

#[test]
fn release_tenant_scope_clears_that_tenant_in_every_database() {
    let (shared, _dir) = make_state();
    let first = DatabaseId::new(1);
    let second = DatabaseId::new(2);
    let dropped = TenantId::new(7);
    let kept = TenantId::new(8);
    put_tenant(first, dropped, &capped(2), &shared);
    put_tenant(second, dropped, &capped(2), &shared);
    put_tenant(first, kept, &capped(2), &shared);

    release_tenant_scope(dropped, &shared);

    let registry = &shared.admission_registry;
    assert_eq!(registry.tenant_live_connections(first, dropped), None);
    assert_eq!(registry.tenant_live_connections(second, dropped), None);
    assert_eq!(registry.tenant_live_connections(first, kept), Some(0));
}

#[test]
fn put_and_delete_tenant_updates_spill_quota_tracker() {
    let (shared, _dir) = make_state();
    let db = DatabaseId::new(3);
    let tenant = TenantId::new(19);
    let record = QuotaRecord {
        max_spill_bytes: 65_536,
        ..QuotaRecord::DEFAULT
    };

    put_tenant(db, tenant, &record, &shared);
    assert_eq!(shared.spill_quota.effective_limit(tenant), 65_536);

    delete_tenant(db, tenant, &shared);
    assert_eq!(shared.spill_quota.effective_limit(tenant), 0);

    put_tenant(db, tenant, &record, &shared);
    release_tenant_scope(tenant, &shared);
    assert_eq!(shared.spill_quota.effective_limit(tenant), 0);
}
