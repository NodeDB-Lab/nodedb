use super::super::types::SurrogateAssigner;
use nodedb_types::{DatabaseId, Surrogate, TenantId};
use std::sync::{Arc, RwLock};

use crate::control::security::credential::CredentialStore;
use crate::control::surrogate::registry::SurrogateRegistry;
use crate::control::surrogate::wal_appender::{NoopWalAppender, SurrogateWalAppender};

fn open_test() -> (tempfile::TempDir, Arc<SurrogateAssigner>) {
    let dir = tempfile::tempdir().unwrap();
    let credentials = Arc::new(CredentialStore::open(&dir.path().join("system.redb")).unwrap());
    let reg = Arc::new(RwLock::new(SurrogateRegistry::new()));
    let wal: Arc<dyn SurrogateWalAppender> = Arc::new(NoopWalAppender);
    let a = Arc::new(SurrogateAssigner::new(reg, credentials, wal));
    (dir, a)
}

const T0: TenantId = TenantId::new(0);

#[tokio::test]
async fn assign_is_idempotent_for_same_pk() {
    let (_dir, a) = open_test();
    let s1 = a
        .assign(
            nodedb_types::CollectionKey::from_bare(DatabaseId::DEFAULT, "users"),
            T0,
            b"alice",
        )
        .await
        .unwrap();
    let s2 = a
        .assign(
            nodedb_types::CollectionKey::from_bare(DatabaseId::DEFAULT, "users"),
            T0,
            b"alice",
        )
        .await
        .unwrap();
    assert_eq!(s1, s2);
    assert_eq!(s1, Surrogate::new(1));
}

#[tokio::test]
async fn assign_distinct_tenants_do_not_collide() {
    let (_dir, a) = open_test();
    let t1 = TenantId::new(1);
    let t2 = TenantId::new(2);
    let s1 = a
        .assign(
            nodedb_types::CollectionKey::from_bare(DatabaseId::DEFAULT, "users"),
            t1,
            b"alice",
        )
        .await
        .unwrap();
    let s2 = a
        .assign(
            nodedb_types::CollectionKey::from_bare(DatabaseId::DEFAULT, "users"),
            t2,
            b"alice",
        )
        .await
        .unwrap();
    assert_ne!(s1, s2);
}

#[tokio::test]
async fn assign_distinct_pks_returns_distinct_surrogates() {
    let (_dir, a) = open_test();
    let s1 = a
        .assign(
            nodedb_types::CollectionKey::from_bare(DatabaseId::DEFAULT, "users"),
            T0,
            b"alice",
        )
        .await
        .unwrap();
    let s2 = a
        .assign(
            nodedb_types::CollectionKey::from_bare(DatabaseId::DEFAULT, "users"),
            T0,
            b"bob",
        )
        .await
        .unwrap();
    assert_ne!(s1, s2);
}

#[tokio::test]
async fn assign_writes_reverse_binding() {
    let (_dir, a) = open_test();
    let s = a
        .assign(
            nodedb_types::CollectionKey::from_bare(DatabaseId::DEFAULT, "users"),
            T0,
            b"alice",
        )
        .await
        .unwrap();
    let cat = a.credential_store.catalog();
    assert_eq!(
        cat.get_pk_for_surrogate(
            nodedb_types::CollectionKey::from_bare(DatabaseId::DEFAULT, "users"),
            T0,
            s
        )
        .unwrap(),
        Some(b"alice".to_vec())
    );
}

#[tokio::test]
async fn assign_persists_hwm_at_flush_threshold() {
    let (_dir, a) = open_test();
    // Allocate up to and across the 1024 ops threshold.
    let n = crate::control::surrogate::registry::FLUSH_OPS_THRESHOLD as usize;
    for i in 0..n {
        let pk = format!("u{i}");
        let _ = a
            .assign(
                nodedb_types::CollectionKey::from_bare(DatabaseId::DEFAULT, "users"),
                T0,
                pk.as_bytes(),
            )
            .await
            .unwrap();
    }
    // Either threshold (1024 ops or 200 ms elapsed) can fire
    // first; assert only that the catalog persisted *some*
    // checkpoint inside the (0, n] band.
    let cat = a.credential_store.catalog();
    let persisted = cat.get_surrogate_hwm().unwrap();
    assert!(persisted > 0 && persisted <= n as u32);
}
