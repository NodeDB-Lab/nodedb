use std::sync::{Arc, RwLock};

use nodedb_types::{CollectionKey, DatabaseId, TenantId};

use super::super::types::SurrogateAssigner;
use crate::control::security::credential::CredentialStore;
use crate::control::surrogate::registry::SurrogateRegistry;
use crate::control::surrogate::wal_appender::{NoopWalAppender, SurrogateWalAppender};

fn open_test() -> (tempfile::TempDir, SurrogateAssigner) {
    let dir = tempfile::tempdir().unwrap();
    let credentials = Arc::new(CredentialStore::open(&dir.path().join("system.redb")).unwrap());
    let registry = Arc::new(RwLock::new(SurrogateRegistry::new()));
    let wal: Arc<dyn SurrogateWalAppender> = Arc::new(NoopWalAppender);
    (dir, SurrogateAssigner::new(registry, credentials, wal))
}

const T0: TenantId = TenantId::new(0);

#[tokio::test]
async fn draws_bind_their_identity() {
    let (_dir, assigner) = open_test();
    let key = CollectionKey::from_bare(DatabaseId::DEFAULT, "rows");

    let (fresh, identity) = assigner.assign_fresh(key, T0).await.unwrap();
    assert_eq!(
        assigner.lookup_bound(key, T0, identity.as_bytes()).unwrap(),
        Some(fresh)
    );

    let anonymous = assigner.assign_anonymous(key, T0).await.unwrap();
    assert_ne!(anonymous, fresh);
    assert_eq!(
        assigner
            .lookup_bound(key, T0, &anonymous.as_u32().to_be_bytes())
            .unwrap(),
        Some(anonymous)
    );

    let candidate = assigner.mint_candidate().await.unwrap();
    assert_ne!(candidate, anonymous);
    let (next_fresh, _) = assigner.assign_fresh(key, T0).await.unwrap();
    assert_ne!(next_fresh, candidate);
}

/// An async draw on an empty cluster batch waits for the refill to install
/// the next batch, then draws from it.
#[tokio::test]
async fn async_draw_awaits_the_installed_batch() {
    let dir = tempfile::tempdir().unwrap();
    let credentials = Arc::new(CredentialStore::open(&dir.path().join("system.redb")).unwrap());
    let registry = Arc::new(RwLock::new(SurrogateRegistry::from_persisted_cluster(0, 0)));
    let wal: Arc<dyn SurrogateWalAppender> = Arc::new(NoopWalAppender);
    let assigner = Arc::new(SurrogateAssigner::new(registry, credentials, wal));

    let drawer = Arc::clone(&assigner);
    let draw = tokio::spawn(async move {
        let key = CollectionKey::from_bare(DatabaseId::DEFAULT, "rows");
        drawer.assign_anonymous(key, T0).await
    });
    for _ in 0..8 {
        tokio::task::yield_now().await;
    }
    assert!(!draw.is_finished(), "no batch is installed yet");

    let _waiter = assigner.await_reservation_for_test(9);
    assigner.complete_reservation(9, 100, 116);
    let drawn = draw.await.unwrap().unwrap();
    assert!((100..116).contains(&drawn.as_u32()));
}
