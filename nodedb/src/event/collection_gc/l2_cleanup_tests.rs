//! The queue drain runs against a full `SharedState`. The catalog-level
//! queue CRUD is tested in `control/security/catalog/l2_cleanup_queue.rs`.

use object_store::PutPayload;
use object_store::memory::InMemory;
use object_store::path::Path;

use super::*;

#[tokio::test]
async fn a_pinned_object_survives_until_its_base_is_retired() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    for key in ["1/2/c/pinned.seg", "1/2/c/free.seg"] {
        store
            .put(&Path::from(key), PutPayload::from_static(b"seg"))
            .await
            .unwrap();
    }
    let pins = tokio::sync::RwLock::new(ColdPins::default());
    pins.write()
        .await
        .pin("snap-1", vec!["1/2/c/pinned.seg".to_string()]);

    let first = delete_prefix(Arc::clone(&store), "1/2/c/", &pins)
        .await
        .unwrap();
    assert_eq!(
        first,
        Reclaimed {
            bytes: 3,
            pinned: 1
        }
    );
    assert!(store.head(&Path::from("1/2/c/pinned.seg")).await.is_ok());
    assert!(store.head(&Path::from("1/2/c/free.seg")).await.is_err());

    pins.write().await.unpin("snap-1");
    let second = delete_prefix(Arc::clone(&store), "1/2/c/", &pins)
        .await
        .unwrap();
    assert_eq!(
        second,
        Reclaimed {
            bytes: 3,
            pinned: 0
        }
    );
    assert!(store.head(&Path::from("1/2/c/pinned.seg")).await.is_err());
}

#[tokio::test]
async fn incomplete_pins_keep_every_object() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    store
        .put(&Path::from("1/2/c/x.seg"), PutPayload::from_static(b"x"))
        .await
        .unwrap();
    let pins = tokio::sync::RwLock::new(ColdPins::from_bases([], false));
    let pass = delete_prefix(Arc::clone(&store), "1/2/c/", &pins)
        .await
        .unwrap();
    assert_eq!(pass.pinned, 1);
    assert!(store.head(&Path::from("1/2/c/x.seg")).await.is_ok());
}
