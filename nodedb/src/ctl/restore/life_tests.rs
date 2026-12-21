use object_store::memory::InMemory;
use object_store::{ObjectStoreExt, PutPayload};

use super::*;

#[tokio::test]
async fn incarnations_are_the_directories_under_the_node_id() {
    let root: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    for key in [
        "3/aaa/snap-1/manifest.msgpack",
        "3/bbb/snap-2/x",
        "31/ccc/snap-3/x",
    ] {
        root.put(&ObjectPath::from(key), PutPayload::from_static(b"1"))
            .await
            .unwrap();
    }
    assert_eq!(list_incarnations(&root, 3).await.unwrap(), ["aaa", "bbb"]);
    assert!(list_incarnations(&root, 4).await.unwrap().is_empty());
}

#[tokio::test]
async fn a_node_without_bases_is_a_typed_error() {
    let root: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let key = nodedb_wal::crypto::WalEncryptionKey::from_bytes(&[1; 32]).unwrap();
    assert!(matches!(
        choose_life(&root, &key, 7, None).await,
        Err(RestoreError::NoBaseSnapshots { node_id: 7 })
    ));
    assert!(matches!(
        choose_life(&root, &key, 7, Some("abc")).await,
        Err(RestoreError::UnknownIncarnation { .. })
    ));
}
