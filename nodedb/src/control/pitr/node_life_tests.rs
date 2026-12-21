use object_store::memory::InMemory;
use object_store::path::Path as ObjectPath;
use object_store::{ObjectStoreExt, PutPayload};

use super::*;

#[tokio::test]
async fn the_snapshot_store_writes_under_the_node_life_directory() {
    let dir = tempfile::tempdir().unwrap();
    let life = NodeLife::resolve(7, dir.path().to_path_buf())
        .await
        .unwrap();
    let again = NodeLife::resolve(7, dir.path().to_path_buf())
        .await
        .unwrap();
    assert_eq!(life, again, "the incarnation is stable across calls");

    let root: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    life.snapshot_store(&root)
        .put(&ObjectPath::from("snap/x"), PutPayload::from_static(b"1"))
        .await
        .unwrap();
    let full = format!("7/{}/snap/x", life.incarnation.as_str());
    assert!(root.head(&ObjectPath::from(full)).await.is_ok());
}
