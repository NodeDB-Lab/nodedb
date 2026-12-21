use super::*;
use crate::storage::cold::{ColdStorageConfig, ParquetCompression};
use object_store::ObjectStoreExt;

#[tokio::test]
async fn forged_sseg_framing_is_not_uploaded_or_deleted() {
    let local = tempfile::tempdir().expect("local segment directory");
    let cold_dir = tempfile::tempdir().expect("cold object directory");
    let path = local.path().join("forged.seg");
    let mut forged = vec![0u8; 36 + nodedb_wal::crypto::AUTH_TAG_SIZE];
    forged[..4].copy_from_slice(b"SSEG");
    forged[4..6].copy_from_slice(&1u16.to_le_bytes());
    std::fs::write(&path, forged).expect("write forged envelope");

    let cold = crate::storage::cold::ColdStorage::new(ColdStorageConfig {
        local_dir: Some(cold_dir.path().to_path_buf()),
        compression: ParquetCompression::Zstd,
        ..ColdStorageConfig::default()
    })
    .expect("cold storage");
    let key =
        nodedb_wal::crypto::WalEncryptionKey::from_bytes(&[0xA5; 32]).expect("test encryption key");

    assert!(
        upload_raw_segment(&cold, &path, "segments/forged.seg", &key)
            .await
            .is_err()
    );
    assert!(path.exists(), "forged source must not be deleted");
    let object = object_store::path::Path::from("segments/forged.seg");
    assert!(cold.object_store().head(&object).await.is_err());
}

#[tokio::test]
async fn a_pinned_key_is_never_overwritten_until_its_base_is_retired() {
    use crate::control::pitr::ColdPins;
    use crate::storage::segment::{SegmentFooter, encrypt_untrusted_segment_bytes};
    use crate::types::Lsn;

    let segments = tempfile::tempdir().expect("local segment directory");
    let cold_dir = tempfile::tempdir().expect("cold object directory");
    let key =
        nodedb_wal::crypto::WalEncryptionKey::from_bytes(&[0xA5; 32]).expect("test encryption key");
    let footer = SegmentFooter::new("n", 0, Lsn::new(1), Lsn::new(1));
    let bytes = encrypt_untrusted_segment_bytes(b"new", &footer, &key).expect("encrypt");
    let local = segments.path().join("s.seg");
    std::fs::write(&local, &bytes).expect("write segment");

    let cold = crate::storage::cold::ColdStorage::new(ColdStorageConfig {
        local_dir: Some(cold_dir.path().to_path_buf()),
        ..ColdStorageConfig::default()
    })
    .expect("cold storage");
    let object = object_store::path::Path::from("p/segments/s.seg");
    cold.object_store()
        .put(
            &object,
            object_store::PutPayload::from_static(b"referenced"),
        )
        .await
        .expect("seed object");
    let pins = tokio::sync::RwLock::new(ColdPins::default());
    pins.write()
        .await
        .pin("snap-1", vec!["p/segments/s.seg".to_string()]);

    run_tier_cycle_at(&cold, segments.path(), Duration::ZERO, "p/", &key, &pins).await;
    let kept = cold.object_store().get(&object).await.expect("get");
    assert_eq!(kept.bytes().await.expect("bytes").as_ref(), b"referenced");
    assert!(
        local.exists(),
        "the local copy stays while the key is pinned"
    );

    pins.write().await.unpin("snap-1");
    run_tier_cycle_at(&cold, segments.path(), Duration::ZERO, "p/", &key, &pins).await;
    let replaced = cold.object_store().get(&object).await.expect("get");
    assert_eq!(
        replaced.bytes().await.expect("bytes").as_ref(),
        bytes.as_slice()
    );
    assert!(!local.exists(), "the local copy goes once the upload lands");
}
