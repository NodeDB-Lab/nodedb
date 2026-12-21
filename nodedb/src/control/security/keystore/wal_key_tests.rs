use super::*;

#[cfg(unix)]
#[tokio::test]
async fn a_key_file_is_the_default_source() {
    use std::os::unix::fs::PermissionsExt as _;
    let dir = tempfile::tempdir().expect("tempdir");
    let path = dir.path().join("wal.key");
    std::fs::write(&path, [0x24u8; 32]).expect("write key");
    std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600)).expect("restrict key");
    let key = load_wal_key(
        &EncryptionSettings::file(path),
        Arc::new(EgressPolicy::strict()),
    )
    .await
    .expect("the file key loads");
    let expected = nodedb_wal::crypto::WalEncryptionKey::with_epoch(&[0x24u8; 32], [0u8; 4]);
    let sealed = expected
        .encrypt_aad(1, b"header", b"payload")
        .expect("encrypt with the expected key");
    let opened = key
        .decrypt_aad(&[0u8; 4], 1, b"header", &sealed)
        .expect("the loaded key opens what the file key sealed");
    assert_eq!(opened, b"payload");
}

#[tokio::test]
async fn a_settings_block_with_no_source_is_refused() {
    let empty = EncryptionSettings {
        key_path: None,
        key_derivation: None,
    };
    let refused = load_wal_key(&empty, Arc::new(EgressPolicy::strict())).await;
    assert!(
        refused
            .err()
            .is_some_and(|e| e.to_string().contains("[encryption]"))
    );
}
