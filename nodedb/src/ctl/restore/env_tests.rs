use super::*;

#[test]
fn a_missing_or_empty_target_is_accepted() {
    let dir = tempfile::tempdir().unwrap();
    require_empty_target(&dir.path().join("absent"), &[]).unwrap();
    require_empty_target(dir.path(), &[]).unwrap();
    assert!(
        !dir.path().join("absent").exists(),
        "the check creates nothing"
    );
}

#[test]
fn a_non_empty_target_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::create_dir(dir.path().join("tls")).unwrap();
    require_empty_target(dir.path(), &["tls"]).unwrap();
    std::fs::write(dir.path().join("system.redb"), b"x").unwrap();
    for kept in [&[][..], &["tls"][..]] {
        assert!(matches!(
            require_empty_target(dir.path(), kept),
            Err(RestoreError::Node(
                crate::Error::RestoreTargetNotEmpty { .. }
            ))
        ));
    }
}

#[test]
fn a_store_inside_the_data_directory_is_refused() {
    let data = Path::new("/srv/nodedb");
    assert!(matches!(
        refuse_inside(data, Path::new("/srv/nodedb/snapshots"), "snapshot_storage"),
        Err(RestoreError::StoreInsideDataDir {
            section: "snapshot_storage",
            ..
        })
    ));
    refuse_inside(data, Path::new("/srv/nodedb-snapshots"), "snapshot_storage").unwrap();
}

#[tokio::test]
async fn a_config_without_snapshot_storage_is_refused_before_anything_is_created() {
    let dir = tempfile::tempdir().unwrap();
    let data_dir = dir.path().join("data");
    let mut config = ServerConfig::default();
    config.server.data_dir = data_dir.clone();
    config.encryption = Some(crate::config::server::EncryptionSettings::file(
        dir.path().join("wal.key"),
    ));
    config.cold_storage = Some(
        toml::from_str(&format!(
            "local_dir = \"{}\"",
            dir.path().join("cold").display()
        ))
        .unwrap(),
    );
    assert!(matches!(
        RestoreEnv::from_config(&config, &[]).await,
        Err(RestoreError::StoreInsideDataDir {
            section: "snapshot_storage",
            ..
        })
    ));
    assert!(!data_dir.exists());
}
