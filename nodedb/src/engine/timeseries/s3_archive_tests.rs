use super::*;

#[test]
fn default_config() {
    let cfg = S3ArchiveConfig::default();
    assert_eq!(cfg.bucket, "nodedb-archive");
    assert!(cfg.endpoint.is_none());
}

#[test]
fn build_store_with_custom_endpoint() {
    // This tests that the builder accepts MinIO-style endpoints.
    // Actual connection would fail without a running MinIO instance.
    let cfg = S3ArchiveConfig {
        endpoint: Some("http://localhost:9000".into()),
        access_key_id: Some("minioadmin".into()),
        secret_access_key: Some("minioadmin".into()),
        ..Default::default()
    };
    let store = build_object_store(&cfg);
    assert!(
        store.is_ok(),
        "should build with custom endpoint: {store:?}"
    );
}
