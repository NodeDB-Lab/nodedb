use super::*;
use crate::storage::cold_query::read_parquet_with_predicate;

#[tokio::test]
async fn local_encode_and_download() {
    let dir = tempfile::tempdir().unwrap();
    let config = ColdStorageConfig {
        local_dir: Some(dir.path().to_path_buf()),
        ..Default::default()
    };
    let cold = ColdStorage::new(config).unwrap();

    let rows = vec![
        ("d1".into(), serde_json::json!({"name": "alice", "age": 30})),
        ("d2".into(), serde_json::json!({"name": "bob", "age": 25})),
    ];
    let path = cold
        .encode_and_upload("users", 0, 1, &rows, 100, 200)
        .await
        .unwrap();

    assert!(path.contains("users"));
    assert!(path.ends_with(".parquet"));
    assert_eq!(cold.files_uploaded(), 1);

    // Download and verify.
    let bytes = cold.download_parquet(&path).await.unwrap();
    let batches = read_parquet_with_predicate(&bytes, &[]).unwrap();
    assert!(!batches.is_empty());
    assert_eq!(batches[0].num_rows(), 2);
}

#[tokio::test]
async fn projected_read() {
    let dir = tempfile::tempdir().unwrap();
    let config = ColdStorageConfig {
        local_dir: Some(dir.path().to_path_buf()),
        ..Default::default()
    };
    let cold = ColdStorage::new(config).unwrap();

    let rows = vec![(
        "d1".into(),
        serde_json::json!({"name": "alice", "score": 95.5, "rank": 1}),
    )];
    let path = cold
        .encode_and_upload("results", 0, 1, &rows, 1, 1)
        .await
        .unwrap();

    let bytes = cold.download_parquet(&path).await.unwrap();
    let batches = read_parquet_with_predicate(&bytes, &["name".into()]).unwrap();
    assert_eq!(batches[0].num_columns(), 1); // Only "name" projected.
}

// ── SSE configuration path tests ──────────────────────────────────────

/// Verify that `ColdStorageConfig` with `SseMode::Kms` round-trips through
/// `ColdStorage::new` on the local filesystem path (no S3 call; SSE config
/// is stored on the builder but not sent without a real S3 endpoint).
/// The test asserts: the config field is preserved, local-path construction
/// succeeds, and no panic or error occurs from the SSE wiring code path.
#[tokio::test]
async fn sse_kms_config_stored_on_local_path() {
    let dir = tempfile::tempdir().unwrap();
    let config = ColdStorageConfig {
        local_dir: Some(dir.path().to_path_buf()),
        sse_mode: Some(SseMode::Kms {
            key_id: Some("arn:aws:kms:us-east-1:123456789012:key/mrk-test0000".into()),
        }),
        ..Default::default()
    };
    // Local filesystem path does not consult sse_mode (no S3 builder is
    // constructed). Verify: config field is as set, ColdStorage::new ok.
    assert!(matches!(config.sse_mode, Some(SseMode::Kms { ref key_id }) if key_id.is_some()));
    let cold = ColdStorage::new(config).unwrap();
    assert_eq!(cold.files_uploaded(), 0);
}

/// Verify that `ColdStorageConfig` with `SseMode::Aes256` round-trips
/// through the config path without errors.
#[test]
fn sse_aes256_config_roundtrip() {
    let cfg = ColdStorageConfig {
        sse_mode: Some(SseMode::Aes256),
        ..Default::default()
    };
    assert_eq!(cfg.sse_mode, Some(SseMode::Aes256));
}

/// Verify that the `SseMode::Kms` variant with no key ID is distinct from
/// one with a key ID, and that `None` sse_mode is the default.
#[test]
fn sse_mode_default_is_none() {
    let cfg = ColdStorageConfig::default();
    assert!(cfg.sse_mode.is_none(), "default sse_mode must be None");

    let kms_no_key = SseMode::Kms { key_id: None };
    let kms_with_key = SseMode::Kms {
        key_id: Some("arn:aws:kms:us-east-1:000:key/test".into()),
    };
    assert_ne!(kms_no_key, kms_with_key);
    assert_ne!(kms_no_key, SseMode::Aes256);
}

#[test]
fn schema_covers_every_row() {
    let rows = vec![
        ("d1".into(), serde_json::json!({"n": 1, "s": null})),
        (
            "d2".into(),
            serde_json::json!({"n": 2.5, "s": 7, "late": "x"}),
        ),
    ];
    let batch = rows_to_batch(&rows).unwrap();
    let schema = batch.schema();
    let type_of = |name: &str| schema.field_with_name(name).unwrap().data_type().clone();
    assert_eq!(type_of("n"), DataType::Float64);
    assert_eq!(type_of("s"), DataType::Int64);
    assert_eq!(type_of("late"), DataType::Utf8);
}
