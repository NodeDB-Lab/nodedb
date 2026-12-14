// SPDX-License-Identifier: BUSL-1.1

//! L2 cold storage: Parquet encoding + S3-compatible object store.
//!
//! Cold L1 data is encoded as Parquet files and uploaded to any
//! S3-compatible object store (AWS S3, MinIO, Bunny, R2, B2, GCS).
//!
//! **Not vendor-locked**: uses `object_store` crate's generic `ObjectStore`
//! trait. The `AmazonS3Builder::with_endpoint()` method connects to any
//! S3-compatible API — not just AWS.
//!
//! ## Data Flow
//!
//! ```text
//! L1 NVMe segments → Parquet encode → Upload to S3-compatible store
//!                                    → Register in catalog
//!                                    → Query via DataFusion predicate pushdown
//! ```

use std::path::PathBuf;
use std::sync::Arc;

use arrow::array::{ArrayRef, Float64Array, Int64Array, StringArray};
use arrow::datatypes::{DataType, Field, Schema};
use arrow::record_batch::RecordBatch;
use object_store::aws::AmazonS3Builder;
use object_store::local::LocalFileSystem;
use object_store::{ObjectStore, PutPayload};
use parquet::arrow::ArrowWriter;
use parquet::basic::Compression;
use parquet::file::properties::WriterProperties;
use tracing::info;

/// Server-side encryption mode for S3-compatible cold storage.
///
/// Mirrors `config::server::cold_storage::SseMode`; kept here so the
/// storage layer has no dependency on the config crate.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SseMode {
    /// S3-managed AES-256 (`x-amz-server-side-encryption: AES256`).
    Aes256,
    /// AWS KMS-managed keys. `key_id` is the CMK ARN, or `None` for the
    /// bucket's default KMS key.
    Kms { key_id: Option<String> },
}

/// Local cold store directory when neither an endpoint nor `local_dir` is set.
pub const DEFAULT_COLD_LOCAL_DIR: &str = "/tmp/nodedb/cold";

/// Configuration for the cold storage layer.
#[derive(Debug, Clone)]
pub struct ColdStorageConfig {
    /// S3-compatible endpoint URL (e.g., "https://s3.us-east-1.amazonaws.com",
    /// "https://storage.bunnycdn.com", "http://localhost:9000" for MinIO).
    /// Empty = use local filesystem as cold storage (dev/testing).
    pub endpoint: String,
    /// Bucket name (or container name for Azure).
    pub bucket: String,
    /// Prefix path within the bucket (e.g., "nodedb/cold/").
    pub prefix: String,
    /// Access key (empty = use instance credentials / IAM role).
    pub access_key: String,
    /// Secret key.
    pub secret_key: String,
    /// Region (required for AWS S3, ignored by most S3-compatible stores).
    pub region: String,
    /// Local directory for cold storage (used when endpoint is empty).
    pub local_dir: Option<PathBuf>,
    /// Parquet compression algorithm.
    pub compression: ParquetCompression,
    /// Target Parquet row group size.
    pub row_group_size: usize,
    /// Server-side encryption mode for S3-compatible object stores.
    /// `None` = no SSE header sent (rely on bucket default or no encryption).
    pub sse_mode: Option<SseMode>,
}

/// Supported Parquet compression algorithms.
#[derive(Debug, Clone, Copy)]
pub enum ParquetCompression {
    None,
    Snappy,
    Zstd,
    Lz4,
}

impl Default for ColdStorageConfig {
    fn default() -> Self {
        Self {
            endpoint: String::new(),
            bucket: "nodedb-cold".into(),
            prefix: "data/".into(),
            access_key: String::new(),
            secret_key: String::new(),
            region: "us-east-1".into(),
            local_dir: None,
            compression: ParquetCompression::Zstd,
            row_group_size: 65_536,
            sse_mode: None,
        }
    }
}

/// Cold storage client: Parquet encoding + S3-compatible upload.
pub struct ColdStorage {
    config: ColdStorageConfig,
    store: Arc<dyn ObjectStore>,
    /// Total bytes uploaded.
    bytes_uploaded: std::sync::atomic::AtomicU64,
    /// Total files uploaded.
    files_uploaded: std::sync::atomic::AtomicU64,
}

impl ColdStorage {
    /// Create a cold storage client.
    ///
    /// Connects to the configured S3-compatible endpoint, or uses
    /// local filesystem if no endpoint is configured.
    pub fn new(config: ColdStorageConfig) -> crate::Result<Self> {
        let store: Arc<dyn ObjectStore> = if config.endpoint.is_empty() {
            // Local filesystem (dev/testing).
            let dir = config
                .local_dir
                .clone()
                .unwrap_or_else(|| PathBuf::from(DEFAULT_COLD_LOCAL_DIR));
            std::fs::create_dir_all(&dir)?;
            Arc::new(LocalFileSystem::new_with_prefix(&dir).map_err(|e| {
                crate::Error::ColdStorage {
                    detail: format!("local cold storage: {e}"),
                }
            })?)
        } else {
            // S3-compatible object store.
            let mut builder = AmazonS3Builder::new()
                .with_endpoint(&config.endpoint)
                .with_bucket_name(&config.bucket)
                .with_region(&config.region)
                .with_allow_http(config.endpoint.starts_with("http://"));

            if !config.access_key.is_empty() {
                builder = builder
                    .with_access_key_id(&config.access_key)
                    .with_secret_access_key(&config.secret_key);
            }

            match &config.sse_mode {
                Some(SseMode::Aes256) => {
                    // AES256 = SSE-S3 (S3-managed keys).
                    // object_store 0.13 configures SSE-S3 via the "server_side_encryption"
                    // config key with value "AES256". This maps to
                    // `S3EncryptionType::S3` → `x-amz-server-side-encryption: AES256`.
                    use object_store::aws::AmazonS3ConfigKey;
                    let sse_key = "server_side_encryption"
                        .parse::<AmazonS3ConfigKey>()
                        .map_err(|e| crate::Error::ColdStorage {
                            detail: format!(
                                "SSE-S3 config key parse error (object_store version mismatch?): {e}"
                            ),
                        })?;
                    builder = builder.with_config(sse_key, "AES256");
                }
                Some(SseMode::Kms { key_id }) => {
                    let id = key_id.as_deref().unwrap_or("");
                    builder = builder.with_sse_kms_encryption(id);
                }
                None => {}
            }

            let s3 = builder.build().map_err(|e| crate::Error::ColdStorage {
                detail: format!("S3 client init: {e}"),
            })?;
            Arc::new(s3)
        };

        Ok(Self {
            config,
            store,
            bytes_uploaded: std::sync::atomic::AtomicU64::new(0),
            files_uploaded: std::sync::atomic::AtomicU64::new(0),
        })
    }

    /// Encode document rows as a Parquet file and upload to cold storage.
    ///
    /// Returns the object path where the Parquet file was stored.
    pub async fn encode_and_upload(
        &self,
        collection: &str,
        database_id: u64,
        tenant_id: u64,
        rows: &[(String, serde_json::Value)],
        min_lsn: u64,
        max_lsn: u64,
    ) -> crate::Result<String> {
        let batch = rows_to_batch(rows)?;
        let buf = self.encode_parquet(batch).await?;
        let file_size = buf.len();
        let object_path = format!(
            "{}{}/{}/{}/lsn-{}-{}.parquet",
            self.config.prefix, database_id, tenant_id, collection, min_lsn, max_lsn
        );
        self.upload(&object_path, buf).await?;

        info!(
            collection,
            tenant_id,
            min_lsn,
            max_lsn,
            file_size,
            path = %object_path,
            "parquet uploaded to cold storage"
        );

        Ok(object_path)
    }

    /// Write `batch` as one Parquet file. The CPU-intensive compression runs
    /// off the async executor.
    async fn encode_parquet(&self, batch: RecordBatch) -> crate::Result<Vec<u8>> {
        let compression = match self.config.compression {
            ParquetCompression::None => Compression::UNCOMPRESSED,
            ParquetCompression::Snappy => Compression::SNAPPY,
            ParquetCompression::Zstd => Compression::ZSTD(Default::default()),
            ParquetCompression::Lz4 => Compression::LZ4,
        };
        let row_group_size = self.config.row_group_size;

        tokio::task::spawn_blocking(move || {
            let props = WriterProperties::builder()
                .set_compression(compression)
                .set_max_row_group_row_count(Some(row_group_size))
                .build();
            let mut buf: Vec<u8> = Vec::new();
            let mut writer =
                ArrowWriter::try_new(&mut buf, batch.schema(), Some(props)).map_err(|e| {
                    crate::Error::ColdStorage {
                        detail: format!("parquet writer init: {e}"),
                    }
                })?;
            writer
                .write(&batch)
                .map_err(|e| crate::Error::ColdStorage {
                    detail: format!("parquet write: {e}"),
                })?;
            writer.close().map_err(|e| crate::Error::ColdStorage {
                detail: format!("parquet close: {e}"),
            })?;
            Ok::<_, crate::Error>(buf)
        })
        .await
        .map_err(|e| crate::Error::ColdStorage {
            detail: format!("parquet encoding task: {e}"),
        })?
    }

    /// Put `buf` at `object_path` in the object store and count the upload.
    async fn upload(&self, object_path: &str, buf: Vec<u8>) -> crate::Result<()> {
        let file_size = buf.len();
        let path = object_store::path::Path::from(object_path);
        self.store
            .put_opts(
                &path,
                PutPayload::from(buf),
                object_store::PutOptions::default(),
            )
            .await
            .map_err(|e| crate::Error::ColdStorage {
                detail: format!("upload to {object_path}: {e}"),
            })?;
        self.bytes_uploaded
            .fetch_add(file_size as u64, std::sync::atomic::Ordering::Relaxed);
        self.files_uploaded
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        Ok(())
    }

    /// Total bytes uploaded to cold storage.
    pub fn bytes_uploaded(&self) -> u64 {
        self.bytes_uploaded
            .load(std::sync::atomic::Ordering::Relaxed)
    }

    /// Total files uploaded.
    pub fn files_uploaded(&self) -> u64 {
        self.files_uploaded
            .load(std::sync::atomic::Ordering::Relaxed)
    }

    /// Get the underlying object store (for DataFusion registration).
    pub fn object_store(&self) -> Arc<dyn ObjectStore> {
        Arc::clone(&self.store)
    }

    /// Access the object store (used by cold_query module).
    pub(super) fn store(&self) -> Arc<dyn ObjectStore> {
        Arc::clone(&self.store)
    }

    /// The configured key prefix every cold object sits under.
    pub fn prefix(&self) -> &str {
        &self.config.prefix
    }
}

/// One record batch of `rows`: `_id`, then one nullable column per field of
/// any row. A field a row lacks is null.
fn rows_to_batch(rows: &[(String, serde_json::Value)]) -> crate::Result<RecordBatch> {
    if rows.is_empty() {
        return Err(crate::Error::BadRequest {
            detail: "no rows to encode".into(),
        });
    }
    let mut ids: Vec<String> = Vec::with_capacity(rows.len());
    let mut objects = Vec::with_capacity(rows.len());
    let mut field_names: Vec<String> = Vec::new();
    let mut seen = std::collections::HashSet::new();
    for (doc_id, data) in rows {
        let object = data.as_object().ok_or_else(|| crate::Error::ColdStorage {
            detail: format!("row '{doc_id}' is not an object"),
        })?;
        for name in object.keys() {
            if seen.insert(name.as_str()) {
                field_names.push(name.clone());
            }
        }
        ids.push(doc_id.clone());
        objects.push(object);
    }

    let mut fields = vec![Field::new("_id", DataType::Utf8, false)];
    let mut arrays: Vec<ArrayRef> = vec![Arc::new(StringArray::from(ids))];
    for name in &field_names {
        let values: Vec<serde_json::Value> = objects
            .iter()
            .map(|object| object.get(name).cloned().unwrap_or(serde_json::Value::Null))
            .collect();
        let data_type = column_type(&values);
        arrays.push(column_array(&data_type, &values));
        fields.push(Field::new(name, data_type, true));
    }
    RecordBatch::try_new(Arc::new(Schema::new(fields)), arrays).map_err(|e| {
        crate::Error::ColdStorage {
            detail: format!("build RecordBatch: {e}"),
        }
    })
}

/// The type that holds every non-null value of a column: `Int64` for
/// integers, `Float64` for integers beside floats, `Utf8` for anything else
/// and for an all-null column.
fn column_type(values: &[serde_json::Value]) -> DataType {
    let mut widest = None;
    for value in values {
        let next = match value {
            serde_json::Value::Null => continue,
            serde_json::Value::Number(n) if n.is_i64() => DataType::Int64,
            serde_json::Value::Number(n) if n.is_f64() => DataType::Float64,
            _ => return DataType::Utf8,
        };
        widest = match widest {
            Some(DataType::Float64) => Some(DataType::Float64),
            _ => Some(next),
        };
    }
    widest.unwrap_or(DataType::Utf8)
}

/// One Arrow column of `values` as `data_type`. A value that does not fit the
/// type is null, and a non-string value in a `Utf8` column is its JSON text.
fn column_array(data_type: &DataType, values: &[serde_json::Value]) -> ArrayRef {
    match data_type {
        DataType::Int64 => {
            let vals: Vec<Option<i64>> = values.iter().map(|v| v.as_i64()).collect();
            Arc::new(Int64Array::from(vals))
        }
        DataType::Float64 => {
            let vals: Vec<Option<f64>> = values.iter().map(|v| v.as_f64()).collect();
            Arc::new(Float64Array::from(vals))
        }
        _ => {
            let vals: Vec<Option<String>> = values
                .iter()
                .map(|v| match v {
                    serde_json::Value::String(s) => Some(s.clone()),
                    serde_json::Value::Null => None,
                    other => Some(other.to_string()),
                })
                .collect();
            Arc::new(StringArray::from(vals))
        }
    }
}

#[cfg(test)]
mod tests {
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
}
