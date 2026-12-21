// SPDX-License-Identifier: BUSL-1.1

//! Base snapshot creation: writes a physical image of every Data Plane core
//! and of the node-level stores to an object store.
//!
//! A store holds:
//! - `chunks/{id}`: one content-addressed chunk, shared by every base that
//!   lists it. `{id}` is a keyed hash of the plaintext.
//! - `snap-{id:06}-lsn{lsn:020}/manifest.msgpack`: one snapshot. It lists
//!   the chunks of each core image and of the node image, in order, and the
//!   cold-tier segment keys the snapshot relies on.
//!
//! Each image is cut at content-defined boundaries, so an unchanged region
//! yields the chunks an earlier base already stored. A new base uploads only
//! the chunks the store lacks. Its manifest still lists every chunk it needs,
//! so each snapshot restores on its own. `{lsn}` is the lowest per-core
//! replay floor. The manifest is written last, so a snapshot without one is
//! incomplete and is never discovered.
//!
//! ## Creation flow
//!
//! 1. The Control Plane dispatches `MetaOp::CreateSnapshot` to every core.
//!    Each core checkpoints every engine, captures its files, and answers
//!    with an encoded [`CoreSnapshot`](crate::data::snapshot::CoreSnapshot).
//! 2. The Control Plane captures the node-level redb images
//!    (`storage::snapshot_node::capture_shared_state`) and lists the cold
//!    segments ([`list_cold_segments`]).
//! 3. [`BasePlan::new`] cuts every image into chunks. The caller pins the
//!    chunk ids, and [`write_base_snapshot`] writes the missing chunks, then
//!    the manifest.
//!
//! ## LSN bounds
//!
//! Each core states the records its files hold as a replay stamp. The
//! manifest records the lowest and highest per-core floor, and
//! `applied_high_lsn`: the highest LSN whose effect any core's files include.
//! A point-in-time restore picks a base whose `applied_high_lsn` is at or
//! below its target, so the base never holds a write after the target.
//!
//! ## Storage backend
//!
//! All I/O goes through `Arc<dyn ObjectStore>`. With the `LocalFileSystem`
//! backend (default when no endpoint is configured) this is equivalent to the
//! former `std::fs` path. With an `AmazonS3` backend, data is written to S3.

use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::AtomicU64;

use object_store::aws::AmazonS3Builder;
use object_store::local::LocalFileSystem;
use object_store::path::Path as ObjectPath;
use object_store::{ObjectStore, ObjectStoreExt};
use tracing::info;

use crate::storage::snapshot::SnapshotMeta;

mod cdc;
mod chunk_id;
mod chunks;
mod create;
mod load;
mod object_envelope;
mod plan;
pub use cdc::CdcParams;
pub use chunks::{CHUNK_DIR, ChunkRef, ChunkUploads, chunk_path, delete_chunk, list_chunk_ids};
#[cfg(test)]
pub(crate) use create::create_base_snapshot_with;
pub use create::{WrittenBase, create_base_snapshot, list_cold_segments, write_base_snapshot};
pub use load::{
    discover_snapshots, load_core_snapshot, load_manifest, load_node_snapshot, rebuild_catalog,
};
pub use plan::BasePlan;

/// The manifest object name inside a snapshot prefix.
const MANIFEST_OBJECT: &str = "manifest.msgpack";

/// The lowest id this process can hand out next. Raised past every id the
/// store holds each time a snapshot starts.
static SNAPSHOT_ID_COUNTER: AtomicU64 = AtomicU64::new(1);

/// The object key of a snapshot's manifest.
pub fn manifest_key(prefix: &str) -> ObjectPath {
    ObjectPath::from(format!("{prefix}/{MANIFEST_OBJECT}"))
}

/// Configuration for the snapshot storage layer.
#[derive(Debug, Clone)]
pub struct SnapshotStorageConfig {
    /// S3-compatible endpoint URL. Empty = local filesystem.
    pub endpoint: String,
    /// Bucket name.
    pub bucket: String,
    /// Prefix path within the bucket.
    pub prefix: String,
    /// Access key (empty = IAM role / instance credentials).
    pub access_key: String,
    /// Secret key.
    pub secret_key: String,
    /// Region (required for AWS S3; ignored by most S3-compatible stores).
    pub region: String,
    /// Local directory for snapshot storage (used when endpoint is empty).
    pub local_dir: Option<PathBuf>,
}

/// Build an `ObjectStore` from a `SnapshotStorageConfig`.
///
/// When `endpoint` is empty, uses `LocalFileSystem` backed by `local_dir`
/// (or `data_dir/snapshots` if `local_dir` is unset). Every key lives under
/// `config.prefix` inside that store.
pub fn build_snapshot_store(
    config: &SnapshotStorageConfig,
    data_dir: &std::path::Path,
) -> crate::Result<Arc<dyn ObjectStore>> {
    let store = build_object_store(
        &config.endpoint,
        &config.bucket,
        &config.region,
        &config.access_key,
        &config.secret_key,
        config
            .local_dir
            .as_deref()
            .unwrap_or(&data_dir.join("snapshots")),
        "snapshot",
    )?;
    let prefix = config.prefix.trim_matches('/');
    if prefix.is_empty() {
        return Ok(store);
    }
    Ok(Arc::new(object_store::prefix::PrefixStore::new(
        store,
        ObjectPath::from(prefix),
    )))
}

/// Shared helper: construct an `ObjectStore` from endpoint / S3 credentials or
/// fall back to `LocalFileSystem` when the endpoint is empty.
fn build_object_store(
    endpoint: &str,
    bucket: &str,
    region: &str,
    access_key: &str,
    secret_key: &str,
    local_dir: &std::path::Path,
    label: &str,
) -> crate::Result<Arc<dyn ObjectStore>> {
    if endpoint.is_empty() {
        // no-objectstore: bootstrap for the LocalFileSystem ObjectStore backend; the store cannot create its own root.
        std::fs::create_dir_all(local_dir).map_err(crate::Error::Io)?;
        let store =
            LocalFileSystem::new_with_prefix(local_dir).map_err(|e| crate::Error::Storage {
                engine: label.into(),
                detail: format!("local {label} storage init: {e}"),
            })?;
        Ok(Arc::new(store))
    } else {
        let mut builder = AmazonS3Builder::new()
            .with_endpoint(endpoint)
            .with_bucket_name(bucket)
            .with_region(region)
            .with_allow_http(endpoint.starts_with("http://"));
        if !access_key.is_empty() {
            builder = builder
                .with_access_key_id(access_key)
                .with_secret_access_key(secret_key);
        }
        let s3 = builder.build().map_err(|e| crate::Error::Storage {
            engine: label.into(),
            detail: format!("S3 {label} client init: {e}"),
        })?;
        Ok(Arc::new(s3))
    }
}

/// Snapshot manifest: stored as `manifest.msgpack` inside the snapshot prefix.
#[derive(
    Debug,
    Clone,
    serde::Serialize,
    serde::Deserialize,
    zerompk::ToMessagePack,
    zerompk::FromMessagePack,
)]
pub struct SnapshotManifest {
    /// Snapshot metadata.
    pub meta: SnapshotMeta,
    /// The chunks of each core's image, indexed by core ID.
    pub core_chunks: Vec<Vec<ChunkRef>>,
    /// The chunks of the node-level image.
    pub node_chunks: Vec<ChunkRef>,
    /// Cold-tier object keys the snapshot relies on. They are referenced,
    /// not copied: they already live in object storage.
    pub cold_segments: Vec<String>,
    /// Number of cores that contributed to this snapshot.
    pub num_cores: usize,
    /// The metadata group's applied index the node image's catalogs hold,
    /// `0` with no cluster.
    pub metadata_applied_index: u64,
    /// No catalog entry of the node image lies above this metadata index.
    pub metadata_captured_index: u64,
    /// The metadata timeline the node image's catalogs belong to.
    pub metadata_timeline: u64,
}

impl SnapshotManifest {
    /// Every chunk id the snapshot lists. An id listed twice appears twice.
    pub fn chunk_ids(&self) -> impl Iterator<Item = &str> {
        self.core_chunks
            .iter()
            .flatten()
            .chain(&self.node_chunks)
            .map(|chunk| chunk.id.as_str())
    }
}

/// Build the prefix for a specific snapshot (relative to the store root).
fn snapshot_prefix(snapshot_id: u64, lsn: u64) -> String {
    format!("snap-{snapshot_id:06}-lsn{lsn:020}")
}

/// The snapshot id a prefix built by [`snapshot_prefix`] names.
fn parse_snapshot_id(prefix: &str) -> Option<u64> {
    let (id, _) = prefix.strip_prefix("snap-")?.split_once("-lsn")?;
    id.parse().ok()
}

/// Delete a snapshot and all its objects from the object store.
///
/// The manifest goes first: a prefix without one is never discovered, so a
/// deletion cut short leaves unreachable chunks, never a manifest naming
/// missing ones. A later deletion of the same prefix removes the rest.
pub async fn delete_snapshot(store: &Arc<dyn ObjectStore>, prefix: &str) -> crate::Result<()> {
    use futures::TryStreamExt;

    match store.delete(&manifest_key(prefix)).await {
        Ok(()) | Err(object_store::Error::NotFound { .. }) => {}
        Err(e) => {
            return Err(crate::Error::Storage {
                engine: "snapshot".into(),
                detail: format!("delete {}: {e}", manifest_key(prefix)),
            });
        }
    }

    let list_prefix = ObjectPath::from(format!("{prefix}/"));
    let objects: Vec<_> = store
        .list(Some(&list_prefix))
        .try_collect()
        .await
        .map_err(|e| crate::Error::Storage {
            engine: "snapshot".into(),
            detail: format!("list objects for deletion: {e}"),
        })?;

    for obj in objects {
        store
            .delete(&obj.location)
            .await
            .map_err(|e| crate::Error::Storage {
                engine: "snapshot".into(),
                detail: format!("delete {}: {e}", obj.location),
            })?;
    }

    info!(prefix = %prefix, "snapshot deleted");
    Ok(())
}

#[cfg(test)]
#[path = "snapshot_writer_tests.rs"]
mod tests;
