// SPDX-License-Identifier: BUSL-1.1

//! Writing a base snapshot: the chunks the store lacks, then the manifest
//! that commits them.

use std::collections::HashSet;
use std::sync::Arc;
use std::sync::atomic::Ordering;

use futures::TryStreamExt;
use object_store::path::Path as ObjectPath;
use object_store::{ObjectStore, ObjectStoreExt, PutMode, PutPayload};
use tracing::info;

use super::cdc::CdcParams;
use super::chunks::{ChunkUploads, ChunkWrite, put_missing_chunks};
use super::object_envelope::{ObjectContext, SNAPSHOT_MANIFEST_KIND, encrypt_snapshot_object};
use super::plan::BasePlan;
use super::{
    SNAPSHOT_ID_COUNTER, SnapshotManifest, manifest_key, parse_snapshot_id, snapshot_prefix,
};
use crate::data::snapshot::NodeSnapshot;
use crate::storage::snapshot::{SNAPSHOT_FORMAT_VERSION, SnapshotKind, SnapshotMeta};
use crate::types::Lsn;

/// A base the store now holds.
#[derive(Debug, Clone)]
pub struct WrittenBase {
    pub meta: SnapshotMeta,
    /// The snapshot prefix, e.g. `snap-000001-lsn00000000000000000100`.
    pub prefix: String,
    pub uploads: ChunkUploads,
}

/// The next snapshot id: above every id in the store and every id this
/// process has handed out.
///
/// The store is the record of which ids exist, so ids stay unique across
/// restarts without a separate counter file and without trusting the clock.
/// Two processes writing one store at the same moment can still pick the same
/// id; [`refuse_existing_prefix`] and the create-only manifest write refuse
/// the second.
async fn next_snapshot_id(store: &Arc<dyn ObjectStore>) -> crate::Result<u64> {
    let listed = store
        .list_with_delimiter(None)
        .await
        .map_err(|e| crate::Error::Storage {
            engine: "snapshot".into(),
            detail: format!("list snapshot prefixes to pick an id: {e}"),
        })?;
    let floor = listed
        .common_prefixes
        .iter()
        .filter_map(|p| parse_snapshot_id(p.as_ref().trim_end_matches('/')))
        .max()
        .map_or(1, |max| max.saturating_add(1));
    let mut current = SNAPSHOT_ID_COUNTER.load(Ordering::SeqCst);
    loop {
        let id = current.max(floor);
        match SNAPSHOT_ID_COUNTER.compare_exchange(
            current,
            id.saturating_add(1),
            Ordering::SeqCst,
            Ordering::SeqCst,
        ) {
            Ok(_) => return Ok(id),
            Err(actual) => current = actual,
        }
    }
}

/// Refuse a prefix that already holds any object: a new snapshot never
/// writes into another one's objects.
pub(super) async fn refuse_existing_prefix(
    store: &Arc<dyn ObjectStore>,
    prefix: &str,
) -> crate::Result<()> {
    let list_prefix = ObjectPath::from(format!("{prefix}/"));
    let existing = store
        .list_with_delimiter(Some(&list_prefix))
        .await
        .map_err(|e| crate::Error::Storage {
            engine: "snapshot".into(),
            detail: format!("list {list_prefix}: {e}"),
        })?;
    if !existing.objects.is_empty() || !existing.common_prefixes.is_empty() {
        return Err(crate::Error::Storage {
            engine: "snapshot".into(),
            detail: format!(
                "snapshot prefix {prefix} already holds objects; refusing to overwrite it"
            ),
        });
    }
    Ok(())
}

/// Write the manifest only if none exists at `key`.
///
/// A store without conditional writes gets a presence check and a plain put.
/// The prefix was checked empty before the chunks went in, so only a
/// concurrent writer of the same id can slip between the two.
pub(super) async fn put_manifest_once(
    store: &Arc<dyn ObjectStore>,
    key: &ObjectPath,
    payload: Vec<u8>,
) -> crate::Result<()> {
    let refused = |detail: String| crate::Error::Storage {
        engine: "snapshot".into(),
        detail,
    };
    match store
        .put_opts(
            key,
            PutPayload::from(payload.clone()),
            PutMode::Create.into(),
        )
        .await
    {
        Ok(_) => Ok(()),
        Err(object_store::Error::AlreadyExists { .. }) => Err(refused(format!(
            "snapshot manifest {key} already exists; refusing to overwrite it"
        ))),
        Err(
            object_store::Error::NotImplemented { .. } | object_store::Error::NotSupported { .. },
        ) => {
            if store.head(key).await.is_ok() {
                return Err(refused(format!(
                    "snapshot manifest {key} already exists; refusing to overwrite it"
                )));
            }
            store
                .put(key, PutPayload::from(payload))
                .await
                .map(|_| ())
                .map_err(|e| refused(format!("put {key}: {e}")))
        }
        Err(e) => Err(refused(format!("put {key}: {e}"))),
    }
}

/// List the cold-tier segment keys under `{prefix}segments/` in `cold`, so a
/// base snapshot can reference them.
pub async fn list_cold_segments(
    cold: &Arc<dyn ObjectStore>,
    prefix: &str,
) -> crate::Result<Vec<String>> {
    let list_prefix = ObjectPath::from(format!("{prefix}segments/"));
    let objects: Vec<_> = cold
        .list(Some(&list_prefix))
        .try_collect()
        .await
        .map_err(|e| crate::Error::Storage {
            engine: "snapshot".into(),
            detail: format!("list cold segments under {list_prefix}: {e}"),
        })?;
    let mut keys: Vec<String> = objects
        .into_iter()
        .map(|o| o.location.as_ref().to_string())
        .collect();
    keys.sort_unstable();
    Ok(keys)
}

/// Create a base snapshot from core images, the node image, and the cold
/// segment keys it relies on.
///
/// `core_snapshots` holds one `(core_id, encoded CoreSnapshot)` per core,
/// collected from `MetaOp::CreateSnapshot`. `node` holds only node-level
/// components. A key is mandatory at this untrusted storage boundary.
///
/// This takes no chunk pins. A store whose chunks are garbage-collected is
/// written through [`BasePlan`] and [`write_base_snapshot`] under a pin.
pub async fn create_base_snapshot(
    store: &Arc<dyn ObjectStore>,
    core_snapshots: Vec<(usize, Vec<u8>)>,
    node: &NodeSnapshot,
    cold_segments: &[String],
    node_name: &str,
    encryption_key: Option<&nodedb_wal::crypto::WalEncryptionKey>,
) -> crate::Result<(SnapshotMeta, String)> {
    create_base_snapshot_with(
        store,
        core_snapshots,
        node,
        cold_segments,
        node_name,
        encryption_key,
        CdcParams::DEFAULT,
    )
    .await
}

/// [`create_base_snapshot`] with the given chunk bounds.
pub(crate) async fn create_base_snapshot_with(
    store: &Arc<dyn ObjectStore>,
    core_snapshots: Vec<(usize, Vec<u8>)>,
    node: &NodeSnapshot,
    cold_segments: &[String],
    node_name: &str,
    encryption_key: Option<&nodedb_wal::crypto::WalEncryptionKey>,
    params: CdcParams,
) -> crate::Result<(SnapshotMeta, String)> {
    let key = encryption_key.ok_or_else(|| crate::Error::Storage {
        engine: "snapshot".into(),
        detail: "object-store snapshots require an encryption key".into(),
    })?;
    let plan = BasePlan::new(core_snapshots, node, cold_segments.to_vec(), key, params)?;
    let written = write_base_snapshot(store, &plan, None, node_name, key).await?;
    Ok((written.meta, written.prefix))
}

/// Write the chunks of `plan` the store lacks, then the manifest.
///
/// `parent` is the snapshot id of the newest base already in the store. A
/// base that reuses any stored chunk records it and has kind
/// [`SnapshotKind::Delta`]. Its manifest still lists every chunk it needs,
/// so a restore never reads the parent.
///
/// Every chunk id of `plan` must be pinned against garbage collection for
/// the whole call: a chunk found present is not uploaded again.
pub async fn write_base_snapshot(
    store: &Arc<dyn ObjectStore>,
    plan: &BasePlan,
    parent: Option<u64>,
    node_name: &str,
    key: &nodedb_wal::crypto::WalEncryptionKey,
) -> crate::Result<WrittenBase> {
    let bounds = &plan.bounds;
    let snapshot_id = next_snapshot_id(store).await?;
    let prefix = snapshot_prefix(snapshot_id, bounds.lowest_floor);
    refuse_existing_prefix(store, &prefix).await?;

    let write = ChunkWrite {
        store,
        node_name,
        watermark: bounds.applied_high,
        key,
    };
    let mut present = HashSet::new();
    let mut uploads = ChunkUploads::default();
    for (image, chunks) in plan.cores.iter().zip(&plan.core_chunks) {
        put_missing_chunks(&write, image, chunks, &mut present, &mut uploads).await?;
    }
    put_missing_chunks(
        &write,
        &plan.node,
        &plan.node_chunks,
        &mut present,
        &mut uploads,
    )
    .await?;

    let parent_id = parent.filter(|_| uploads.reused > 0);
    let now_us = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_micros() as u64;
    let meta = SnapshotMeta {
        format_version: SNAPSHOT_FORMAT_VERSION,
        snapshot_id,
        begin_lsn: Lsn::new(bounds.lowest_floor),
        end_lsn: Lsn::new(bounds.highest_floor),
        applied_high_lsn: Lsn::new(bounds.applied_high),
        created_at_us: now_us,
        created_by: node_name.to_string(),
        kind: if parent_id.is_some() {
            SnapshotKind::Delta
        } else {
            SnapshotKind::Base
        },
        parent_id,
        data_bytes: bounds.data_bytes + plan.node.len() as u64,
    };
    let manifest = SnapshotManifest {
        meta: meta.clone(),
        core_chunks: plan.core_chunks.iter().map(|c| c.refs.clone()).collect(),
        node_chunks: plan.node_chunks.refs.clone(),
        cold_segments: plan.cold_segments.clone(),
        num_cores: plan.cores.len(),
        metadata_applied_index: plan.metadata_applied_index,
        metadata_captured_index: plan.metadata_captured_index,
        metadata_timeline: plan.metadata_timeline,
    };
    let manifest_bytes =
        zerompk::to_msgpack_vec(&manifest).map_err(|e| crate::Error::Serialization {
            format: "msgpack".into(),
            detail: format!("snapshot manifest: {e}"),
        })?;
    let payload = encrypt_snapshot_object(
        &manifest_bytes,
        ObjectContext {
            name: &prefix,
            kind: SNAPSHOT_MANIFEST_KIND,
        },
        node_name,
        bounds.applied_high,
        key,
    )?;
    // The manifest is the commit point: it goes last.
    put_manifest_once(store, &manifest_key(&prefix), payload).await?;

    info!(
        snapshot_id,
        parent_id = ?meta.parent_id,
        begin_lsn = bounds.lowest_floor,
        applied_high_lsn = bounds.applied_high,
        cores = manifest.num_cores,
        data_bytes = meta.data_bytes,
        chunks_uploaded = uploads.uploaded,
        chunk_bytes_uploaded = uploads.uploaded_bytes,
        chunks_reused = uploads.reused,
        prefix = %prefix,
        "base snapshot created"
    );
    Ok(WrittenBase {
        meta,
        prefix,
        uploads,
    })
}

#[cfg(test)]
#[path = "create_tests.rs"]
mod tests;
