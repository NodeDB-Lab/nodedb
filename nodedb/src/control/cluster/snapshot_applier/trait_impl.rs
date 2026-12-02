// SPDX-License-Identifier: BUSL-1.1

//! [`nodedb_cluster::SnapshotApplier`] trait implementation for
//! [`DataPlaneSnapshotApplier`].

use std::sync::Arc;

use nodedb_cluster::METADATA_GROUP_ID;

use super::applier::DataPlaneSnapshotApplier;
use crate::control::cluster::metadata_image::install_metadata_image;

#[async_trait::async_trait]
impl nodedb_cluster::SnapshotApplier for DataPlaneSnapshotApplier {
    async fn apply_snapshot(
        &self,
        group_id: u64,
        snapshot_bytes: &[u8],
    ) -> std::result::Result<(), Box<dyn std::error::Error + Send + Sync>> {
        if group_id == METADATA_GROUP_ID {
            let parts = self.metadata.as_ref().ok_or_else(|| {
                Box::new(crate::Error::Internal {
                    detail: "this snapshot applier installs no metadata images".into(),
                }) as Box<dyn std::error::Error + Send + Sync>
            })?;
            return install_metadata_image(
                &self.shared,
                &parts.cluster_catalog,
                &parts.raft,
                snapshot_bytes,
            )
            .await
            .map_err(|e| Box::new(e) as Box<dyn std::error::Error + Send + Sync>);
        }
        // Empty payload is the bootstrap stub — nothing to restore.
        if snapshot_bytes.is_empty() {
            return Ok(());
        }
        // The sequencer group's state is its state machine, not engine data.
        if group_id == nodedb_cluster::calvin::SEQUENCER_GROUP_ID {
            let store = self.sequencer.as_ref().ok_or_else(|| {
                Box::new(crate::Error::Internal {
                    detail: "this snapshot applier installs no sequencer snapshots".into(),
                }) as Box<dyn std::error::Error + Send + Sync>
            })?;
            // The install fsyncs its file: off the async workers.
            let store = Arc::clone(store);
            let shared = Arc::clone(&self.shared);
            let bytes = snapshot_bytes.to_vec();
            return tokio::task::spawn_blocking(move || {
                store.install(&bytes, &shared.calvin.bases, shared.credentials.catalog())
            })
            .await
            .map_err(|e| Box::new(e) as Box<dyn std::error::Error + Send + Sync>)?
            .map_err(|e| Box::new(e) as Box<dyn std::error::Error + Send + Sync>);
        }
        self.install(group_id, snapshot_bytes)
            .await
            .map_err(|e| Box::new(e) as Box<dyn std::error::Error + Send + Sync>)
    }

    /// Answer every propose waiter the snapshot covers. Their entries
    /// committed, but no apply on this node produces their results.
    fn snapshot_adopted(&self, group_id: u64, last_included_index: u64) {
        // The group never installs a snapshot at or below this index, so no
        // quarantine record of those chunks has a use.
        self.shared
            .quarantine_registry
            .release_raft_through(group_id, last_included_index);
        if group_id == METADATA_GROUP_ID {
            // No entry at or below the index applies here any more, so the
            // cache's applied index starts at it.
            self.shared
                .metadata_cache
                .write()
                .unwrap_or_else(|p| p.into_inner())
                .advance_applied_index(last_included_index);
        }
        if let Some(tracker) = self.shared.propose_tracker.get() {
            tracker.resolve_covered(group_id, last_included_index);
        }
        // The covered entries' change events never route on this node. A
        // data-group snapshot covers every entry through its cut, which can
        // sit above the Raft index.
        let covered = match self.shared.propose_tracker.get() {
            Some(tracker) if group_id != METADATA_GROUP_ID => {
                tracker.covered_through(group_id).max(last_included_index)
            }
            _ => last_included_index,
        };
        if group_id != METADATA_GROUP_ID {
            self.shared
                .change_stream
                .install_group_floor(group_id, covered);
            // The install holds every covered entry's state: none of them
            // stages its events on this node again.
            self.shared
                .change_stream
                .unjournaled()
                .release_through(group_id, covered);
        }
        crate::event::cdc::position::record_install_floor(&self.shared, group_id, covered);
    }
}
