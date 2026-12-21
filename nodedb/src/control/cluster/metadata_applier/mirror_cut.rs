// SPDX-License-Identifier: BUSL-1.1

//! `MirrorCut` host-side effect: install a source cut's catalog entries, then
//! raise the mirror's cut state.

use nodedb_cluster::MetadataEntry;
use nodedb_types::{
    DatabaseId, MirrorCutAdvance, MirrorCutState, MirrorFailure, MirrorStatus, MirrorStatusStep,
};
use tracing::debug;

use super::catalog_ddl::DescriptorCheck;
use super::types::MetadataCommitApplier;
use crate::control::catalog_entry::{self, CatalogEntry};
use crate::control::security::catalog::SystemCatalog;

/// Whether the database takes another cut. PROMOTE fixed a sealed mirror's
/// last cut, and a database with no origin follows nothing.
fn takes_cuts(catalog: &SystemCatalog, database: DatabaseId) -> crate::Result<bool> {
    let Some(descriptor) = catalog.get_database(database)? else {
        return Ok(false);
    };
    let Some(origin) = descriptor.mirror_origin else {
        return Ok(false);
    };
    Ok(match origin.status {
        MirrorStatus::Bootstrapping { .. }
        | MirrorStatus::Following
        | MirrorStatus::Degraded
        | MirrorStatus::Disconnected
        | MirrorStatus::Failed { .. } => true,
        MirrorStatus::Promoting { .. } | MirrorStatus::Promoted => false,
    })
}

/// Whether the mirror still takes its first capture. Its first cut then carries
/// the capture's catalog image.
fn is_bootstrapping(catalog: &SystemCatalog, database: DatabaseId) -> crate::Result<bool> {
    Ok(catalog
        .get_database(database)?
        .and_then(|descriptor| descriptor.mirror_origin)
        .is_some_and(|origin| matches!(origin.status, MirrorStatus::Bootstrapping { .. })))
}

impl MetadataCommitApplier {
    /// Apply one `MirrorCut`.
    ///
    /// The cut state is the last write. A crash before it leaves the row
    /// behind the cut, Raft re-delivers the entry, and the catalog entries
    /// re-apply as their stamped versions allow. A crash after it finds the
    /// row at the cut and changes nothing. Every node computes the next state
    /// from the same row in log order, so each reaches the same verdicts.
    ///
    /// A bootstrap's first cut carries an image: each source row at its current
    /// version, with no version below it. Any later cut carries a log, and a
    /// forward gap there is an anomaly.
    pub(super) async fn apply_mirror_cut(
        &self,
        database: u64,
        advance: &MirrorCutAdvance,
        catalog: &[Vec<u8>],
        raft_index: u64,
    ) -> Result<(), crate::Error> {
        let id = DatabaseId::new(database);
        let store = self.credentials.catalog();
        if !takes_cuts(store, id)? {
            debug!(
                database,
                cut = advance.cut,
                "mirror cut: takes no more cuts"
            );
            return Ok(());
        }
        let current = store.get_mirror_cut_state(id)?.unwrap_or_default();
        let Some(next) = current.advanced(advance) else {
            debug!(
                database,
                cut = advance.cut,
                epoch = advance.epoch,
                ready_cut = current.ready_cut,
                fence_epoch = current.fence_epoch,
                "mirror cut: a former applier's or a replayed entry changes nothing"
            );
            return Ok(());
        };
        if next.ready_cut > current.ready_cut {
            let check = if current.ready_cut == 0 && is_bootstrapping(store, id)? {
                DescriptorCheck::Image
            } else {
                DescriptorCheck::Log
            };
            for payload in catalog {
                let ddl = MetadataEntry::CatalogDdl {
                    payload: payload.clone(),
                };
                match self.apply_catalog_ddl_as(&ddl, raft_index, check).await {
                    Ok(()) => {}
                    Err(error @ crate::Error::DescriptorVersionAnomaly { .. }) => {
                        return self
                            .stop_link_on_anomaly(database, advance, &current, &error, raft_index)
                            .await;
                    }
                    Err(error) => return Err(error),
                }
            }
        }
        let state = MetadataEntry::CatalogDdl {
            payload: catalog_entry::encode(&CatalogEntry::PutMirrorCutState {
                database_id: database,
                state: Box::new(next),
            })?,
        };
        self.apply_catalog_ddl(&state, raft_index).await
    }

    /// Stop one link on a descriptor the cut carries that cannot apply.
    ///
    /// The applier's check runs before the propose, so a race reaches this path.
    /// Every replica reads the same row in log order and takes this path too.
    /// The fence skips the epoch's held entries, and the metadata group moves on.
    async fn stop_link_on_anomaly(
        &self,
        database: u64,
        advance: &MirrorCutAdvance,
        current: &MirrorCutState,
        error: &crate::Error,
        raft_index: u64,
    ) -> Result<(), crate::Error> {
        let mut fenced = current.clone();
        fenced.fence_epoch = current.fence_epoch.max(advance.epoch.saturating_add(1));
        let failure = MirrorFailure::ApplyError {
            source_group: nodedb_cluster::METADATA_GROUP_ID,
            source_index: 0,
            detail: error.to_string(),
        };
        // Keep the fence write last: a crash after `StepMirrorStatus::Fail`
        // leaves `fence_epoch` unfenced so Raft redelivery re-enters this path,
        // sees `Failed` as an idempotent no-op, and finishes writing the fence.
        let entries = [
            CatalogEntry::StepMirrorStatus {
                database_id: database,
                step: MirrorStatusStep::Fail { failure },
            },
            CatalogEntry::PutMirrorCutState {
                database_id: database,
                state: Box::new(fenced),
            },
        ];
        for entry in &entries {
            let ddl = MetadataEntry::CatalogDdl {
                payload: catalog_entry::encode(entry)?,
            };
            self.apply_catalog_ddl(&ddl, raft_index).await?;
        }
        Ok(())
    }
}

#[cfg(test)]
#[path = "mirror_cut_tests.rs"]
mod tests;
