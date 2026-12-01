// SPDX-License-Identifier: BUSL-1.1

//! Control-Plane settlement steps after every local core holds its snapshot
//! share: storage-mode refresh, surrogate rebinding, tenant write marks, and
//! proposal-key recovery.

use nodedb_types::id::DatabaseId;

use super::applier::DataPlaneSnapshotApplier;
use crate::control::cluster::snapshot_install::{SettleStep, SnapshotInstallError};
use crate::types::{SurrogateBindEntry, TenantId, VShardId};

impl DataPlaneSnapshotApplier {
    /// Register again every installed collection a conversion touched.
    pub(super) async fn refresh_converted_modes(
        &self,
        group_id: u64,
        collections: &[crate::control::cluster::snapshot_install::clear::GroupCollection],
    ) -> Result<(), SnapshotInstallError> {
        let settle = |source: crate::Error| SnapshotInstallError::Settle {
            group_id,
            step: SettleStep::StorageModes,
            source,
        };
        for coll in collections {
            let stored = self
                .shared
                .credentials
                .catalog()
                .get_collection(
                    crate::types::DatabaseId::new(coll.database_id),
                    coll.tenant_id,
                    &coll.name,
                )
                .map_err(settle)?;
            if let Some(stored) = stored.filter(|row| row.storage_conversion.is_some()) {
                crate::control::server::shared::ddl::neutral::collection::dispatch_register_from_stored(
                    &self.shared,
                    &stored,
                )
                .await
                .map_err(settle)?;
            }
        }
        Ok(())
    }

    /// Control-Plane steps that run once every core holds its share.
    pub(super) fn settle(
        &self,
        group_id: u64,
        surrogate_pk: &[SurrogateBindEntry],
        group_write_marks: &[(u64, u64, u8, String, u64)],
        proposal_keys: &[(u64, u64)],
        proposal_keys_complete_from: u64,
    ) -> Result<(), SnapshotInstallError> {
        // The Data Plane has no catalog access, so the PK→surrogate identities
        // bind here. Without them PK point-lookups (`WHERE id=<pk>`) resolve to
        // nothing on the caught-up follower even though full scans work.
        let catalog = self.shared.credentials.catalog();
        catalog
            .overwrite_surrogate_entries(surrogate_pk)
            .map_err(|source| SnapshotInstallError::Settle {
                group_id,
                step: SettleStep::SurrogateRebind,
                source,
            })?;

        // Take the group's tenant write marks, durably, before this node
        // reports the group applied through the snapshot.
        if !group_write_marks.is_empty() {
            self.shared
                .tenant_marks
                .raise_group_entries(group_id, group_write_marks);
            self.shared
                .tenant_marks
                .persist(catalog)
                .map_err(|source| SnapshotInstallError::Settle {
                    group_id,
                    step: SettleStep::WriteMarks,
                    source,
                })?;
        }

        self.restore_proposal_keys(group_id, proposal_keys, proposal_keys_complete_from)?;

        // The install emitted no per-row events, so the permission cache
        // reloads before this node reports coverage of the group again.
        self.shared.authorization_fence.note_snapshot_installed();
        Ok(())
    }

    /// Make the covered entries' proposal keys this node's own.
    ///
    /// A `ProposalApplied` WAL marker per key, fsynced, lets the proposal
    /// ledger recover them after a restart. The tracker then answers the
    /// group's covered waiters by them at adopt, and hands them to the apply
    /// loop's ledger, so a later copy of one of those proposals is skipped.
    fn restore_proposal_keys(
        &self,
        group_id: u64,
        proposal_keys: &[(u64, u64)],
        complete_from: u64,
    ) -> Result<(), SnapshotInstallError> {
        let settle_error = |source| SnapshotInstallError::Settle {
            group_id,
            step: SettleStep::ProposalKeys,
            source,
        };
        for &(_, key) in proposal_keys {
            self.shared
                .wal
                .appender(key)
                .append_proposal_applied(TenantId::new(0), VShardId::new(0), DatabaseId::DEFAULT)
                .map_err(settle_error)?;
        }
        if !proposal_keys.is_empty() {
            self.shared.wal.sync().map_err(settle_error)?;
        }
        // Recorded even with no keys: `complete_from` tells adopt which
        // covered indexes the missing keys say nothing about.
        if let Some(tracker) = self.shared.propose_tracker.get() {
            tracker.restore_committed_keys(group_id, proposal_keys, complete_from);
        }
        Ok(())
    }
}
