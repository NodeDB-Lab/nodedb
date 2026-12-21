// SPDX-License-Identifier: BUSL-1.1

//! Top-level `apply_host_side_effects` dispatcher and the
//! `impl MetadataApplier for MetadataCommitApplier` trait entry point.

use tracing::{debug, error, warn};

use nodedb_cluster::{
    CommittedMetadata, MetadataApplier, MetadataEntry, MetadataPayload, RoutingChange,
    TopologyChange,
};

use super::types::{CatalogChangeEvent, MetadataCommitApplier};

/// The future of one entry's host-side effects.
pub(super) type HostEffects<'a> =
    std::pin::Pin<Box<dyn std::future::Future<Output = Result<(), crate::Error>> + Send + 'a>>;

impl MetadataCommitApplier {
    /// Apply a single decoded `MetadataEntry`'s host-side effects.
    ///
    /// - `CatalogDdl` → decode payload as `CatalogEntry`, write
    ///   through to redb via `catalog_entry::apply_to`, spawn async
    ///   post-apply side effects if `SharedState` is reachable.
    /// - Non-DDL variants (topology, routing, lease, version) have
    ///   no host-side redb effects in this crate — the cluster crate
    ///   already tracks them in the `MetadataCache`.
    ///
    /// `Ok(())` means the entry is fully applied (or its only failure was a
    /// best-effort durability shortcut whose source of truth is the replicated
    /// log). `Err` means a durable, replicated-state write failed — the caller
    /// MUST NOT advance the apply watermark past this entry, so Raft re-delivers
    /// it and the apply is retried. This is the canonical "never advance the
    /// state machine past an entry you couldn't apply" rule: a transient I/O
    /// failure clears on retry; a persistent one leaves the watermark loudly
    /// stuck (proposer waiters time out) rather than silently diverging from the
    /// quorum with a false-success ACK.
    ///
    /// The future is boxed: a prepared DDL and a batch apply their inner
    /// entries through this function again.
    pub(super) fn apply_host_side_effects<'a>(
        &'a self,
        entry: &'a MetadataEntry,
        raft_index: u64,
    ) -> HostEffects<'a> {
        Box::pin(async move {
            let result = self.apply_host_side_effects_inner(entry, raft_index).await;
            // A drain this entry ended wakes the statements waiting it out,
            // now that every effect of the entry is visible to their re-plan.
            if let Ok(shared) = self.shared_state() {
                shared.lease_drain.settle();
            }
            result
        })
    }

    async fn apply_host_side_effects_inner(
        &self,
        entry: &MetadataEntry,
        raft_index: u64,
    ) -> Result<(), crate::Error> {
        // Handle non-CatalogDdl variants that still have host-side
        // effects. Drain start/end land on `shared.lease_drain` on
        // every node so the next `force_refresh_lease` check sees
        // the replicated drain state.
        match entry {
            MetadataEntry::DdlPrepared { token, entry } => {
                return self.apply_prepared_ddl(*token, entry, raft_index).await;
            }
            MetadataEntry::Batch { entries } => {
                return self.apply_batch(entries, raft_index).await;
            }
            MetadataEntry::DescriptorDrainStart {
                descriptor_id,
                up_to_version,
                expires_at,
                proposer_node_id,
                owner,
            } => {
                return self.apply_drain_start(
                    descriptor_id,
                    owner,
                    *up_to_version,
                    *expires_at,
                    *proposer_node_id,
                );
            }
            MetadataEntry::DescriptorDrainEnd {
                descriptor_id,
                owner,
            } => {
                return self.apply_drain_end(descriptor_id, owner);
            }
            MetadataEntry::DescriptorLeaseRelease {
                node_id,
                descriptor_ids,
            } => {
                return self.apply_lease_release(*node_id, descriptor_ids);
            }
            MetadataEntry::DdlPrepareAcquire { token, node_id } => {
                return self.apply_ddl_prepare_acquire(*token, *node_id);
            }
            MetadataEntry::DescriptorLeaseGrant(lease) => {
                return self.apply_lease_grant(lease);
            }
            MetadataEntry::ClusterVersionBump { to, .. } => {
                return self.apply_cluster_version(*to);
            }
            MetadataEntry::DdlPendingPropose {
                token,
                objects,
                proposed_at,
            } => {
                return self.apply_ddl_pending_propose(*token, objects, *proposed_at);
            }
            MetadataEntry::DdlPendingFinalize { token } => {
                return self.apply_ddl_pending_finalize(*token, raft_index).await;
            }
            MetadataEntry::DdlPendingCancel { token } => {
                return self.apply_ddl_pending_cancel(*token);
            }
            MetadataEntry::DdlPrepareRelease { token } => {
                return self.apply_ddl_prepare_release(*token);
            }
            MetadataEntry::CaTrustChange {
                add_ca_cert,
                remove_ca_fingerprint,
            } => {
                return self.apply_ca_trust(
                    add_ca_cert.as_deref(),
                    remove_ca_fingerprint.as_ref(),
                    raft_index,
                );
            }
            MetadataEntry::SurrogateAlloc { hwm } => {
                return self.apply_surrogate_alloc(*hwm, raft_index);
            }
            MetadataEntry::DatabaseIdReserve {
                node_id,
                request_id,
                id_space,
            } => {
                return self.apply_database_id_reserve(
                    *node_id,
                    *request_id,
                    *id_space,
                    raft_index,
                );
            }
            MetadataEntry::RestorePoint { hlc, created_at_ms } => {
                return self.apply_restore_point(*hlc, *created_at_ms, raft_index);
            }
            MetadataEntry::MirrorCut {
                database,
                advance,
                catalog,
            } => {
                return self
                    .apply_mirror_cut(*database, advance, catalog, raft_index)
                    .await;
            }
            MetadataEntry::SurrogateReserve {
                node_id,
                request_id,
                batch_size,
            } => {
                return self.apply_surrogate_reserve(
                    *node_id,
                    *request_id,
                    *batch_size,
                    raft_index,
                );
            }
            MetadataEntry::SyncProducerRegister {
                lite_id,
                producer_id,
                tenant_id,
                user_id,
                epoch,
                created_ms,
            } => {
                return self.apply_sync_producer_register(
                    super::sync_and_routing::SyncProducerRegistrationApply {
                        lite_id,
                        producer_id: *producer_id,
                        tenant_id: *tenant_id,
                        user_id: *user_id,
                        epoch: *epoch,
                        created_ms: *created_ms,
                    },
                    raft_index,
                );
            }
            MetadataEntry::SyncProducerFence { lite_id, new_epoch } => {
                return self.apply_sync_producer_fence(lite_id, *new_epoch, raft_index);
            }
            MetadataEntry::SyncPeerBind {
                database_id,
                tenant_id,
                collection,
                peer_id,
                producer_id,
                bound_ms,
            } => {
                return self.apply_sync_peer_bind(
                    super::sync_and_routing::SyncPeerBindApply {
                        database_id: *database_id,
                        tenant_id: *tenant_id,
                        collection,
                        peer_id: *peer_id,
                        producer_id: *producer_id,
                        bound_ms: *bound_ms,
                    },
                    raft_index,
                );
            }
            MetadataEntry::JoinTokenTransition {
                token_hash,
                transition,
                ts_ms,
            } => {
                return self.apply_join_token_transition(token_hash, transition, *ts_ms);
            }
            MetadataEntry::EnrollmentPreauthorization {
                spki,
                expires_at_ms,
            } => {
                return self.apply_enrollment_preauthorization(spki, *expires_at_ms);
            }
            MetadataEntry::EnrollmentPreauthorizationRevoke {
                spki,
                expires_at_ms,
            } => {
                return self.apply_enrollment_revoke(spki, *expires_at_ms);
            }
            MetadataEntry::RoutingChange(RoutingChange::SetPlacement {
                group_id,
                placement,
            }) => {
                return self.apply_set_placement(*group_id, placement, raft_index);
            }
            MetadataEntry::RoutingChange(RoutingChange::ReassignVShard {
                vshard_id,
                new_group_id,
                new_leaseholder_node_id,
            }) => {
                return self.apply_reassign_vshard(
                    *vshard_id,
                    *new_group_id,
                    *new_leaseholder_node_id,
                    raft_index,
                );
            }
            MetadataEntry::TopologyChange(TopologyChange::Leave { node_id }) => {
                return self.apply_node_leave(*node_id, raft_index);
            }
            _ => {}
        }

        self.apply_catalog_ddl(entry, raft_index).await
    }

    /// Apply a prepared DDL under the replicated owner token. A superseded
    /// proposal is a deterministic no-op: rejecting a committed stale token
    /// will wedge the Raft apply watermark forever.
    async fn apply_prepared_ddl(
        &self,
        token: u64,
        entry: &MetadataEntry,
        raft_index: u64,
    ) -> Result<(), crate::Error> {
        let shared = self.shared_state()?;
        if !crate::control::metadata_proposer::ddl_owner::owns_ddl_lease(&shared, token) {
            debug!(token, raft_index, "skipping superseded prepared DDL");
            return Ok(());
        }
        self.apply_host_side_effects(entry, raft_index).await?;
        shared
            .metadata_ddl
            .applied_token
            .store(token, std::sync::atomic::Ordering::Release);
        Ok(())
    }

    /// Apply an atomic batch one level deep. Each sub-entry applies on its
    /// own, so each gets its own audit record stamped with the same
    /// `raft_index` (they committed at the same log position).
    async fn apply_batch(
        &self,
        entries: &[MetadataEntry],
        raft_index: u64,
    ) -> Result<(), crate::Error> {
        for sub in entries {
            self.apply_host_side_effects(sub, raft_index).await?;
        }
        Ok(())
    }

    /// Publish a permanent apply failure on the node-wide readiness marker.
    ///
    /// Best-effort by construction: unit-test appliers are built without a
    /// `SharedState`, and a node that has already torn its shared state down
    /// has nothing left to report readiness to. The structured faultbox report
    /// and the error log at the call site are unconditional, so the failure is
    /// never lost when this cannot land.
    fn record_permanent_wedge(
        &self,
        error: &crate::Error,
        entry: &MetadataEntry,
        raft_index: u64,
        last_applied_watermark: u64,
    ) {
        let Some(shared) = self.shared.get().and_then(std::sync::Weak::upgrade) else {
            return;
        };
        shared
            .metadata_apply_wedge
            .record(super::wedge::WedgeReport {
                raft_index,
                last_applied_watermark,
                entry_kind: crate::diag::entry_kind(entry),
                error: error.to_string(),
            });
    }
}

/// The fail point that holds back a node's whole metadata apply. A test arms
/// it for one node.
pub const METADATA_APPLY_HOLD_POINT: &str = "metadata_apply::hold";

#[async_trait::async_trait]
impl MetadataApplier for MetadataCommitApplier {
    async fn apply_decoded(&self, entries: &[CommittedMetadata<'_>]) -> u64 {
        let shared = self.shared.get().and_then(std::sync::Weak::upgrade);
        // Holds back this node's whole metadata apply, so a test can make
        // its catalog lag the metadata group. Nothing applies and Raft
        // re-delivers the batch once the hold is released.
        #[cfg(feature = "failpoints")]
        if let Some(shared) = &shared
            && crate::control::fail_gate::holds_metadata_apply(shared.node_id)
        {
            return 0;
        }
        // Before any entry mutates a registry or the catalog, declare the
        // batch's end. A reader that sees an effect of this batch then stamps
        // a floor at or above the entry that made it visible.
        if let (Some(batch_end), Some(shared)) = (entries.last(), &shared) {
            shared
                .applied_index_watcher(nodedb_cluster::METADATA_GROUP_ID)
                .begin_batch(batch_end.index);
        }
        // `last` is the highest index whose state is GUARANTEED visible. We
        // only advance it past an entry that fully applied — a durable apply
        // failure stops the batch here so Raft re-delivers the entry and the
        // apply is retried (never a silent divergence with a false-success ACK).
        let mut last = 0u64;
        for committed in entries {
            let index = &committed.index;
            let data = committed.data;
            let entry = match &committed.payload {
                MetadataPayload::Empty => {
                    // Raft no-op: nothing to apply, but advance the cache
                    // watermark in lockstep with the Raft applied index the
                    // tick loop reports from our return value. Skipping this
                    // leaves `cache.applied_index` behind the watcher and the
                    // startup applied-index sanity check fails the boot with a
                    // spurious gap (every group's first committed entry on a
                    // fresh start is an election no-op).
                    self.cache
                        .write()
                        .unwrap_or_else(|p| p.into_inner())
                        .advance_applied_index(*index);
                    last = *index;
                    continue;
                }
                MetadataPayload::Undecodable(e) => {
                    // Undecodable committed entry: deterministic poison, won't
                    // decode on retry — skip (advance) rather than wedge.
                    warn!(index = *index, error = %e, "metadata decode failed");
                    last = *index;
                    continue;
                }
                MetadataPayload::Decoded(entry) => entry,
            };
            if let Err(e) = self.observe_stamp(data) {
                error!(
                    index = *index,
                    last_applied = last,
                    error = %e,
                    "metadata apply: recording the entry stamp failed; not advancing \
                     watermark — Raft will re-deliver and retry"
                );
                break;
            }
            // 1. Cluster-owned cache state (topology, routing,
            //    leases, catalog_entries_applied counter).
            {
                let mut guard = self.cache.write().unwrap_or_else(|p| p.into_inner());
                guard.apply(*index, entry);
            }
            // 2. Host side effects (redb writeback + awaited post-apply). A
            //    durable failure halts the watermark at the last good index.
            // Every WAL record the effects append carries the entry's stamp.
            let applied = crate::wal::manager::effect_stamp::with_effect_stamp(
                nodedb_cluster::entry_stamp(data),
                self.apply_host_side_effects(entry, *index),
            )
            .await;
            if let Err(e) = applied {
                // Both classes stop the batch — skipping a committed metadata
                // entry is silent divergence from the quorum and is strictly
                // worse than halting. What differs is whether waiting for a
                // re-delivery is an honest plan.
                let class = super::wedge::classify(&e);
                // A deterministic failure here re-fails on every re-delivery and
                // wedges this node's applier forever while /healthz stays green,
                // so it is filed as a structured report — not only a log line —
                // at the one site that detects it.
                crate::diag::metadata_apply_wedged(&e, entry, *index, last, class.is_permanent());
                if class.is_permanent() {
                    // Retrying cannot help, so the node must stop advertising
                    // readiness rather than serve queries that will all die on
                    // an unrelated-looking descriptor-lease timeout.
                    self.record_permanent_wedge(&e, entry, *index, last);
                    error!(
                        index = *index,
                        last_applied = last,
                        error = %e,
                        "metadata apply: PERMANENT host-side effect failure; watermark halted \
                         and this node is no longer ready — re-delivery cannot clear this, \
                         operator intervention is required"
                    );
                } else {
                    error!(
                        index = *index,
                        last_applied = last,
                        error = %e,
                        "metadata apply: durable host-side effect failed; not advancing \
                         watermark — Raft will re-deliver and retry"
                    );
                }
                break;
            }
            last = *index;
        }
        if last > 0 {
            // The Raft tick loop bumps the per-group apply watcher
            // directly after `advance_applied`; this applier only
            // owns the catalog-change broadcast.
            let _ = self.catalog_change_tx.send(CatalogChangeEvent {
                applied_index: last,
            });
            debug!(
                applied_index = last,
                "metadata applier broadcast catalog-change event"
            );
        }
        last
    }

    /// Host effects land in redb, or in state boot rebuilds from redb, before
    /// `apply` returns an index.
    fn durable_effects(&self) -> bool {
        true
    }
}

#[cfg(test)]
#[path = "dispatch_tests.rs"]
mod tests;
