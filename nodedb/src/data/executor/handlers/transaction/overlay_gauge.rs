// SPDX-License-Identifier: BUSL-1.1

//! Choke-point accessors for the per-transaction staging overlays.
//!
//! Every site that first materializes a transaction's overlay must go through
//! `txn_overlay_mut` / `graph_txn_overlay_mut` / `array_txn_overlay_mut` so the shared
//! `active_txn_overlays` gauge stays exact. The gauge is decremented in
//! lockstep when the overlays are dropped (see `MetaOp::DropTxnOverlay`).
//!
//! Each overlay spills into the transaction's directory
//! `data_dir/txn-spill/core-N/<txn_id>/`, past `[tuning.query]
//! max_txn_overlay_bytes` of hot entries. The directory is created on the
//! first spill and removed by `drop_overlay_entry`.

use std::collections::hash_map::Entry;
use std::path::PathBuf;
use std::sync::atomic::Ordering;

use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::handlers::spill::cleanup::SpillKind;
use crate::data::executor::handlers::spill::tiered::SpillSpace;
use crate::data::executor::handlers::transaction::overlay::{
    ArrayTxnOverlay, GraphTxnOverlay, TxnOverlay,
};
use crate::types::{TenantId, TxnId};

/// The spill directory of `txn_id` on the core of `data_dir` and `core_id`.
pub(in crate::data::executor) fn txn_spill_dir(
    data_dir: &std::path::Path,
    core_id: usize,
    txn_id: TxnId,
) -> PathBuf {
    SpillKind::Txn
        .core_dir(data_dir, core_id)
        .join(txn_id.as_u64().to_string())
}

fn record_new_txn_overlay(
    metrics: Option<&std::sync::Arc<crate::control::metrics::SystemMetrics>>,
) {
    if let Some(m) = metrics {
        m.active_txn_overlays.fetch_add(1, Ordering::Relaxed);
    }
}

struct OverlaySpillParams<'a> {
    data_dir: &'a std::path::Path,
    core_id: usize,
    max_bytes: usize,
    spill_quota: &'a std::sync::Arc<crate::data::executor::handlers::spill::SpillQuotaTracker>,
    tenant: TenantId,
    txn_id: TxnId,
    kind: &'static str,
}

fn make_overlay_spill_space(params: OverlaySpillParams<'_>) -> SpillSpace {
    let lease = params.spill_quota.lease(params.tenant, true);
    SpillSpace::with_lease(
        txn_spill_dir(params.data_dir, params.core_id, params.txn_id),
        params.kind,
        params.max_bytes,
        lease,
    )
}

impl CoreLoop {
    /// Get-or-create this transaction's staging overlay, bumping the
    /// `active_txn_overlays` gauge on FIRST creation. The single creation choke
    /// point for `txn_overlays` — every staging site must go through here so the
    /// gauge stays exact.
    pub(in crate::data::executor) fn txn_overlay_mut(&mut self, txn_id: TxnId) -> &mut TxnOverlay {
        let tenant = self.active_tenant.unwrap_or(TenantId::new(0));
        self.txn_overlay_mut_for_tenant(tenant, txn_id)
    }

    /// Get-or-create `txn_id`'s staging overlay charged against an explicit
    /// `tenant` spill quota, bumping `active_txn_overlays` on first creation.
    pub(in crate::data::executor) fn txn_overlay_mut_for_tenant(
        &mut self,
        tenant: TenantId,
        txn_id: TxnId,
    ) -> &mut TxnOverlay {
        // Refresh the lease stamp on every staged write so the overlay reaper
        // never reclaims a transaction that is still writing.
        let ord = self.hlc.next_ordinal();
        let overlay = match self.txn_overlays.entry(txn_id) {
            Entry::Occupied(entry) => entry.into_mut(),
            Entry::Vacant(entry) => {
                record_new_txn_overlay(self.metrics.as_ref());
                entry.insert(TxnOverlay::with_spill(make_overlay_spill_space(
                    OverlaySpillParams {
                        data_dir: &self.data_dir,
                        core_id: self.core_id,
                        max_bytes: self.query_tuning.max_txn_overlay_bytes,
                        spill_quota: &self.spill_quota,
                        tenant,
                        txn_id,
                        kind: "doc",
                    },
                )))
            }
        };
        overlay.touch(ord);
        overlay
    }

    /// Get-or-create this transaction's GRAPH staging overlay, bumping the
    /// `active_txn_overlays` gauge on FIRST creation. The single creation choke
    /// point for `graph_txn_overlays` — every staging site must go through here
    /// so the gauge stays exact.
    pub(in crate::data::executor) fn graph_txn_overlay_mut(
        &mut self,
        txn_id: TxnId,
    ) -> &mut GraphTxnOverlay {
        // Refresh the lease stamp on every staged graph write (see
        // `txn_overlay_mut`).
        let ord = self.hlc.next_ordinal();
        let tenant = self.active_tenant.unwrap_or(TenantId::new(0));
        let overlay = match self.graph_txn_overlays.entry(txn_id) {
            Entry::Occupied(entry) => entry.into_mut(),
            Entry::Vacant(entry) => {
                record_new_txn_overlay(self.metrics.as_ref());
                entry.insert(GraphTxnOverlay::with_spill(make_overlay_spill_space(
                    OverlaySpillParams {
                        data_dir: &self.data_dir,
                        core_id: self.core_id,
                        max_bytes: self.query_tuning.max_txn_overlay_bytes,
                        spill_quota: &self.spill_quota,
                        tenant,
                        txn_id,
                        kind: "graph",
                    },
                )))
            }
        };
        overlay.touch(ord);
        overlay
    }

    /// Get-or-create this transaction's ARRAY staging overlay, bumping the
    /// `active_txn_overlays` gauge on FIRST creation. The single creation choke
    /// point for `array_txn_overlays` — every staging site must go through here
    /// so the gauge stays exact.
    pub(in crate::data::executor) fn array_txn_overlay_mut(
        &mut self,
        txn_id: TxnId,
    ) -> &mut ArrayTxnOverlay {
        // Refresh the lease stamp on every staged array write (see
        // `txn_overlay_mut`).
        let ord = self.hlc.next_ordinal();
        let tenant = self.active_tenant.unwrap_or(TenantId::new(0));
        let overlay = match self.array_txn_overlays.entry(txn_id) {
            Entry::Occupied(entry) => entry.into_mut(),
            Entry::Vacant(entry) => {
                record_new_txn_overlay(self.metrics.as_ref());
                entry.insert(ArrayTxnOverlay::with_spill(make_overlay_spill_space(
                    OverlaySpillParams {
                        data_dir: &self.data_dir,
                        core_id: self.core_id,
                        max_bytes: self.query_tuning.max_txn_overlay_bytes,
                        spill_quota: &self.spill_quota,
                        tenant,
                        txn_id,
                        kind: "array",
                    },
                )))
            }
        };
        overlay.touch(ord);
        overlay
    }
}
