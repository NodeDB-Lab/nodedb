// SPDX-License-Identifier: BUSL-1.1

//! Multi-part transactions on this vShard's scheduler.
//!
//! A multi-part transaction's header arrives as an ordinary sequenced txn,
//! with its full read and write sets and no plans. The scheduler takes its
//! locks at the header's position, as for any txn, so lock order stays the
//! sequence order. Its plans arrive later as parts, each targeting the
//! vShards its tasks route to.
//!
//! - At the header, the scheduler opens an assembly: how many parts target
//!   this vShard, per the header's manifest.
//! - Each part is kept by its index in the transaction (spilling to disk via
//!   [`PartSpillStore`] past `parts_spill_threshold_bytes`). A part delivered
//!   again is ignored. Parts can arrive in any order.
//! - Once every part arrived, [`validate_and_scope_parts`] validates every
//!   part and derives `SliceScope` / pins / returning mappings in O(1 part) RAM
//!   without copying all parts into `LocalPlans`.
//! - The assembly stays in [`PartsState`] until the txn completes, so followers,
//!   promotions, and restages stream parts on demand from `PartSpillStore`.
//! - An abandoned txn deletes its spill file and stages nothing.

use std::collections::BTreeMap;
use std::path::Path;
use std::sync::Arc;

use nodedb_cluster::calvin::types::{SequencedTxn, TaskChunk, TxnIdWire};
use tracing::warn;

use super::parts_assemble::{StreamedSliceMeta, validate_and_scope_parts};
use super::parts_error::PartsError;
use super::parts_spill::{
    PartBatch, PartEntry, PartReader, PartSpillStore, ReceivedPart, StoredPart,
};
use super::scheduler::Scheduler;
use crate::control::cluster::calvin::scheduler::lock_manager::TxnId;
use crate::data::executor::handlers::spill::SpillQuotaTracker;
use crate::types::{DatabaseId, TenantId};

#[derive(Debug, Clone)]
pub(super) enum AssemblySpillError {
    QuotaExceeded {
        tenant_id: u64,
        used: u64,
        requested: u64,
        limit: u64,
    },
    Other(String),
}

impl AssemblySpillError {
    pub(super) fn to_parts_error(&self) -> PartsError {
        match self {
            Self::QuotaExceeded {
                tenant_id,
                used,
                requested,
                limit,
            } => PartsError::SpillQuotaExceeded {
                tenant_id: *tenant_id,
                used: *used,
                requested: *requested,
                limit: *limit,
            },
            Self::Other(detail) => PartsError::SpillFailed {
                detail: detail.clone(),
            },
        }
    }
}

/// The parts one multi-part txn owes this vShard, and the ones that arrived.
#[derive(Debug)]
pub(super) struct Assembly {
    pub(super) database_id: DatabaseId,
    pub(super) tenant_id: TenantId,
    /// How many parts target this vShard.
    pub(super) expected: u32,
    /// Every part that arrived, by its index in the txn.
    pub(super) received: BTreeMap<u32, ReceivedPart>,
    /// Cumulative raw part bytes received for this txn.
    pub(super) received_bytes: usize,
    /// The sequencer abandoned the txn: it stages nothing.
    pub(super) abandoned: bool,
    /// Deferred spill error captured while receiving a part.
    pub(super) spill_error: Option<AssemblySpillError>,
}

impl Assembly {
    pub(super) fn is_complete(&self) -> bool {
        self.received.len() >= self.expected as usize
    }
}

/// A txn holding its locks while its parts arrive.
#[derive(Debug)]
struct AwaitingParts {
    txn: SequencedTxn,
    lock_owner: TxnId,
}

/// The multi-part txns this vShard participates in while in flight.
#[derive(Debug, Default)]
pub(in crate::control::cluster::calvin::scheduler::driver::core) struct PartsState {
    pub(super) assemblies: BTreeMap<TxnId, Assembly>,
    awaiting: BTreeMap<TxnId, AwaitingParts>,
    pub(super) spill: PartSpillStore,
    /// The inputs a closed gate still takes (see [`super::parts_lane`]).
    pub(in crate::control::cluster::calvin::scheduler::driver::core) lane:
        super::parts_lane::PartsLane,
}

impl PartsState {
    pub(in crate::control::cluster::calvin::scheduler::driver::core) fn new(
        data_dir: Option<&Path>,
        vshard_id: u32,
        spill_threshold_bytes: usize,
    ) -> Self {
        Self {
            assemblies: BTreeMap::new(),
            awaiting: BTreeMap::new(),
            spill: PartSpillStore::new(data_dir, vshard_id, spill_threshold_bytes),
            lane: Default::default(),
        }
    }

    pub(in crate::control::cluster::calvin::scheduler::driver::core) fn with_spill_quota(
        mut self,
        spill_quota: Arc<SpillQuotaTracker>,
    ) -> Self {
        self.spill = self.spill.with_spill_quota(spill_quota);
        self
    }

    /// Whether `txn_id` holds its locks and waits for parts.
    pub(in crate::control::cluster::calvin::scheduler::driver::core) fn is_awaiting(
        &self,
        txn_id: TxnId,
    ) -> bool {
        self.awaiting.contains_key(&txn_id)
    }

    /// Whether any txn waiting for parts holds its locks under `owner`.
    pub(in crate::control::cluster::calvin::scheduler::driver::core) fn is_awaiting_lock_owner(
        &self,
        owner: TxnId,
    ) -> bool {
        self.awaiting.values().any(|a| a.lock_owner == owner)
    }

    /// How many txns hold their locks and wait for parts.
    pub(in crate::control::cluster::calvin::scheduler::driver::core) fn awaiting_len(
        &self,
    ) -> usize {
        self.awaiting.len()
    }

    /// Whether the assembly of `txn` is open and still expecting parts.
    pub(in crate::control::cluster::calvin::scheduler::driver::core) fn has_assembly(
        &self,
        txn: TxnId,
    ) -> bool {
        self.assemblies
            .get(&txn)
            .is_some_and(|assembly| !assembly.abandoned && !assembly.is_complete())
    }

    /// The lowest txn that holds its locks and waits for parts.
    pub(in crate::control::cluster::calvin::scheduler::driver::core) fn lowest_awaiting(
        &self,
    ) -> Option<TxnId> {
        self.awaiting.keys().next().copied()
    }

    /// Remove `txn_id`'s assembly and delete any spill file backing it.
    pub(in crate::control::cluster::calvin::scheduler::driver::core) fn remove_assembly(
        &mut self,
        txn_id: TxnId,
    ) {
        self.assemblies.remove(&txn_id);
        self.spill.remove(txn_id);
    }

    /// Stop waiting for the parts of `txn_id`, which finished without them:
    /// its redo installed from another replica's stage. Returns the owner of
    /// the locks it holds.
    pub(in crate::control::cluster::calvin::scheduler::driver::core) fn release_awaiting(
        &mut self,
        txn_id: TxnId,
    ) -> Option<TxnId> {
        let awaiting = self.awaiting.remove(&txn_id)?;
        self.remove_assembly(txn_id);
        Some(awaiting.lock_owner)
    }

    /// Stream the next non-empty local part batch of `txn_id` after `next_after`.
    pub(super) fn read_next_local_batch(
        &self,
        txn_id: TxnId,
        database_id: DatabaseId,
        vshard_id: u32,
        next_after: &mut Option<u32>,
    ) -> Result<Option<PartBatch>, PartsError> {
        let assembly = self.assemblies.get(&txn_id).ok_or(PartsError::NoAssembly)?;
        if let Some(err) = &assembly.spill_error {
            return Err(err.to_parts_error());
        }
        let mut reader = PartReader::new(
            &assembly.received,
            self.spill.spill_path(txn_id),
            database_id,
            vshard_id,
            *next_after,
        );
        let batch = reader.next_non_empty_batch()?;
        *next_after = reader.next_after();
        Ok(batch)
    }
}

impl Scheduler {
    /// Open the assembly of `txn` when it is a multi-part txn this vShard
    /// has not seen.
    pub(in crate::control::cluster::calvin::scheduler::driver::core) fn open_assembly(
        &mut self,
        txn: &SequencedTxn,
    ) {
        let Some(manifest) = &txn.tx_class.multi_part else {
            return;
        };
        let txn_id = TxnId::new(txn.epoch, txn.position);
        let vshard_id = self.vshard_id;
        self.parts
            .assemblies
            .entry(txn_id)
            .or_insert_with(|| Assembly {
                database_id: txn.tx_class.database_id,
                tenant_id: txn.tx_class.tenant_id,
                expected: manifest.parts_for(vshard_id),
                received: BTreeMap::new(),
                received_bytes: 0,
                abandoned: false,
                spill_error: None,
            });
    }

    /// Stream-validate all parts of `txn` in O(1 part) RAM and return its slice
    /// metadata.
    pub(super) fn validate_multi_part(
        &self,
        txn: &SequencedTxn,
        txn_id: TxnId,
    ) -> Result<StreamedSliceMeta, PartsError> {
        let assembly = self
            .parts
            .assemblies
            .get(&txn_id)
            .ok_or(PartsError::NoAssembly)?;
        validate_and_scope_parts(
            txn,
            &assembly.received,
            self.parts.spill.spill_path(txn_id),
            assembly.spill_error.as_ref(),
            assembly.database_id,
            self.vshard_id,
        )
    }

    /// Pass a ready txn to the dispatch, or hold it until its parts arrived.
    ///
    /// A complete multi-part txn is validated in a streaming pass; its
    /// assembly remains in [`PartsState`] (and on disk if spilled) until the
    /// txn completes, without allocating `LocalPlans`.
    pub(in crate::control::cluster::calvin::scheduler::driver::core) fn gate_on_parts(
        &mut self,
        txn: SequencedTxn,
        txn_id: TxnId,
        lock_owner: TxnId,
    ) -> Option<SequencedTxn> {
        if txn.tx_class.multi_part.is_none() {
            return Some(txn);
        }
        let (abandoned, missing) = match self.parts.assemblies.get(&txn_id) {
            Some(assembly) => (assembly.abandoned, !assembly.is_complete()),
            None => (false, false),
        };
        if abandoned {
            self.parts.remove_assembly(txn_id);
            self.on_unpending_txn_complete(txn_id, lock_owner);
            return None;
        }
        if missing {
            self.parts
                .awaiting
                .insert(txn_id, AwaitingParts { txn, lock_owner });
            return None;
        }
        match self.validate_multi_part(&txn, txn_id) {
            Ok(_) => Some(txn),
            Err(detail) => {
                self.reject_parts_error(txn, txn_id, lock_owner, &detail);
                None
            }
        }
    }

    /// Receive part `index` of `txn`, whose first task is the txn's task
    /// `first_task`. `chunk` is set on a part that holds one byte range of
    /// that task.
    pub(in crate::control::cluster::calvin::scheduler::driver::core) fn receive_part(
        &mut self,
        txn: TxnIdWire,
        index: u32,
        first_task: u32,
        plans: Arc<Vec<u8>>,
        chunk: Option<TaskChunk>,
    ) {
        let txn_id = TxnId::from(txn);
        let Some(assembly) = self.parts.assemblies.get_mut(&txn_id) else {
            return;
        };
        if assembly.abandoned || assembly.is_complete() || assembly.received.contains_key(&index) {
            return;
        }
        if let Err(err) = self.parts.spill.store_part(
            txn_id,
            assembly.tenant_id,
            &mut assembly.received_bytes,
            &mut assembly.received,
            PartEntry {
                index,
                first_task,
                plans,
                chunk,
            },
        ) {
            let captured = match &err {
                PartsError::SpillQuotaExceeded {
                    tenant_id,
                    used,
                    requested,
                    limit,
                } => AssemblySpillError::QuotaExceeded {
                    tenant_id: *tenant_id,
                    used: *used,
                    requested: *requested,
                    limit: *limit,
                },
                other => AssemblySpillError::Other(other.to_string()),
            };
            assembly.spill_error.get_or_insert(captured);
            self.parts.spill.remove(txn_id);
            // Insert a marker entry so missing count still closes cleanly instead
            // of stalling awaiting locks when spill fails.
            assembly.received.insert(
                index,
                ReceivedPart {
                    first_task,
                    stored: StoredPart::InMemory(Arc::new(Vec::new())),
                    chunk,
                },
            );
        }
        let complete = assembly.is_complete();
        if complete && let Some(awaiting) = self.parts.awaiting.remove(&txn_id) {
            self.dispatch_or_barrier(awaiting.txn, txn_id, awaiting.lock_owner);
        }
    }

    /// The sequencer abandoned `txn`: it lost parts.
    pub(in crate::control::cluster::calvin::scheduler::driver::core) fn receive_parts_abandoned(
        &mut self,
        txn: TxnIdWire,
    ) {
        let txn_id = TxnId::from(txn);
        let Some(assembly) = self.parts.assemblies.get_mut(&txn_id) else {
            return;
        };
        if assembly.is_complete() {
            return;
        }
        assembly.abandoned = true;
        assembly.received.clear();
        self.parts.spill.remove(txn_id);
        warn!(
            vshard_id = self.vshard_id,
            epoch = txn_id.epoch,
            position = txn_id.position,
            "calvin scheduler: multi-part txn abandoned before its parts arrived"
        );
        if let Some(awaiting) = self.parts.awaiting.remove(&txn_id) {
            self.parts.remove_assembly(txn_id);
            self.on_unpending_txn_complete(txn_id, awaiting.lock_owner);
        }
    }
}
