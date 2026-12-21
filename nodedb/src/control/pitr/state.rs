// SPDX-License-Identifier: BUSL-1.1

//! PITR state shared across the Control Plane: this node life, the base
//! snapshot catalog, the cold keys and chunk ids kept bases pin, and the
//! outcome of the last base snapshot run.

use std::collections::HashMap;
use std::sync::atomic::Ordering;
use std::sync::{Arc, Mutex, OnceLock, RwLock};

use super::node_life::NodeLife;
use super::pins::ColdPins;
use super::restore_point::{RecordedCut, RecordedCuts};
use crate::control::metrics::SystemMetrics;
use crate::storage::snapshot::SnapshotCatalog;

/// The last base snapshot run that failed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PitrFailure {
    pub at_unix_secs: u64,
    pub detail: String,
}

#[derive(Default)]
pub struct PitrState {
    /// Set at boot when PITR is on.
    life: OnceLock<NodeLife>,
    /// Set at boot on a cluster node. A base captures it beside the system catalog.
    cluster_catalog: OnceLock<Arc<nodedb_cluster::ClusterCatalog>>,
    /// Bases of this node life that retention kept.
    catalog: RwLock<SnapshotCatalog>,
    /// Cold keys the kept bases reference. Async so a deleter holds it across
    /// its check and its delete.
    cold_pins: tokio::sync::RwLock<ColdPins>,
    /// Chunk ids the kept bases and the bases in progress list.
    chunk_pins: tokio::sync::RwLock<ColdPins>,
    last_failure: Mutex<Option<PitrFailure>>,
    /// The cut barriers the system catalog held at boot, and those a
    /// snapshot install carried since.
    recorded_cuts: Arc<RecordedCuts>,
    /// Each group's durable applied index, as this life saved it.
    durable_applied: Mutex<HashMap<u64, u64>>,
}

impl PitrState {
    /// Install this node life. A second install keeps the first.
    pub fn install_life(&self, life: NodeLife) {
        let _ = self.life.set(life);
    }

    pub fn life(&self) -> Option<&NodeLife> {
        self.life.get()
    }

    /// Install the cluster catalog. A second install keeps the first.
    pub fn install_cluster_catalog(&self, catalog: Arc<nodedb_cluster::ClusterCatalog>) {
        let _ = self.cluster_catalog.set(catalog);
    }

    pub fn cluster_catalog(&self) -> Option<&Arc<nodedb_cluster::ClusterCatalog>> {
        self.cluster_catalog.get()
    }

    /// Add the cut barriers read from the system catalog at boot.
    pub fn install_recorded_cuts(&self, cuts: Vec<RecordedCut>) {
        self.recorded_cuts.record(&cuts);
    }

    /// The cut barriers the apply loop reads beyond the ones it applies.
    pub fn recorded_cuts(&self) -> Arc<RecordedCuts> {
        Arc::clone(&self.recorded_cuts)
    }

    /// Note that `group_id`'s durable applied index reached `index`.
    pub fn note_durable_applied(&self, group_id: u64, index: u64) {
        let mut held = self
            .durable_applied
            .lock()
            .unwrap_or_else(|p| p.into_inner());
        let slot = held.entry(group_id).or_insert(0);
        *slot = (*slot).max(index);
    }

    /// `group_id`'s durable applied index as this life saved it, `0` before
    /// the first save.
    pub fn durable_applied(&self, group_id: u64) -> u64 {
        self.durable_applied
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .get(&group_id)
            .copied()
            .unwrap_or(0)
    }

    /// Every cold object delete or overwrite holds the read lock across its
    /// pin check and the operation. A base pins its keys under the write lock.
    pub fn cold_pins(&self) -> &tokio::sync::RwLock<ColdPins> {
        &self.cold_pins
    }

    /// Every chunk delete holds the read lock across its pin check and the
    /// delete. A base pins its chunk ids under the write lock before it
    /// checks which chunks the store holds.
    pub fn chunk_pins(&self) -> &tokio::sync::RwLock<ColdPins> {
        &self.chunk_pins
    }

    /// A copy of the catalog, for restore planning.
    pub fn catalog(&self) -> SnapshotCatalog {
        self.catalog
            .read()
            .unwrap_or_else(|p| p.into_inner())
            .clone()
    }

    /// Replace the catalog and publish its base count.
    pub fn replace_catalog(&self, catalog: SnapshotCatalog, metrics: Option<&SystemMetrics>) {
        let bases = base_count(&catalog);
        *self.catalog.write().unwrap_or_else(|p| p.into_inner()) = catalog;
        if let Some(metrics) = metrics {
            metrics.pitr_base_snapshots.store(bases, Ordering::Relaxed);
        }
    }

    pub fn last_failure(&self) -> Option<PitrFailure> {
        self.last_failure
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .clone()
    }

    /// Record a base that completed at `at_unix_secs`.
    pub fn record_success(&self, metrics: Option<&SystemMetrics>, at_unix_secs: u64) {
        if let Some(metrics) = metrics {
            metrics
                .pitr_base_last_success_timestamp_seconds
                .store(at_unix_secs, Ordering::Relaxed);
        }
    }

    /// Record a run that failed at `at_unix_secs`.
    pub fn record_failure(
        &self,
        metrics: Option<&SystemMetrics>,
        error: &crate::Error,
        at_unix_secs: u64,
    ) {
        *self.last_failure.lock().unwrap_or_else(|p| p.into_inner()) = Some(PitrFailure {
            at_unix_secs,
            detail: error.to_string(),
        });
        if let Some(metrics) = metrics {
            metrics
                .pitr_base_last_failure_timestamp_seconds
                .store(at_unix_secs, Ordering::Relaxed);
            metrics
                .pitr_base_failures_total
                .fetch_add(1, Ordering::Relaxed);
        }
    }
}

/// Every snapshot is a full base, incremental ones included.
fn base_count(catalog: &SnapshotCatalog) -> u64 {
    catalog.len() as u64
}

/// Seconds since the Unix epoch.
pub fn unix_now_secs() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs()
}

#[cfg(test)]
#[path = "state_tests.rs"]
mod tests;
