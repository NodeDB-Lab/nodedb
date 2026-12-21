// SPDX-License-Identifier: BUSL-1.1

//! Which mirror databases need an applier, and where each one resumes.
//!
//! The applier supervisor reads this set on every pass, so a restart and a new
//! `MIRROR DATABASE` take one path. A reboot fetches no fresh capture: each
//! source group resumes from the replicated cut state.
//!
//! A `Promoted` mirror is a normal writable database and follows no source.
//!
//! A mirror with no ready cut starts from bootstrap.

use nodedb_types::{DatabaseId, MirrorGroupPosition, MirrorMode, MirrorStatus};

use crate::control::security::catalog::SystemCatalog;

/// One mirror database's restart decision.
#[derive(Debug)]
pub struct MirrorRestartDecision {
    /// The mirror's id, which is the source database's id.
    pub database: DatabaseId,
    pub database_name: String,
    /// The name `[mirror.sources]` knows the source cluster by.
    pub source_cluster: String,
    pub source_database_name: String,
    pub mode: MirrorMode,
    pub status: MirrorStatus,
    /// The newest source cut that committed in every mirror group.
    pub ready_cut: u64,
    /// Where each source group resumes.
    pub positions: Vec<MirrorGroupPosition>,
    pub needs_bootstrap: bool,
}

impl MirrorRestartDecision {
    /// Whether an applier has work on this mirror. A failed mirror waits for an
    /// operator, and a promoting one ends on its own path.
    pub fn wants_applier(&self) -> bool {
        match self.status {
            MirrorStatus::Bootstrapping { .. }
            | MirrorStatus::Following
            | MirrorStatus::Degraded
            | MirrorStatus::Disconnected => true,
            MirrorStatus::Promoting { .. }
            | MirrorStatus::Failed { .. }
            | MirrorStatus::Promoted => false,
        }
    }
}

/// Every mirror in `catalog` that is not promoted.
///
/// A cut state that does not read fails the enumeration: a guessed position
/// applies entries twice, or skips them.
pub fn enumerate_resumable_mirrors(
    catalog: &SystemCatalog,
) -> crate::Result<Vec<MirrorRestartDecision>> {
    let mut decisions = Vec::new();
    for db in catalog.list_databases()? {
        let Some(origin) = db.mirror_origin else {
            continue;
        };
        if matches!(origin.status, MirrorStatus::Promoted) {
            continue;
        }
        let cut_state = catalog.get_mirror_cut_state(db.id)?.unwrap_or_default();
        decisions.push(MirrorRestartDecision {
            database: db.id,
            database_name: db.name,
            source_cluster: origin.source_cluster,
            source_database_name: origin.source_database_name,
            mode: origin.mode,
            status: origin.status,
            ready_cut: cut_state.ready_cut,
            needs_bootstrap: cut_state.ready_cut == 0,
            positions: cut_state.positions,
        });
    }
    Ok(decisions)
}

#[cfg(test)]
#[path = "restart_tests.rs"]
mod tests;
