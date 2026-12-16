// SPDX-License-Identifier: BUSL-1.1

//! Create and list cluster restore points.

use crate::control::metadata_proposer::propose_restore_point;
use crate::control::security::catalog::restore_points::StoredRestorePoint;
use crate::control::state::SharedState;

#[derive(Debug, thiserror::Error)]
pub enum RestorePointError {
    #[error(transparent)]
    Node(#[from] crate::Error),
}

impl From<RestorePointError> for crate::Error {
    fn from(e: RestorePointError) -> Self {
        match e {
            RestorePointError::Node(inner) => inner,
        }
    }
}

/// Create a cluster restore point at this node's HLC now, and wait until this
/// node applied it. Every node then cuts each group it hosts at the point.
pub async fn create_restore_point(
    state: &SharedState,
) -> Result<StoredRestorePoint, RestorePointError> {
    let hlc = point_watermark(state);
    // Parks the proposal after the watermark is taken until the test releases
    // it: a test orders a metadata entry stamped at or above the watermark
    // before the point.
    #[cfg(feature = "failpoints")]
    crate::control::fail_gate::wait(
        crate::fail_point::FailScope::Node(state.node_id),
        "restore_point::after_watermark",
    )
    .await;
    let created_at_ms = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| u64::try_from(d.as_millis()).unwrap_or(u64::MAX))
        .unwrap_or(0);
    let id = propose_restore_point(state, hlc, created_at_ms).await?;
    Ok(StoredRestorePoint {
        id,
        hlc,
        created_at_ms,
    })
}

/// A restore point's watermark. Every node cuts at it, and it names the
/// cut's Calvin marker, so it is minted like a backup's: no other cut of this
/// node shares it. Every later stamp of this node lies above it.
fn point_watermark(state: &SharedState) -> u64 {
    let hlc = crate::control::backup::cut::backup_watermark(state);
    state
        .hlc_clock
        .update(nodedb_types::Hlc::new(hlc.saturating_add(1), 0));
    hlc
}

/// Every restore point this node applied, oldest first.
pub fn list_restore_points(
    state: &SharedState,
) -> Result<Vec<StoredRestorePoint>, RestorePointError> {
    Ok(state.credentials.catalog().list_restore_points()?)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Two restore points at one clock reading get two markers, so the
    /// second never resolves on the first's passed marker.
    #[test]
    fn two_restore_points_never_share_a_marker() {
        let dir = tempfile::tempdir().expect("tempdir");
        let wal = std::sync::Arc::new(
            crate::wal::WalManager::open_for_testing(&dir.path().join("point.wal"))
                .expect("open wal"),
        );
        let (dispatcher, _sides) = crate::bridge::dispatch::Dispatcher::new(1, 64);
        let state = SharedState::new(dispatcher, wal).expect("shared state");
        let lead = nodedb_types::wall_now_ns().saturating_add(60_000_000_000);
        state.hlc_clock.update(nodedb_types::Hlc::new(lead, 0));
        let first = point_watermark(&state);
        state.calvin.cuts.register(1);
        state.calvin.cuts.note_passed(1, first);
        let second = point_watermark(&state);
        assert_ne!(first, second, "two restore points share one marker");
        assert!(first >= lead && second.abs_diff(lead) < 1_000_000);
        assert_eq!(state.calvin.cuts.lagging(second), vec![1]);
        assert!(
            state.hlc_clock.now().wall_ns > second,
            "a later stamp lies at the point"
        );
    }
}
