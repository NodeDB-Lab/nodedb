// SPDX-License-Identifier: BUSL-1.1

//! Voter check before a cut-over.

use std::time::{Duration, Instant};

use crate::conf_change::{ConfChange, ConfChangeType};
use crate::error::{ClusterError, Result};

use super::executor::MigrationExecutor;

const PROMOTE_WAIT: Duration = Duration::from_secs(60);
const PROMOTE_POLL: Duration = Duration::from_millis(50);

/// Make sure the cut-over target votes in `group_id` before leadership moves
/// to it.
///
/// The `PromoteLearner` checkpoint is written when the conf change is
/// proposed, so a resume from it can find the target still a learner. A
/// learner is promoted again and awaited. A target the group does not list
/// as a learner passes through unchanged.
pub(super) async fn ensure_target_voter(
    ex: &MigrationExecutor,
    group_id: u64,
    target_node: u64,
) -> Result<()> {
    let is_learner = {
        let mr = ex.multi_raft.lock().unwrap_or_else(|p| p.into_inner());
        mr.group_membership(group_id)
            .is_some_and(|m| m.learners.contains(&target_node) && !m.voters.contains(&target_node))
    };
    if !is_learner {
        return Ok(());
    }
    {
        let promote = ConfChange {
            change_type: ConfChangeType::PromoteLearner,
            node_id: target_node,
        };
        let mut mr = ex.multi_raft.lock().unwrap_or_else(|p| p.into_inner());
        mr.propose_conf_change(group_id, &promote)?;
    }
    let deadline = Instant::now() + PROMOTE_WAIT;
    loop {
        let voting = {
            let mr = ex.multi_raft.lock().unwrap_or_else(|p| p.into_inner());
            mr.group_membership(group_id)
                .is_some_and(|m| m.voters.contains(&target_node))
        };
        if voting {
            return Ok(());
        }
        if Instant::now() >= deadline {
            return Err(ClusterError::Transport {
                detail: format!(
                    "node {target_node} did not become a voter of group {group_id} within {}s",
                    PROMOTE_WAIT.as_secs()
                ),
            });
        }
        tokio::time::sleep(PROMOTE_POLL).await;
    }
}
