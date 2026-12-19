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

#[cfg(test)]
mod tests {
    use std::sync::{Arc, Mutex, RwLock};

    use nodedb_raft::message::AppendEntriesResponse;

    use super::*;
    use crate::routing::RoutingTable;
    use crate::topology::ClusterTopology;

    /// Tick the group, apply every committed conf change, and report applied.
    fn drive(mr: &Mutex<crate::multi_raft::MultiRaft>) {
        let mut mr = mr.lock().unwrap();
        mr.wait_all_durable_blocking().unwrap();
        for (group_id, ready) in mr.tick().unwrap().groups {
            for entry in &ready.committed_entries {
                if let Some(change) = ConfChange::from_entry_data(&entry.data) {
                    mr.apply_conf_change(group_id, &change).unwrap();
                }
            }
            if let Some(last) = ready.committed_entries.last() {
                mr.advance_applied(group_id, last.index).unwrap();
            }
        }
    }

    fn executor_with_learner(
        dir: &std::path::Path,
    ) -> (MigrationExecutor, Arc<Mutex<crate::multi_raft::MultiRaft>>) {
        let rt = RoutingTable::uniform(1, &[1], 1);
        let mut mr = crate::multi_raft::MultiRaft::new(1, rt.clone(), dir.to_path_buf());
        mr.add_group(0, vec![]).unwrap();
        for node in mr.groups_mut().values_mut() {
            node.election_deadline_override(
                std::time::Instant::now() - std::time::Duration::from_millis(1),
            );
        }
        mr.tick().unwrap();
        mr.wait_all_durable_blocking().unwrap();
        mr.tick().unwrap();
        mr.apply_conf_change(
            0,
            &ConfChange {
                change_type: ConfChangeType::AddLearner,
                node_id: 2,
            },
        )
        .unwrap();
        let last = mr.groups_mut().get(&0).unwrap().last_log_index();
        let term = mr.groups_mut().get(&0).unwrap().current_term();
        mr.handle_append_entries_response(
            0,
            2,
            &AppendEntriesResponse {
                term,
                success: true,
                last_log_index: last,
                round: nodedb_raft::node::leader_lease::UNTRACKED_ROUND,
                replica: nodedb_raft::ReplicaState::Whole,
            },
        )
        .unwrap();
        let multi_raft = Arc::new(Mutex::new(mr));
        let transport = Arc::new(
            crate::transport::NexarTransport::new(
                1,
                "127.0.0.1:0".parse().unwrap(),
                crate::transport::credentials::TransportCredentials::Insecure,
            )
            .unwrap(),
        );
        let executor = MigrationExecutor::new(
            multi_raft.clone(),
            Arc::new(RwLock::new(rt)),
            Arc::new(RwLock::new(ClusterTopology::new())),
            transport,
        );
        (executor, multi_raft)
    }

    #[tokio::test]
    async fn a_learner_target_is_promoted_before_a_cutover() {
        let dir = tempfile::tempdir().unwrap();
        let (executor, multi_raft) = executor_with_learner(dir.path());
        let driver = {
            let multi_raft = Arc::clone(&multi_raft);
            tokio::spawn(async move {
                loop {
                    drive(&multi_raft);
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            })
        };

        ensure_target_voter(&executor, 0, 2).await.unwrap();
        driver.abort();

        let mr = multi_raft.lock().unwrap();
        let membership = mr.group_membership(0).unwrap();
        assert!(membership.voters.contains(&2));
        assert!(!membership.learners.contains(&2));
    }

    #[tokio::test]
    async fn a_voter_target_passes_through_unchanged() {
        let dir = tempfile::tempdir().unwrap();
        let (executor, multi_raft) = executor_with_learner(dir.path());
        // Node 1 votes already.
        ensure_target_voter(&executor, 0, 1).await.unwrap();
        let mr = multi_raft.lock().unwrap();
        assert!(mr.group_membership(0).unwrap().learners.contains(&2));
    }
}
