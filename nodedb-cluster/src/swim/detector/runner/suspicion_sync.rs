// SPDX-License-Identifier: BUSL-1.1

//! Suspicion timer upkeep for the failure detector: the two operations that
//! hold the suspicion table across a membership change.

use tokio::time::Instant;

use crate::swim::member::MemberState;
use crate::swim::member::record::MemberUpdate;
use crate::swim::membership::MergeOutcome;

use super::FailureDetector;

impl FailureDetector {
    /// Apply `update`, then arm or cancel the member's suspicion timer.
    ///
    /// The suspicion table locks before the membership changes and stays
    /// locked until the timer follows it. `on_tick` and `on_incoming` run
    /// concurrently, so without this a `Suspect` could apply, an `Alive` for
    /// the same member could apply and cancel nothing, and the first would
    /// then arm a timer for a member that is already alive again.
    pub(super) async fn apply_and_sync_suspicion(&self, update: &MemberUpdate) -> MergeOutcome {
        let mut suspicion = self.suspicion.lock().await;
        let outcome = self.apply_and_notify(update);
        if matches!(outcome, MergeOutcome::Insert | MergeOutcome::Apply) {
            match update.state {
                MemberState::Suspect => {
                    let size = self.membership.len();
                    suspicion.arm(update.node_id.clone(), Instant::now(), &self.cfg, size);
                }
                MemberState::Alive | MemberState::Dead | MemberState::Left => {
                    suspicion.cancel(&update.node_id);
                }
            }
        }
        outcome
    }

    /// Promote every suspect whose timer expired. The suspicion table stays
    /// locked while the promotions apply, so an `Alive` cannot slip in
    /// between the drain and a promotion.
    pub(super) async fn expire_suspicions(&self) {
        let now = Instant::now();
        let mut suspicion = self.suspicion.lock().await;
        for node_id in suspicion.drain_expired(now) {
            // Only a member still `Suspect` is promoted. A timer that
            // outlived its suspicion must not kill a live node.
            let Some(member) = self.membership.get(&node_id) else {
                continue;
            };
            if member.state != MemberState::Suspect {
                continue;
            }
            let dead_update = MemberUpdate {
                node_id: node_id.clone(),
                addr: member.addr.to_string(),
                state: MemberState::Dead,
                incarnation: member.incarnation,
            };
            self.apply_and_notify(&dead_update);
        }
    }
}
