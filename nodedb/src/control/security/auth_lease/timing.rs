// SPDX-License-Identifier: BUSL-1.1

//! Lease durations derived from the Raft timing.
//!
//! - **Lease:** the minimum election timeout. A leader that loses its
//!   quorum is replaced no sooner than that, the same bound Raft leader
//!   leases rely on.
//! - **Skew margin:** the heartbeat interval. The holder ends its lease this
//!   much before the leader does, so a holder clock that runs slow by up to
//!   the heartbeat-to-election ratio never outlives the leader's view.
//! - **Renewal:** every heartbeat interval. A holder that covers a change
//!   renews within one heartbeat, so an acknowledgement waits about one
//!   heartbeat when every node is healthy.
//! - **Reply margin:** the heartbeat interval. The leader answers a renewal
//!   or a barrier this much before the holder's read timeout ends. The reply
//!   then reaches the holder before the holder gives up on it.

use std::time::{Duration, Instant};

/// Lease durations of one cluster.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LeaseTiming {
    /// How long a granted lease runs on the leader's clock.
    pub lease: Duration,
    /// How much earlier a holder ends its lease than the leader.
    pub skew_margin: Duration,
    /// How often a holder renews.
    pub renew_every: Duration,
    /// How much earlier the leader's reply deadline ends than the holder's
    /// read timeout.
    pub reply_margin: Duration,
}

impl LeaseTiming {
    /// Derive the timing from the Raft election timeout and heartbeat.
    pub fn from_raft(
        election_timeout_min: Duration,
        heartbeat_interval: Duration,
    ) -> crate::Result<Self> {
        if heartbeat_interval.is_zero() || heartbeat_interval >= election_timeout_min {
            return Err(crate::Error::Config {
                detail: format!(
                    "authorization lease: heartbeat interval {heartbeat_interval:?} must be \
                     non-zero and below the minimum election timeout {election_timeout_min:?}"
                ),
            });
        }
        Ok(Self {
            lease: election_timeout_min,
            skew_margin: heartbeat_interval,
            renew_every: heartbeat_interval,
            reply_margin: heartbeat_interval,
        })
    }

    /// The longest the leader spends confirming its leadership and loading
    /// floors for one reply. It ends a reply margin inside the lease.
    /// [`Self::from_raft`] keeps it non-zero: the heartbeat is below the lease.
    pub fn leader_budget(&self) -> Duration {
        self.lease.saturating_sub(self.reply_margin)
    }

    /// How long a planning path waits for a renewal once it found the lease
    /// lapsed.
    ///
    /// A lease lapses when a round runs long, and that round is still in
    /// flight. The grace covers one whole round: up to one renewal interval
    /// for its coverage wait, plus the holder's read timeout for its reply.
    /// A round that the leader answers in time then admits the statement.
    /// The wait holds no guard, and the lease check after it decides.
    pub fn lapse_grace(&self) -> Duration {
        self.renew_every + self.rpc_read_timeout(Duration::ZERO)
    }

    /// The holder's read timeout for an RPC whose leader handler first waits
    /// up to `wait`, then spends up to [`Self::leader_budget`].
    ///
    /// It exceeds the handler's own deadline by the reply margin. A slow
    /// reply then still arrives, and a read timeout means the leader is
    /// unreachable rather than busy.
    pub fn rpc_read_timeout(&self, wait: Duration) -> Duration {
        wait + self.leader_budget() + self.reply_margin
    }

    /// When a lease the leader granted for `granted`, requested at `sent_at`
    /// on the holder's clock, ends on the holder's clock.
    ///
    /// The leader starts its lease no earlier than it received the request,
    /// which is after `sent_at`. Ending at `sent_at + granted - skew_margin`
    /// therefore ends first on any holder clock that runs no slower than the
    /// margin allows.
    pub fn holder_expiry(&self, sent_at: Instant, granted: Duration) -> Instant {
        sent_at + granted.saturating_sub(self.skew_margin)
    }
}

#[cfg(test)]
#[path = "timing_tests.rs"]
mod tests;
