// SPDX-License-Identifier: BUSL-1.1

use std::time::Duration;

use serde::{Deserialize, Serialize};

/// Read consistency level for queries.
///
/// Controls the trade-off between freshness and latency. Every query carries
/// a consistency level that determines how the read is routed and which
/// snapshot watermark is used.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
pub enum ReadConsistency {
    /// Leader-read after commit index >= required LSN.
    /// Default for metadata, constraints, and transactional reads.
    #[default]
    Strong,

    /// Follower read allowed if replication lag <= the specified duration.
    /// Good for dashboards, analytics, and read-heavy workloads that
    /// tolerate bounded staleness.
    BoundedStaleness(Duration),

    /// Local read for CRDT edge sync where monotonic convergence is acceptable.
    /// Fastest option — reads from local replica without any freshness check.
    Eventual,
}

impl ReadConsistency {
    /// Returns true if this level requires reading from the Raft leader.
    pub fn requires_leader(&self) -> bool {
        matches!(self, ReadConsistency::Strong)
    }

    /// Maximum acceptable staleness. `None` for Strong (must be fresh)
    /// and Eventual (any staleness accepted).
    pub fn max_staleness(&self) -> Option<Duration> {
        match self {
            ReadConsistency::BoundedStaleness(d) => Some(*d),
            _ => None,
        }
    }
}

#[cfg(test)]
#[path = "consistency_tests.rs"]
mod tests;
