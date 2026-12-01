// SPDX-License-Identifier: BUSL-1.1

//! Deterministic fault-injection state for [`super::transport::NexarTransport`].
//!
//! Keeps production hot paths lock-free: when no fault hook is configured,
//! [`TransportFaults::active`] is `false` and every check returns after a
//! single `Acquire` atomic load without locking or yielding.

use std::collections::HashSet;
use std::sync::RwLock;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::Duration;

use crate::error::{ClusterError, Result};

#[derive(Default)]
struct FaultConfig {
    severed: HashSet<u64>,
    drop_every: u64,
    delay: Duration,
}

/// Outbound and directional-reply fault controls for one [`NexarTransport`].
///
/// [`NexarTransport`]: super::transport::NexarTransport
pub(crate) struct TransportFaults {
    local_node_id: u64,
    /// `true` whenever at least one sever, drop cadence, or delay is set.
    active: AtomicBool,
    /// `true` whenever `state.severed` is non-empty.
    has_severed: AtomicBool,
    /// Deterministic outbound drop cadence (`0` = disabled; `n` = drop every `n`-th attempt).
    drop_every: AtomicU64,
    /// Monotonic outbound attempt counter paired with `drop_every`.
    send_counter: AtomicU64,
    /// Fixed outbound artificial delay in nanoseconds (`0` = disabled).
    delay_nanos: AtomicU64,
    state: RwLock<FaultConfig>,
}

impl TransportFaults {
    pub(crate) fn new(local_node_id: u64) -> Self {
        Self {
            local_node_id,
            active: AtomicBool::new(false),
            has_severed: AtomicBool::new(false),
            drop_every: AtomicU64::new(0),
            send_counter: AtomicU64::new(0),
            delay_nanos: AtomicU64::new(0),
            state: RwLock::new(FaultConfig::default()),
        }
    }

    /// Stop sending to `peer` (both outbound RPCs and replies to `peer`).
    pub(crate) fn sever(&self, peer: u64) {
        let mut cfg = self.state.write().unwrap_or_else(|p| p.into_inner());
        cfg.severed.insert(peer);
        self.sync_atomics(&cfg);
    }

    /// Resume sending to `peer`.
    pub(crate) fn heal(&self, peer: u64) {
        let mut cfg = self.state.write().unwrap_or_else(|p| p.into_inner());
        cfg.severed.remove(&peer);
        self.sync_atomics(&cfg);
    }

    /// Deterministically drop every `every`-th outbound send attempt (`0` disables).
    pub(crate) fn set_drop_every(&self, every: u64) {
        let mut cfg = self.state.write().unwrap_or_else(|p| p.into_inner());
        cfg.drop_every = every;
        self.send_counter.store(0, Ordering::Release);
        self.sync_atomics(&cfg);
    }

    /// Delay every outbound send attempt by `delay` (`Duration::ZERO` disables).
    pub(crate) fn set_delay(&self, delay: Duration) {
        let mut cfg = self.state.write().unwrap_or_else(|p| p.into_inner());
        cfg.delay = delay;
        self.sync_atomics(&cfg);
    }

    /// Clear every sever, drop cadence, and artificial delay.
    pub(crate) fn clear(&self) {
        let mut cfg = self.state.write().unwrap_or_else(|p| p.into_inner());
        cfg.severed.clear();
        cfg.drop_every = 0;
        cfg.delay = Duration::ZERO;
        self.send_counter.store(0, Ordering::Release);
        self.sync_atomics(&cfg);
    }

    /// `true` iff this node is currently severed from `peer`.
    pub(crate) fn is_severed(&self, peer: u64) -> bool {
        if !self.has_severed.load(Ordering::Acquire) {
            return false;
        }
        self.state
            .read()
            .unwrap_or_else(|p| p.into_inner())
            .severed
            .contains(&peer)
    }

    /// Refuse a send or reply when `target` is severed.
    pub(crate) fn check_not_severed(&self, target: u64) -> Result<()> {
        if self.is_severed(target) {
            return Err(ClusterError::Transport {
                detail: format!("node {} is severed from node {target}", self.local_node_id),
            });
        }
        Ok(())
    }

    /// Apply configured faults before an outbound send attempt reaches the wire.
    ///
    /// Returns an unsent `ClusterError::Transport` when `target` is severed or
    /// the deterministic drop cadence triggers; otherwise sleeps for `delay`
    /// if configured.
    pub(crate) async fn before_outbound_send(&self, target: u64) -> Result<()> {
        if !self.active.load(Ordering::Acquire) {
            return Ok(());
        }
        self.check_not_severed(target)?;

        let every = self.drop_every.load(Ordering::Acquire);
        if every > 0 {
            let attempt = self.send_counter.fetch_add(1, Ordering::Relaxed) + 1;
            if attempt.is_multiple_of(every) {
                return Err(ClusterError::Transport {
                    detail: format!(
                        "fault injection dropped outbound RPC #{attempt} from node {} to node {target}",
                        self.local_node_id
                    ),
                });
            }
        }

        let delay_ns = self.delay_nanos.load(Ordering::Acquire);
        if delay_ns > 0 {
            tokio::time::sleep(Duration::from_nanos(delay_ns)).await;
        }
        Ok(())
    }

    fn sync_atomics(&self, cfg: &FaultConfig) {
        let has_severed = !cfg.severed.is_empty();
        let delay_ns = u64::try_from(cfg.delay.as_nanos()).unwrap_or(u64::MAX);
        self.has_severed.store(has_severed, Ordering::Release);
        self.drop_every.store(cfg.drop_every, Ordering::Release);
        self.delay_nanos.store(delay_ns, Ordering::Release);
        self.active.store(
            has_severed || cfg.drop_every > 0 || delay_ns > 0,
            Ordering::Release,
        );
    }
}

#[cfg(test)]
mod tests {
    use std::time::Instant;

    use super::super::transport::tests::serve_echo;
    use super::*;
    use crate::rpc_codec::{PingRequest, RaftRpc};

    fn ping(sender_id: u64) -> RaftRpc {
        RaftRpc::Ping(PingRequest {
            sender_id,
            topology_version: 0,
            oldest_snapshot: crate::snapshot_board::NO_SNAPSHOT_REPORT,
        })
    }

    #[tokio::test]
    async fn drop_every_drops_deterministically_and_clear_resets() {
        let faults = TransportFaults::new(1);
        assert!(!faults.active.load(Ordering::Acquire));

        faults.set_drop_every(3);
        let mut outcomes = Vec::new();
        for _ in 0..6 {
            outcomes.push(faults.before_outbound_send(2).await.is_ok());
        }
        assert_eq!(outcomes, vec![true, true, false, true, true, false]);

        faults.clear();
        assert!(!faults.active.load(Ordering::Acquire));
        for _ in 0..4 {
            assert!(faults.before_outbound_send(2).await.is_ok());
        }
    }

    #[tokio::test]
    async fn directional_sever_blocks_server_replies_and_heal_restores() {
        let (server, client, _shutdown) = serve_echo().await;

        // One-way sever: server refuses to answer client, while client is not severed from server.
        server.sever(2);
        let ping_err = client.send_rpc(1, ping(2)).await.unwrap_err();
        assert!(
            ping_err.is_link_failure(),
            "expected link failure when server drops Ping reply, got: {ping_err:?}"
        );
        let non_idempotent = RaftRpc::TopologyUpdate(crate::rpc_codec::TopologyUpdate {
            version: 1,
            nodes: vec![],
        });
        let unanswered_err = client.send_rpc(1, non_idempotent).await.unwrap_err();
        assert!(
            matches!(unanswered_err, ClusterError::Unanswered { node_id: 1, .. }),
            "expected Unanswered for non-resend-safe RPC when server drops reply, got: {unanswered_err:?}"
        );

        server.heal(2);
        let reply = client.send_probe_rpc(1, ping(2)).await.expect("healed");
        assert!(matches!(reply, RaftRpc::Pong(_)));
    }

    #[tokio::test]
    async fn transport_drop_every_and_delay_work_end_to_end() {
        let (_server, client, _shutdown) = serve_echo().await;

        client.set_drop_every(3);
        let mut probe_results = Vec::new();
        for _ in 0..6 {
            probe_results.push(client.send_probe_rpc(1, ping(2)).await);
        }
        assert!(probe_results[0].is_ok());
        assert!(probe_results[1].is_ok());
        assert!(
            probe_results[2]
                .as_ref()
                .is_err_and(ClusterError::is_unsent)
        );
        assert!(probe_results[3].is_ok());
        assert!(probe_results[4].is_ok());
        assert!(
            probe_results[5]
                .as_ref()
                .is_err_and(ClusterError::is_unsent)
        );

        // Retried RPC succeeds transparently when 1 in 3 attempts drops.
        for _ in 0..4 {
            assert!(client.send_rpc(1, ping(2)).await.is_ok());
        }

        client.set_drop_every(0);
        client.set_delay(Duration::from_millis(30));
        let start = Instant::now();
        assert!(client.send_rpc(1, ping(2)).await.is_ok());
        assert!(start.elapsed() >= Duration::from_millis(25));

        client.clear_faults();
    }
}
