// SPDX-License-Identifier: BUSL-1.1

//! Single SWIM probe round.
//!
//! One probe round follows the Lifeguard sequence:
//!
//! 1. Pick a target via [`ProbeScheduler::next_target`].
//! 2. Send a `Ping` and wait `probe_timeout` for the matching `Ack`.
//! 3. If no `Ack` arrives, pick `k` helpers via
//!    [`ProbeScheduler::pick_helpers`] and send each a `PingReq`. Wait
//!    `probe_timeout` more for any forwarded `Ack`.
//! 4. On total failure, the target is reported back as [`ProbeOutcome::Suspect`]
//!    — the runner translates that into a suspicion-timer entry and a
//!    `Suspect` rumour applied to [`MembershipList`].
//!
//! The [`InflightProbes`] registry correlates outbound probe ids with
//! incoming `Ack`/`Nack` datagrams from the runner's recv loop.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use nodedb_types::NodeId;
use tokio::sync::oneshot;
use tokio::time::timeout;

use crate::swim::error::SwimError;
use crate::swim::incarnation::Incarnation;
use crate::swim::wire::{Ping, PingReq, ProbeId, SwimMessage};

use super::scheduler::ProbeScheduler;
use super::transport::Transport;
use crate::swim::dissemination::DisseminationQueue;
use crate::swim::membership::MembershipList;

/// Upper bound on concurrent inflight probes. The detector only issues a
/// handful per round so 4 096 is a safety ceiling, not a tuning knob.
const MAX_INFLIGHT: usize = 4096;

/// Registry of outstanding probe ids awaiting a response.
#[derive(Debug, Default)]
pub struct InflightProbes {
    map: Mutex<HashMap<ProbeId, oneshot::Sender<SwimMessage>>>,
}

impl InflightProbes {
    pub fn new() -> Self {
        Self::default()
    }

    /// Register a new probe id and return the receiver that fires when
    /// the matching `Ack`/`Nack` is routed via [`Self::resolve`].
    pub async fn register(
        &self,
        probe_id: ProbeId,
    ) -> Result<oneshot::Receiver<SwimMessage>, SwimError> {
        self.register_sync(probe_id)
    }

    fn register_sync(
        &self,
        probe_id: ProbeId,
    ) -> Result<oneshot::Receiver<SwimMessage>, SwimError> {
        let (tx, rx) = oneshot::channel();
        let mut guard = self.map.lock().unwrap_or_else(|p| p.into_inner());
        if guard.len() >= MAX_INFLIGHT {
            return Err(SwimError::ProbeInflightOverflow);
        }
        guard.insert(probe_id, tx);
        Ok(rx)
    }

    /// Register a probe id together with an RAII guard that forgets it on drop.
    pub(super) fn register_guarded(
        &self,
        probe_id: ProbeId,
    ) -> Result<(oneshot::Receiver<SwimMessage>, InflightGuard<'_>), SwimError> {
        let rx = self.register_sync(probe_id)?;
        Ok((
            rx,
            InflightGuard {
                inflight: self,
                probe_id,
            },
        ))
    }

    /// Drop a probe id without firing its receiver (timeouts / errors).
    pub async fn forget(&self, probe_id: ProbeId) {
        self.forget_sync(probe_id);
    }

    fn forget_sync(&self, probe_id: ProbeId) {
        self.map
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .remove(&probe_id);
    }

    /// Route an incoming `Ack`/`Nack` to the probe that registered
    /// `probe_id`. Does nothing if no match is found — late responses
    /// are discarded silently.
    pub async fn resolve(&self, probe_id: ProbeId, msg: SwimMessage) {
        let tx = self
            .map
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .remove(&probe_id);
        if let Some(tx) = tx {
            let _ = tx.send(msg);
        }
    }

    #[cfg(test)]
    pub fn len(&self) -> usize {
        self.map.lock().unwrap_or_else(|p| p.into_inner()).len()
    }

    #[cfg(test)]
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

/// RAII guard that removes an inflight probe registration on drop (error,
/// early return, timeout, or future cancellation).
pub(super) struct InflightGuard<'a> {
    inflight: &'a InflightProbes,
    probe_id: ProbeId,
}

impl Drop for InflightGuard<'_> {
    fn drop(&mut self) {
        self.inflight.forget_sync(self.probe_id);
    }
}

/// Owned RAII guard for spawned relay tasks.
pub(super) struct OwnedInflightGuard {
    inflight: Arc<InflightProbes>,
    probe_id: ProbeId,
}

impl OwnedInflightGuard {
    pub(super) fn new(inflight: Arc<InflightProbes>, probe_id: ProbeId) -> Self {
        Self { inflight, probe_id }
    }
}

impl Drop for OwnedInflightGuard {
    fn drop(&mut self) {
        self.inflight.forget_sync(self.probe_id);
    }
}

/// Outcome of [`execute_round`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ProbeOutcome {
    /// Target acked either directly or via a helper; no action required.
    Acked {
        target: NodeId,
        incarnation: Incarnation,
    },
    /// No peers to probe — cluster is solo.
    Idle,
    /// Target failed to respond; runner should mark it `Suspect` and
    /// arm a suspicion timer.
    Suspect { target: NodeId },
}

/// All inputs to a single probe round. Passed to [`ProbeRound::execute`]
/// instead of a long argument list so the call sites stay readable and
/// the compiler can tell us at a glance what each field means.
pub struct ProbeRound<'a, F: Fn() -> ProbeId> {
    pub scheduler: &'a mut ProbeScheduler,
    pub membership: &'a MembershipList,
    pub transport: &'a Arc<dyn Transport>,
    pub inflight: &'a Arc<InflightProbes>,
    pub dissemination: &'a Arc<DisseminationQueue>,
    pub probe_timeout: Duration,
    pub k_indirect: usize,
    pub max_piggyback: usize,
    pub fanout_lambda: u32,
    pub next_probe_id: F,
    pub local_incarnation: Incarnation,
}

impl<'a, F: Fn() -> ProbeId> ProbeRound<'a, F> {
    /// Execute the round. See the module-level docs for the Lifeguard
    /// sequence this implements.
    pub async fn execute(self) -> Result<ProbeOutcome, SwimError> {
        let Self {
            scheduler,
            membership,
            transport,
            inflight,
            dissemination,
            probe_timeout,
            k_indirect,
            max_piggyback,
            fanout_lambda,
            next_probe_id,
            local_incarnation,
        } = self;

        let fanout = DisseminationQueue::fanout_threshold(membership.len(), fanout_lambda);

        let Some((target_id, target_addr)) = scheduler.next_target(membership) else {
            return Ok(ProbeOutcome::Idle);
        };

        // ── Direct probe ────────────────────────────────────────────────
        let direct_id = next_probe_id();
        let (direct_rx, direct_guard) = inflight.register_guarded(direct_id)?;
        let local = membership.local_node_id().clone();
        transport
            .send(
                target_addr,
                SwimMessage::Ping(Ping {
                    probe_id: direct_id,
                    from: local.clone(),
                    incarnation: local_incarnation,
                    piggyback: dissemination.take_for_message(max_piggyback, fanout),
                }),
            )
            .await?;

        let direct_outcome = timeout(probe_timeout, direct_rx).await;
        drop(direct_guard);
        if let Ok(Ok(SwimMessage::Ack(ack))) = direct_outcome {
            return Ok(ProbeOutcome::Acked {
                target: target_id,
                incarnation: ack.incarnation,
            });
        }

        // ── Indirect probes ─────────────────────────────────────────────
        let helpers = scheduler.pick_helpers(membership, &target_id, k_indirect);
        if helpers.is_empty() {
            return Ok(ProbeOutcome::Suspect { target: target_id });
        }

        let mut indirect_guards = Vec::with_capacity(helpers.len());
        let mut indirect_rxs: Vec<(ProbeId, oneshot::Receiver<SwimMessage>)> =
            Vec::with_capacity(helpers.len());
        for (_, helper_addr) in &helpers {
            let pid = next_probe_id();
            let (rx, guard) = inflight.register_guarded(pid)?;
            indirect_guards.push(guard);
            indirect_rxs.push((pid, rx));
            transport
                .send(
                    *helper_addr,
                    SwimMessage::PingReq(PingReq {
                        probe_id: pid,
                        from: local.clone(),
                        target: target_id.clone(),
                        target_addr: target_addr.to_string(),
                        piggyback: dissemination.take_for_message(max_piggyback, fanout),
                    }),
                )
                .await?;
        }

        let any_ack = wait_for_any_ack(indirect_rxs, probe_timeout).await;
        drop(indirect_guards);

        if let Some(ack_inc) = any_ack {
            Ok(ProbeOutcome::Acked {
                target: target_id,
                incarnation: ack_inc,
            })
        } else {
            Ok(ProbeOutcome::Suspect { target: target_id })
        }
    }
}

/// Wait until any of the indirect probe receivers yields an `Ack`, or
/// until the timeout elapses. Returns the responder's incarnation on
/// success.
async fn wait_for_any_ack(
    mut rxs: Vec<(ProbeId, oneshot::Receiver<SwimMessage>)>,
    deadline: Duration,
) -> Option<Incarnation> {
    if rxs.is_empty() {
        return None;
    }
    let futs = rxs
        .drain(..)
        .map(|(_, rx)| async move {
            match rx.await {
                Ok(SwimMessage::Ack(ack)) => Some(ack.incarnation),
                _ => None,
            }
        })
        .collect::<Vec<_>>();
    let any = async move {
        let mut set = tokio::task::JoinSet::new();
        for fut in futs {
            set.spawn(fut);
        }
        while let Some(res) = set.join_next().await {
            if let Ok(Some(inc)) = res {
                return Some(inc);
            }
        }
        None
    };
    timeout(deadline, any).await.unwrap_or_default()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::swim::config::SwimConfig;
    use crate::swim::detector::transport::TransportFabric;
    use crate::swim::incarnation::Incarnation;
    use crate::swim::member::MemberState;
    use crate::swim::member::record::MemberUpdate;
    use crate::swim::wire::Ack;
    use std::net::{IpAddr, Ipv4Addr, SocketAddr};
    use std::sync::atomic::{AtomicU64, Ordering};

    fn addr(p: u16) -> SocketAddr {
        SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), p)
    }

    fn cfg() -> SwimConfig {
        SwimConfig {
            probe_interval: Duration::from_millis(100),
            probe_timeout: Duration::from_millis(40),
            indirect_probes: 2,
            suspicion_mult: 4,
            min_suspicion: Duration::from_millis(500),
            initial_incarnation: Incarnation::ZERO,
            max_piggyback: 6,
            fanout_lambda: 3,
        }
    }

    async fn membership_with_peers(
        local: &str,
        local_port: u16,
        peers: &[(&str, u16, MemberState)],
    ) -> Arc<MembershipList> {
        let list = Arc::new(MembershipList::new_local(
            NodeId::try_new(local).expect("test fixture"),
            addr(local_port),
            Incarnation::ZERO,
        ));
        for (id, port, state) in peers {
            list.apply(&MemberUpdate {
                node_id: NodeId::try_new(*id).expect("test fixture"),
                addr: addr(*port).to_string(),
                state: *state,
                incarnation: Incarnation::new(1),
            });
        }
        list
    }

    fn pid_gen(start: u64) -> impl Fn() -> ProbeId {
        let counter = AtomicU64::new(start);
        move || ProbeId::new(counter.fetch_add(1, Ordering::Relaxed))
    }

    #[tokio::test]
    async fn idle_when_no_peers() {
        let fab = TransportFabric::new();
        let local = Arc::new(fab.bind(addr(7000)).await) as Arc<dyn Transport>;
        let list = membership_with_peers("local", 7000, &[]).await;
        let mut sched = ProbeScheduler::with_seed(1);
        let inflight = Arc::new(InflightProbes::new());
        let dissemination = Arc::new(DisseminationQueue::new());
        let outcome = ProbeRound {
            scheduler: &mut sched,
            membership: &list,
            transport: &local,
            inflight: &inflight,
            dissemination: &dissemination,
            probe_timeout: cfg().probe_timeout,
            k_indirect: 2,
            max_piggyback: 6,
            fanout_lambda: 3,
            next_probe_id: pid_gen(1),
            local_incarnation: Incarnation::ZERO,
        }
        .execute()
        .await
        .expect("run");
        assert_eq!(outcome, ProbeOutcome::Idle);
    }

    #[tokio::test(start_paused = true)]
    async fn suspect_when_target_silent_and_no_helpers() {
        let fab = TransportFabric::new();
        let local = Arc::new(fab.bind(addr(7000)).await) as Arc<dyn Transport>;
        // Bind target so the send() does not drop unbinded, but never
        // reply — the probe round will time out naturally. Paused
        // runtime auto-advances the timeout once no task is runnable.
        let _silent_target = fab.bind(addr(7001)).await;
        let list = membership_with_peers("local", 7000, &[("n1", 7001, MemberState::Alive)]).await;
        let mut sched = ProbeScheduler::with_seed(1);
        let inflight = Arc::new(InflightProbes::new());
        let dissemination = Arc::new(DisseminationQueue::new());
        let outcome = ProbeRound {
            scheduler: &mut sched,
            membership: &list,
            transport: &local,
            inflight: &inflight,
            dissemination: &dissemination,
            probe_timeout: cfg().probe_timeout,
            k_indirect: 2,
            max_piggyback: 6,
            fanout_lambda: 3,
            next_probe_id: pid_gen(1),
            local_incarnation: Incarnation::ZERO,
        }
        .execute()
        .await
        .expect("run");
        assert_eq!(
            outcome,
            ProbeOutcome::Suspect {
                target: NodeId::try_new("n1").expect("test fixture")
            }
        );
    }

    #[tokio::test(start_paused = true)]
    async fn direct_ack_succeeds() {
        let fab = TransportFabric::new();
        let local = Arc::new(fab.bind(addr(7000)).await) as Arc<dyn Transport>;
        let target = fab.bind(addr(7001)).await;
        let list = membership_with_peers("local", 7000, &[("n1", 7001, MemberState::Alive)]).await;
        let mut sched = ProbeScheduler::with_seed(1);
        let inflight = Arc::new(InflightProbes::new());

        // Responder task: read the Ping and route an Ack back via the
        // inflight registry (simulating the runner).
        let inflight_responder = Arc::clone(&inflight);
        let responder = tokio::spawn(async move {
            let (_from, msg) = target.recv().await.expect("recv");
            match msg {
                SwimMessage::Ping(p) => {
                    inflight_responder
                        .resolve(
                            p.probe_id,
                            SwimMessage::Ack(Ack {
                                probe_id: p.probe_id,
                                from: NodeId::try_new("n1").expect("test fixture"),
                                incarnation: Incarnation::new(3),
                                piggyback: vec![],
                            }),
                        )
                        .await;
                }
                _ => panic!("expected Ping"),
            }
        });

        let dissemination = Arc::new(DisseminationQueue::new());
        let outcome = ProbeRound {
            scheduler: &mut sched,
            membership: &list,
            transport: &local,
            inflight: &inflight,
            dissemination: &dissemination,
            probe_timeout: cfg().probe_timeout,
            k_indirect: 2,
            max_piggyback: 6,
            fanout_lambda: 3,
            next_probe_id: pid_gen(1),
            local_incarnation: Incarnation::ZERO,
        }
        .execute()
        .await
        .expect("run");
        responder.await.expect("responder");
        assert_eq!(
            outcome,
            ProbeOutcome::Acked {
                target: NodeId::try_new("n1").expect("test fixture"),
                incarnation: Incarnation::new(3),
            }
        );
    }

    #[tokio::test]
    async fn indirect_ack_saves_target() {
        // No `start_paused` — paused time auto-advances timeouts
        // before polling channel-woken tasks, making the indirect
        // path race the timeout. With real time, the 40ms probe
        // timeout is ample for the in-memory fabric (sub-µs delivery).
        let fab = TransportFabric::new();
        let local = Arc::new(fab.bind(addr(7000)).await);
        let _silent = fab.bind(addr(7001)).await;
        let helper = Arc::new(fab.bind(addr(7002)).await);
        let list = membership_with_peers(
            "local",
            7000,
            &[
                ("n1", 7001, MemberState::Alive),
                ("n2", 7002, MemberState::Alive),
            ],
        )
        .await;
        let mut sched = ProbeScheduler::with_seed(1);
        let inflight = Arc::new(InflightProbes::new());

        // Helper task: respond to Ping (direct probe) with Ack and to
        // PingReq (indirect probe) with a forwarded Ack — mirrors the
        // production runner recv-loop + handle_ping_req path. The
        // scheduler may pick n2 as direct target or as indirect helper
        // depending on the shuffle seed, so both must be handled.
        let helper_t: Arc<dyn Transport> = helper.clone();
        let responder = tokio::spawn(async move {
            loop {
                let (from, msg) = match helper_t.recv().await {
                    Ok(v) => v,
                    Err(_) => return,
                };
                match msg {
                    SwimMessage::Ping(ping) => {
                        let _ = helper_t
                            .send(
                                from,
                                SwimMessage::Ack(Ack {
                                    probe_id: ping.probe_id,
                                    from: NodeId::try_new("n2").expect("test fixture"),
                                    incarnation: Incarnation::new(9),
                                    piggyback: vec![],
                                }),
                            )
                            .await;
                        return;
                    }
                    SwimMessage::PingReq(req) => {
                        let _ = helper_t
                            .send(
                                from,
                                SwimMessage::Ack(Ack {
                                    probe_id: req.probe_id,
                                    from: req.target.clone(),
                                    incarnation: Incarnation::new(9),
                                    piggyback: vec![],
                                }),
                            )
                            .await;
                        return;
                    }
                    _ => {}
                }
            }
        });

        // Recv-loop on the local endpoint: resolves inflight probes
        // when Acks arrive — mirrors the production runner recv-loop.
        let recv_t: Arc<dyn Transport> = local.clone();
        let recv_inflight = Arc::clone(&inflight);
        let recv_loop = tokio::spawn(async move {
            loop {
                let (_from, msg) = match recv_t.recv().await {
                    Ok(v) => v,
                    Err(_) => return,
                };
                if let SwimMessage::Ack(ref ack) = msg {
                    recv_inflight.resolve(ack.probe_id, msg).await;
                }
            }
        });

        let local_dyn: Arc<dyn Transport> = local.clone();
        let dissemination = Arc::new(DisseminationQueue::new());
        let outcome = ProbeRound {
            scheduler: &mut sched,
            membership: &list,
            transport: &local_dyn,
            inflight: &inflight,
            dissemination: &dissemination,
            probe_timeout: cfg().probe_timeout,
            k_indirect: 2,
            max_piggyback: 6,
            fanout_lambda: 3,
            next_probe_id: pid_gen(1),
            local_incarnation: Incarnation::ZERO,
        }
        .execute()
        .await
        .expect("run");
        responder.abort();
        recv_loop.abort();
        assert!(matches!(outcome, ProbeOutcome::Acked { .. }));
    }

    #[tokio::test]
    async fn inflight_overflow_is_reported() {
        let inflight = InflightProbes::new();
        // Force map to max by registering MAX_INFLIGHT ids.
        for i in 0..MAX_INFLIGHT as u64 {
            inflight.register(ProbeId::new(i)).await.expect("room");
        }
        let err = inflight
            .register(ProbeId::new(u64::MAX))
            .await
            .expect_err("full");
        assert!(matches!(err, SwimError::ProbeInflightOverflow));
    }

    struct ToggleFailTransport {
        inner: Arc<dyn Transport>,
        fail_ping: std::sync::atomic::AtomicBool,
        fail_ping_req_after: std::sync::atomic::AtomicUsize,
    }

    #[async_trait::async_trait]
    impl Transport for ToggleFailTransport {
        async fn send(&self, to: SocketAddr, msg: SwimMessage) -> Result<(), SwimError> {
            match msg {
                SwimMessage::Ping(_)
                    if self.fail_ping.load(std::sync::atomic::Ordering::SeqCst) =>
                {
                    return Err(SwimError::Encode {
                        detail: "injected ping send failure".into(),
                    });
                }
                SwimMessage::PingReq(_) => {
                    let rem = self
                        .fail_ping_req_after
                        .load(std::sync::atomic::Ordering::SeqCst);
                    if rem == 0 {
                        return Err(SwimError::Encode {
                            detail: "injected ping_req send failure".into(),
                        });
                    }
                    if rem != usize::MAX {
                        self.fail_ping_req_after
                            .fetch_sub(1, std::sync::atomic::Ordering::SeqCst);
                    }
                }
                _ => {}
            }
            self.inner.send(to, msg).await
        }

        async fn recv(&self) -> Result<(SocketAddr, SwimMessage), SwimError> {
            self.inner.recv().await
        }

        fn local_addr(&self) -> SocketAddr {
            self.inner.local_addr()
        }
    }

    #[tokio::test(start_paused = true)]
    async fn repeated_send_failures_never_wedge_inflight_probes() {
        let fab = TransportFabric::new();
        let raw_local = Arc::new(fab.bind(addr(7000)).await) as Arc<dyn Transport>;
        let target = fab.bind(addr(7001)).await;
        let transport_impl = Arc::new(ToggleFailTransport {
            inner: raw_local,
            fail_ping: std::sync::atomic::AtomicBool::new(true),
            fail_ping_req_after: std::sync::atomic::AtomicUsize::new(usize::MAX),
        });
        let local: Arc<dyn Transport> = transport_impl.clone();

        let list = membership_with_peers("local", 7000, &[("n1", 7001, MemberState::Alive)]).await;
        let mut sched = ProbeScheduler::with_seed(1);
        let inflight = Arc::new(InflightProbes::new());
        let dissemination = Arc::new(DisseminationQueue::new());
        let next_id = pid_gen(1);

        // Fail strictly more than MAX_INFLIGHT times; none may leak.
        for _ in 0..(MAX_INFLIGHT + 50) {
            let res = ProbeRound {
                scheduler: &mut sched,
                membership: &list,
                transport: &local,
                inflight: &inflight,
                dissemination: &dissemination,
                probe_timeout: cfg().probe_timeout,
                k_indirect: 2,
                max_piggyback: 6,
                fanout_lambda: 3,
                next_probe_id: &next_id,
                local_incarnation: Incarnation::ZERO,
            }
            .execute()
            .await;
            assert!(matches!(res, Err(SwimError::Encode { .. })));
            assert_eq!(inflight.len(), 0);
        }

        // Once transport recovers, probing must succeed immediately.
        transport_impl
            .fail_ping
            .store(false, std::sync::atomic::Ordering::SeqCst);
        let inflight_responder = Arc::clone(&inflight);
        let responder = tokio::spawn(async move {
            let (_from, msg) = target.recv().await.expect("recv");
            if let SwimMessage::Ping(p) = msg {
                inflight_responder
                    .resolve(
                        p.probe_id,
                        SwimMessage::Ack(Ack {
                            probe_id: p.probe_id,
                            from: NodeId::try_new("n1").expect("test fixture"),
                            incarnation: Incarnation::new(2),
                            piggyback: vec![],
                        }),
                    )
                    .await;
            }
        });

        let outcome = ProbeRound {
            scheduler: &mut sched,
            membership: &list,
            transport: &local,
            inflight: &inflight,
            dissemination: &dissemination,
            probe_timeout: cfg().probe_timeout,
            k_indirect: 2,
            max_piggyback: 6,
            fanout_lambda: 3,
            next_probe_id: &next_id,
            local_incarnation: Incarnation::ZERO,
        }
        .execute()
        .await
        .expect("probe round must recover without ProbeInflightOverflow");
        responder.await.expect("responder");
        assert_eq!(
            outcome,
            ProbeOutcome::Acked {
                target: NodeId::try_new("n1").expect("test fixture"),
                incarnation: Incarnation::new(2),
            }
        );
        assert_eq!(inflight.len(), 0);
    }

    #[tokio::test(start_paused = true)]
    async fn indirect_send_failure_cleans_up_earlier_registered_helpers() {
        let fab = TransportFabric::new();
        let raw_local = Arc::new(fab.bind(addr(7000)).await) as Arc<dyn Transport>;
        let _t1 = fab.bind(addr(7001)).await;
        let _h1 = fab.bind(addr(7002)).await;
        let _h2 = fab.bind(addr(7003)).await;

        let local: Arc<dyn Transport> = Arc::new(ToggleFailTransport {
            inner: raw_local,
            fail_ping: std::sync::atomic::AtomicBool::new(false),
            // Allow first PingReq send to succeed, fail on the second.
            fail_ping_req_after: std::sync::atomic::AtomicUsize::new(1),
        });
        let list = membership_with_peers(
            "local",
            7000,
            &[
                ("n1", 7001, MemberState::Alive),
                ("n2", 7002, MemberState::Alive),
                ("n3", 7003, MemberState::Alive),
            ],
        )
        .await;
        let mut sched = ProbeScheduler::with_seed(1);
        let inflight = Arc::new(InflightProbes::new());
        let dissemination = Arc::new(DisseminationQueue::new());

        let res = ProbeRound {
            scheduler: &mut sched,
            membership: &list,
            transport: &local,
            inflight: &inflight,
            dissemination: &dissemination,
            probe_timeout: cfg().probe_timeout,
            k_indirect: 2,
            max_piggyback: 6,
            fanout_lambda: 3,
            next_probe_id: pid_gen(1),
            local_incarnation: Incarnation::ZERO,
        }
        .execute()
        .await;
        assert!(matches!(res, Err(SwimError::Encode { .. })));
        assert_eq!(inflight.len(), 0);
    }
}
