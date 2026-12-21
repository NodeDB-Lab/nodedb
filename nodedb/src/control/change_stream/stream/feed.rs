// SPDX-License-Identifier: BUSL-1.1

//! The leader's feed of one follower: a cursor per partition, fed from the
//! leader's own stream.
//!
//! Each follower node has one task. It runs a pass as it starts, then on
//! each wake and each backoff deadline. A wake coalesces: one that arrives
//! while a pass runs leaves one permit, so the next pass reads everything
//! published before it. A pass serves every partition this node leads to
//! the follower, one exchange per partition per round, until none is ready:
//!
//! - A partition with no cursor starts with a probe. The follower answers
//!   with its durable position, and the cursor takes it. A new leadership,
//!   seen as a new leadership term, and a task that just started therefore
//!   feed from what the follower holds.
//! - A partition with a cursor reads the next run past it from this node's
//!   stream (see [`super::forward_read`]), sends it, and sets the cursor to
//!   the position the follower reports.
//! - A refusal, a reply that does not decode, and a transport error put the
//!   partition in backoff until its own deadline, which doubles up to
//!   [`RESEND_BACKOFF_MAX`]. The other partitions go on. A rejection records
//!   a capture and stops the partition's feed.
//!
//! Between passes the task waits for a wake or the earliest deadline. The
//! cursor moves only to a position the follower reports, and the follower
//! reports only what its journal holds. No run is queued and no run is
//! dropped: a stretch the follower lacks is read again from the leader's
//! stream until the follower takes it.

use std::collections::{BTreeMap, HashSet};
use std::future::Future;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use tokio::sync::Notify;
use tokio::time::Instant;
use tracing::warn;

use crate::control::shutdown::ShutdownReceiver;
use crate::event::cdc::CdcOffset;
use crate::event::cross_shard::types::{NotifyAnswer, NotifyBroadcastMsg, NotifyBroadcastReply};

use super::ChangePartition;
use super::ring::AppendedRun;

/// The wait before a stretch the follower did not take goes out again the
/// first time.
pub(super) const RESEND_BACKOFF_MIN: Duration = Duration::from_millis(50);

/// The longest wait between two sends of one stretch.
pub(super) const RESEND_BACKOFF_MAX: Duration = Duration::from_secs(5);

/// The wait after `current` before a stretch goes out again.
pub(super) fn next_backoff(current: Duration) -> Duration {
    current.saturating_mul(2).min(RESEND_BACKOFF_MAX)
}

/// Why one send of a run got no reply from the follower.
#[derive(Debug, thiserror::Error)]
pub(super) enum ExchangeError {
    #[error("encode the run: {detail}")]
    Encode { detail: String },
    #[error("the node's transport is closed")]
    TransportClosed,
    #[error("the reply is not a vShard envelope")]
    NotEnvelope,
    #[error("{detail}")]
    Transport { detail: String },
    #[error("the reply envelope did not decode")]
    EnvelopeDecode,
    #[error("the reply is a {msg_type}")]
    UnexpectedReply { msg_type: String },
    #[error("the reply did not decode: {detail}")]
    ReplyDecode { detail: String },
}

/// The leader's side of one follower: what the feed reads, and where it
/// sends.
pub(super) trait FeedPeer: Send + Sync {
    /// This node's id, the source of every run.
    fn node_id(&self) -> u64;

    /// The partitions this node feeds the follower now, each with the term
    /// of this node's leadership of it. `None` once the feed stops for
    /// good: this node shuts down.
    fn partitions(&self) -> Option<Vec<(ChangePartition, u64)>>;

    /// Whether the follower still takes `partition`'s feed from this node.
    fn feeds(&self, partition: ChangePartition) -> bool;

    /// The next run of `partition` past `after`, from this node's stream.
    fn read(
        &self,
        partition: ChangePartition,
        after: CdcOffset,
    ) -> impl Future<Output = crate::Result<Option<AppendedRun>>> + Send;

    /// Send `msg` and return the follower's reply, or why none came.
    fn exchange(
        &self,
        msg: &NotifyBroadcastMsg,
    ) -> impl Future<Output = Result<NotifyBroadcastReply, ExchangeError>> + Send;

    /// Record that the follower rejected `partition`'s feed.
    fn rejected(&self, partition: ChangePartition, detail: &str);
}

/// The wake of one follower's feed task. Wakes coalesce into one permit.
#[derive(Default)]
pub(super) struct PeerWake {
    notify: Notify,
    heartbeat: AtomicBool,
}

impl PeerWake {
    /// Wake the task. With `heartbeat`, its next pass also sends a stretch
    /// with no event, so an idle feed's position reaches the follower.
    pub fn wake(&self, heartbeat: bool) {
        if heartbeat {
            self.heartbeat.store(true, Ordering::Release);
        }
        self.notify.notify_one();
    }
}

/// One partition's feed of the follower.
struct PartitionFeed {
    /// The leadership term the cursor belongs to.
    term: u64,
    /// The follower's last reported position. `None` probes first.
    cursor: Option<CdcOffset>,
    /// Whether the partition waits for a pass.
    pending: bool,
    /// Whether the pass sends a stretch with no event too.
    heartbeat: bool,
    /// The wait the next failure sets.
    backoff: Duration,
    /// The partition waits in backoff until this deadline.
    ready_at: Option<Instant>,
}

impl PartitionFeed {
    fn new(term: u64) -> Self {
        Self {
            term,
            cursor: None,
            pending: true,
            heartbeat: false,
            backoff: RESEND_BACKOFF_MIN,
            ready_at: None,
        }
    }
}

/// What one exchange of a partition's feed did.
enum Step {
    /// The follower moved: the feed goes on.
    More,
    /// The follower holds this node's frontier.
    Caught,
    /// The follower did not take the stretch: it goes out again after a
    /// backoff.
    Retry(String),
    /// The follower no longer takes the feed from this node.
    Stopped,
    /// The follower rejected the feed.
    Rejected(String),
}

/// Every partition's feed of one follower.
#[derive(Default)]
pub(super) struct PeerFeeds {
    feeds: BTreeMap<ChangePartition, PartitionFeed>,
    rejected: HashSet<ChangePartition>,
}

impl PeerFeeds {
    /// Mark every partition in `led`, with its leadership term, as waiting
    /// for a pass, and forget every other. A partition whose term changed
    /// probes again: another leader can have fed the follower meanwhile.
    pub fn refresh(&mut self, led: Vec<(ChangePartition, u64)>, heartbeat: bool) {
        self.feeds
            .retain(|partition, _| led.iter().any(|(led, _)| led == partition));
        for (partition, term) in led {
            if self.rejected.contains(&partition) {
                continue;
            }
            let feed = self
                .feeds
                .entry(partition)
                .or_insert_with(|| PartitionFeed::new(term));
            if feed.term != term {
                *feed = PartitionFeed::new(term);
            }
            feed.pending = true;
            feed.heartbeat |= heartbeat;
        }
    }

    /// The follower's last reported position in `partition`.
    #[cfg(test)]
    pub fn cursor(&self, partition: ChangePartition) -> Option<CdcOffset> {
        self.feeds.get(&partition).and_then(|feed| feed.cursor)
    }

    /// Serve the ready partitions round-robin, one exchange each per round,
    /// until none is ready. Returns the earliest backoff deadline of a
    /// partition that still waits, if any.
    pub async fn serve<P: FeedPeer>(&mut self, peer: &P) -> Option<Instant> {
        loop {
            let now = Instant::now();
            let ready: Vec<ChangePartition> = self
                .feeds
                .iter()
                .filter(|(_, feed)| feed.pending && feed.ready_at.is_none_or(|at| at <= now))
                .map(|(partition, _)| *partition)
                .collect();
            if ready.is_empty() {
                return self
                    .feeds
                    .values()
                    .filter(|feed| feed.pending)
                    .filter_map(|feed| feed.ready_at)
                    .min();
            }
            for partition in ready {
                let Some(feed) = self.feeds.get_mut(&partition) else {
                    continue;
                };
                match step(peer, partition, feed).await {
                    Step::More => {
                        feed.backoff = RESEND_BACKOFF_MIN;
                        feed.ready_at = None;
                    }
                    Step::Caught => {
                        feed.pending = false;
                        feed.heartbeat = false;
                        feed.backoff = RESEND_BACKOFF_MIN;
                        feed.ready_at = None;
                    }
                    Step::Retry(detail) => {
                        let ChangePartition(group) = partition;
                        warn!(
                            group,
                            %detail,
                            retry_in_ms = u64::try_from(feed.backoff.as_millis()).unwrap_or(u64::MAX),
                            "a follower did not take a change run; the stretch goes out again"
                        );
                        feed.ready_at = Some(Instant::now() + feed.backoff);
                        feed.backoff = next_backoff(feed.backoff);
                    }
                    Step::Stopped => {
                        self.feeds.remove(&partition);
                    }
                    Step::Rejected(detail) => {
                        let ChangePartition(group) = partition;
                        warn!(group, %detail, "a follower rejected the change feed; the partition's feed stops");
                        peer.rejected(partition, &detail);
                        self.feeds.remove(&partition);
                        self.rejected.insert(partition);
                    }
                }
            }
        }
    }
}

/// Feed `peer` until the node's `shutdown` signal, or until
/// [`FeedPeer::partitions`] ends the feed: a pass at once, then one on each
/// wake and each backoff deadline. The signal also cuts off a pass in
/// flight, with its read or exchange, and the task drops `peer` as it ends.
pub(super) async fn run_peer<P: FeedPeer>(
    peer: P,
    wake: Arc<PeerWake>,
    mut shutdown: ShutdownReceiver,
) {
    let mut feeds = PeerFeeds::default();
    loop {
        if shutdown.is_cancelled() {
            return;
        }
        let Some(led) = peer.partitions() else {
            return;
        };
        let heartbeat = wake.heartbeat.swap(false, Ordering::AcqRel);
        feeds.refresh(led, heartbeat);
        let deadline = tokio::select! {
            () = shutdown.wait_cancelled() => return,
            deadline = feeds.serve(&peer) => deadline,
        };
        match deadline {
            Some(deadline) => {
                tokio::select! {
                    () = shutdown.wait_cancelled() => return,
                    () = wake.notify.notified() => {}
                    () = tokio::time::sleep_until(deadline) => {}
                }
            }
            None => {
                tokio::select! {
                    () = shutdown.wait_cancelled() => return,
                    () = wake.notify.notified() => {}
                }
            }
        }
    }
}

/// One exchange of `partition`'s feed: a probe without a cursor, else the
/// next run past it.
async fn step<P: FeedPeer>(peer: &P, partition: ChangePartition, feed: &mut PartitionFeed) -> Step {
    let ChangePartition(group) = partition;
    if !peer.feeds(partition) {
        return Step::Stopped;
    }
    let msg = match feed.cursor {
        None => NotifyBroadcastMsg::probe(peer.node_id(), partition),
        Some(after) => match peer.read(partition, after).await {
            Ok(None) => return Step::Caught,
            Ok(Some(run)) => {
                if run.events.is_empty() && !feed.heartbeat {
                    return Step::Caught;
                }
                if run.after > after && after != CdcOffset::ZERO {
                    warn!(
                        group,
                        ?after,
                        hole_through = ?run.after,
                        "this node no longer holds the events above a follower's position; the \
                         follower records a hole"
                    );
                }
                NotifyBroadcastMsg::from_run(peer.node_id(), &run)
            }
            Err(error) => return Step::Retry(format!("the change run read failed: {error}")),
        },
    };
    match peer.exchange(&msg).await {
        Ok(NotifyBroadcastReply {
            answer: NotifyAnswer::Taken,
            through,
        }) => {
            let before = feed.cursor;
            let moved = match through {
                Some(position) => {
                    feed.cursor = Some(position);
                    Some(position) > before
                }
                // A follower that never journaled the partition holds
                // nothing of it.
                None if msg.probe => {
                    feed.cursor = Some(CdcOffset::ZERO);
                    true
                }
                None => false,
            };
            if msg.probe || moved {
                Step::More
            } else {
                Step::Retry("the follower took a run without moving its position".to_owned())
            }
        }
        Ok(NotifyBroadcastReply {
            answer: NotifyAnswer::Refused { detail },
            through,
        }) => {
            if through.is_some() {
                feed.cursor = through;
            }
            Step::Retry(detail)
        }
        Ok(NotifyBroadcastReply {
            answer: NotifyAnswer::Rejected { detail },
            ..
        }) => Step::Rejected(detail),
        Err(error) => Step::Retry(error.to_string()),
    }
}

#[cfg(test)]
#[path = "feed_tests.rs"]
mod tests;
