// SPDX-License-Identifier: BUSL-1.1

//! Calvin scheduler catch-up gate.
//!
//! Each Calvin scheduler starts with a rebuild target: the highest epoch its
//! recovery found applied for the vShard. Until its fully-applied watermark
//! reaches that target, the vShard re-applies epochs from the sequencer log.
//! A gateway opened meanwhile serves a vShard whose Calvin state is behind
//! what this node acknowledged before the restart.
//!
//! This gate holds startup until every scheduler running on this node reports
//! caught up. A scheduler with nothing to rebuild reports at once, and a node
//! that runs no scheduler passes at once. A vShard whose scheduler halted can
//! never catch up, so its halt fails the wait at once. The wait shares the
//! data-group recovery bound as a stall bound: it fails closed when no lagging
//! scheduler advances its fully-applied watermark or catches up for that long.

use std::sync::Arc;
use std::time::{Duration, Instant};

use tracing::{debug, info};

use nodedb_types::config::tuning::DataGroupRecoveryTimeout;

use crate::bootstrap::stall_clock::StallClock;
use crate::control::cluster::CalvinApplyHalt;
use crate::control::state::SharedState;

/// How often the caught-up registry is re-read while waiting. Catch-up drains
/// run on a scheduler tick of about a second, so a coarse poll costs nothing.
const POLL_INTERVAL: Duration = Duration::from_millis(50);

/// Most lagging vShards one error message names. The count names the rest.
const MAX_NAMED_VSHARDS: usize = 16;

/// Why the scheduler catch-up wait cannot pass yet.
#[derive(Debug, Clone, PartialEq, Eq)]
enum CatchUpWait {
    /// These vShards' schedulers are behind their rebuild target.
    Lagging(Vec<u32>),
    /// A lagging vShard's scheduler halted, so it will never catch up.
    Halted(CalvinApplyHalt),
}

/// The wait state for `lagging` vShards, given the node's first apply halt.
fn catch_up_wait(lagging: Vec<u32>, halt: Option<&CalvinApplyHalt>) -> Option<CatchUpWait> {
    if lagging.is_empty() {
        return None;
    }
    if let Some(halt) = halt
        && lagging.binary_search(&halt.vshard_id).is_ok()
    {
        return Some(CatchUpWait::Halted(halt.clone()));
    }
    Some(CatchUpWait::Lagging(lagging))
}

/// Name at most [`MAX_NAMED_VSHARDS`] of `lagging`, then count the rest.
fn describe_lagging(lagging: &[u32]) -> String {
    let named = lagging
        .iter()
        .take(MAX_NAMED_VSHARDS)
        .map(u32::to_string)
        .collect::<Vec<_>>()
        .join(", ");
    match lagging.len().checked_sub(MAX_NAMED_VSHARDS) {
        Some(rest) if rest > 0 => format!("vShards {named} and {rest} more"),
        _ => format!("vShards {named}"),
    }
}

/// Hold startup until every Calvin scheduler on this node reaches its rebuild
/// target. Fails once `stall_timeout` passes with no lagging scheduler
/// advancing its watermark or catching up.
pub async fn await_calvin_catch_up(
    shared: &Arc<SharedState>,
    stall_timeout: DataGroupRecoveryTimeout,
) -> anyhow::Result<()> {
    let registry = &shared.calvin.caught_up;
    let mut clock = StallClock::<1>::new(stall_timeout.0, Instant::now());

    loop {
        let halt = shared.sequencer_halt.apply_halt().report();
        let schedulers = registry.lagging_schedulers();
        let now = Instant::now();
        clock.observe(
            now,
            schedulers.iter().map(|lagging| {
                let mark = lagging.watermark.map_or(0, |w| w.saturating_add(1));
                (u64::from(lagging.vshard_id), [mark])
            }),
        );
        let lagging = schedulers.iter().map(|lagging| lagging.vshard_id).collect();
        match catch_up_wait(lagging, halt) {
            None => {
                info!("every calvin scheduler reached its rebuild target");
                return Ok(());
            }
            Some(CatchUpWait::Halted(halt)) => {
                return Err(anyhow::anyhow!(
                    "calvin scheduler for vShard {} halted at epoch {} position {} \
                     ({}, step {}): {}; it cannot reach its rebuild target",
                    halt.vshard_id,
                    halt.epoch,
                    halt.position,
                    halt.reason,
                    halt.step,
                    halt.error
                ));
            }
            Some(CatchUpWait::Lagging(lagging)) => {
                if clock.stalled(now) {
                    return Err(anyhow::anyhow!(
                        "calvin scheduler catch-up made no progress for {:?}: {} behind their \
                         rebuild target",
                        clock.bound(),
                        describe_lagging(&lagging)
                    ));
                }
                debug!(
                    lagging = lagging.len(),
                    "waiting for calvin schedulers to reach their rebuild target"
                );
            }
        }
        tokio::time::sleep(POLL_INTERVAL).await;
    }
}

#[cfg(test)]
#[path = "calvin_catch_up_tests.rs"]
mod tests;
