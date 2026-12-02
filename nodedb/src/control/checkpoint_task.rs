// SPDX-License-Identifier: BUSL-1.1

//! The checkpoint manager's background task: a periodic cycle, a WAL-size
//! pressure trigger, a shorter WAL archive tick when cold storage is
//! configured, and one final cycle at shutdown.

use std::sync::Arc;
use std::time::Duration;

use tokio::time::Instant;
use tracing::{info, warn};

use super::checkpoint_manager::{
    CheckpointCycleInputs, CheckpointManagerConfig, run_checkpoint_cycle,
};
use super::startup::StartupPhase;
use crate::wal::archiver::WalArchiver;

/// Maximum cadence for checking sealed WAL size against `max_wal_bytes`.
const WAL_PRESSURE_CHECK_PERIOD: Duration = Duration::from_secs(5);

/// Decide whether sealed WAL byte pressure should trigger an early checkpoint.
fn should_trigger_wal_pressure(
    sealed_bytes: u64,
    max_wal_bytes: u64,
    elapsed_since_last: Option<Duration>,
    backoff: Duration,
) -> bool {
    if sealed_bytes < max_wal_bytes {
        return false;
    }
    elapsed_since_last.is_none_or(|elapsed| elapsed >= backoff)
}

/// Compute the next pressure-check backoff after a pressure-triggered cycle.
///
/// Resets to `base` whenever any WAL bytes were reclaimed, and doubles up to
/// `max` when zero bytes were reclaimed (e.g. deferred cycle or floor hold).
fn next_pressure_backoff(
    current: Duration,
    bytes_reclaimed: u64,
    base: Duration,
    max: Duration,
) -> Duration {
    if bytes_reclaimed > 0 {
        base
    } else {
        current.saturating_mul(2).min(max)
    }
}

/// Spawn the checkpoint manager as a background Tokio task.
///
/// Runs `run_checkpoint_cycle` at the configured interval, triggers early
/// cycles when sealed WAL bytes exceed `config.max_wal_bytes()`, and runs one
/// final cycle when the shutdown bus enters `DrainingControlPlane`. The task
/// owns the WAL archiver: it archives every sealed segment each archive tick,
/// and each checkpoint cycle archives again before it truncates.
///
/// The phase is load-bearing. The final cycle dispatches a checkpoint request
/// to every Data Plane core and waits for the answers, so it must complete
/// before `DrainingDataPlane` closes the enqueue gate. Registering it as a
/// critical task at the preceding phase is what orders the two: the bus cannot
/// enter the Data Plane drain until this task reports drained.
pub fn spawn_checkpoint_task(
    shared: Arc<crate::control::state::SharedState>,
    watermark_store: Arc<crate::event::watermark::WatermarkStore>,
    num_cores: usize,
    config: CheckpointManagerConfig,
    shutdown_bus: &crate::control::shutdown::ShutdownBus,
) -> tokio::task::JoinHandle<()> {
    let mut guard = shutdown_bus.register_critical_task(
        crate::control::shutdown::ShutdownPhase::DrainingControlPlane,
        "checkpoint_manager::final",
    );
    tokio::spawn(async move {
        // Boot recovery reads the WAL on disk until the gateway opens: data
        // groups replay their Raft logs against it, and Calvin boot recovery
        // scans it for stamped redo records. A replayed core reports its floor at
        // once, so a cycle in that window can delete segments those readers
        // still need. The first cycle waits for the gateway.
        let started = tokio::select! {
            ready = shared.startup.await_phase(StartupPhase::GatewayEnable) => ready.map_err(|error| {
                warn!(%error, "checkpoint manager not started: startup did not complete");
            }),
            // The WAL on disk is intact, so restart replay covers what a final
            // cycle makes redundant.
            _ = guard.await_signal() => {
                info!("shutdown before startup completed: no final checkpoint");
                Err(())
            }
        };
        if started.is_err() {
            guard.report_drained();
            return;
        }
        info!(
            interval_secs = config.interval().as_secs(),
            archive_interval_secs = config.archive_interval().as_secs(),
            max_wal_bytes = config.max_wal_bytes(),
            "checkpoint manager started"
        );

        let mut archiver = shared.cold_storage.clone().map(|cold| {
            WalArchiver::new(
                shared.node_id,
                shared.data_dir.clone(),
                cold,
                shared.system_metrics.clone(),
            )
        });
        let wal_check_period = WAL_PRESSURE_CHECK_PERIOD.min(config.interval());
        let mut checkpoint_tick = delayed_interval(config.interval());
        let mut archive_tick = delayed_interval(config.archive_interval());
        let mut wal_check_tick = delayed_interval(wal_check_period);
        let mut pressure_backoff = wal_check_period;
        let mut last_pressure_cycle: Option<Instant> = None;

        loop {
            let mut draining = false;
            let mut pressure_triggered = false;
            tokio::select! {
                _ = checkpoint_tick.tick() => {}
                _ = archive_tick.tick(), if archiver.is_some() => {
                    if let Some(archiver) = archiver.as_mut() {
                        archiver.tick(&shared.wal).await;
                        archiver.sweep_stale_markers().await;
                    }
                    continue;
                }
                _ = wal_check_tick.tick() => {
                    if shared.wal.is_read_only() {
                        continue;
                    }
                    let (segments, active_first_lsn) = match shared.wal.segments_with_active() {
                        Ok(listed) => listed,
                        Err(error) => {
                            warn!(%error, "WAL pressure check: failed to list segments");
                            continue;
                        }
                    };
                    let sealed_bytes = segments
                        .iter()
                        .filter(|s| s.first_lsn < active_first_lsn)
                        .map(|s| s.file_size)
                        .sum::<u64>();
                    if sealed_bytes < config.max_wal_bytes() {
                        pressure_backoff = wal_check_period;
                        continue;
                    }
                    let elapsed = last_pressure_cycle.map(|t| t.elapsed());
                    if !should_trigger_wal_pressure(
                        sealed_bytes,
                        config.max_wal_bytes(),
                        elapsed,
                        pressure_backoff,
                    ) {
                        continue;
                    }
                    info!(
                        sealed_bytes,
                        max_wal_bytes = config.max_wal_bytes(),
                        "WAL sealed bytes exceeded threshold; triggering checkpoint"
                    );
                    pressure_triggered = true;
                }
                _ = guard.await_signal() => { draining = true; }
            }

            if draining {
                info!("shutdown: running final checkpoint");
                // Bounded by the shutdown deadline, not by the steady-state
                // per-core timeout. This cycle is a phase barrier, so a core
                // that never answers costs the shutdown its deadline and no more.
                let budget = shared.tuning.shutdown.deadline();
                let cycle = run_checkpoint_cycle(CheckpointCycleInputs {
                    dispatcher: &shared.dispatcher,
                    tracker: &shared.tracker,
                    wal: &shared.wal,
                    watermark_store: &watermark_store,
                    num_cores,
                    timeout: budget,
                    archiver: archiver.as_mut(),
                    catalog: Some(shared.credentials.catalog()),
                    calvin_ledgers: Some(&shared.calvin.applied),
                    system_metrics: shared.system_metrics.as_deref(),
                });
                if tokio::time::timeout(budget, cycle).await.is_err() {
                    warn!(
                        budget_ms = budget.as_millis() as u64,
                        "final checkpoint exceeded the shutdown deadline — the WAL suffix \
                         it would have made redundant is replayed on restart"
                    );
                }
                guard.report_drained();
                info!("checkpoint manager stopped");
                return;
            }

            let outcome = run_checkpoint_cycle(CheckpointCycleInputs {
                dispatcher: &shared.dispatcher,
                tracker: &shared.tracker,
                wal: &shared.wal,
                watermark_store: &watermark_store,
                num_cores,
                timeout: config.core_timeout(),
                archiver: archiver.as_mut(),
                catalog: Some(shared.credentials.catalog()),
                calvin_ledgers: Some(&shared.calvin.applied),
                system_metrics: shared.system_metrics.as_deref(),
            })
            .await;

            let bytes_reclaimed = outcome.map_or(0, |o| o.bytes_reclaimed);
            if pressure_triggered {
                last_pressure_cycle = Some(Instant::now());
                checkpoint_tick.reset();
                wal_check_tick.reset();
                pressure_backoff = next_pressure_backoff(
                    pressure_backoff,
                    bytes_reclaimed,
                    wal_check_period,
                    config.interval(),
                );
            } else if bytes_reclaimed > 0 {
                pressure_backoff = wal_check_period;
            }
        }
    })
}

/// An interval whose first tick is one `period` away, and which delays rather
/// than bursts after a slow cycle.
fn delayed_interval(period: std::time::Duration) -> tokio::time::Interval {
    let mut interval = tokio::time::interval_at(tokio::time::Instant::now() + period, period);
    interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    interval
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn wal_pressure_below_threshold_does_not_trigger() {
        let backoff = Duration::from_secs(5);
        assert!(!should_trigger_wal_pressure(1023, 1024, None, backoff,));
        assert!(!should_trigger_wal_pressure(
            0,
            1024,
            Some(Duration::from_secs(60)),
            backoff,
        ));
    }

    #[test]
    fn wal_pressure_at_or_above_threshold_triggers_initially() {
        let backoff = Duration::from_secs(5);
        assert!(should_trigger_wal_pressure(1024, 1024, None, backoff));
        assert!(should_trigger_wal_pressure(2048, 1024, None, backoff));
    }

    #[test]
    fn wal_pressure_respects_backoff_suppression_and_expiry() {
        let backoff = Duration::from_secs(10);
        assert!(!should_trigger_wal_pressure(
            2048,
            1024,
            Some(Duration::from_secs(9)),
            backoff,
        ));
        assert!(should_trigger_wal_pressure(
            2048,
            1024,
            Some(Duration::from_secs(10)),
            backoff,
        ));
        assert!(should_trigger_wal_pressure(
            2048,
            1024,
            Some(Duration::from_secs(15)),
            backoff,
        ));
    }

    #[test]
    fn wal_pressure_backoff_doubles_on_zero_reclaim_and_resets_on_reclaim() {
        let base = Duration::from_secs(5);
        let max = Duration::from_secs(15);

        // Zero-reclaim cycles double backoff up to interval cap.
        let b1 = next_pressure_backoff(base, 0, base, max);
        assert_eq!(b1, Duration::from_secs(10));
        let b2 = next_pressure_backoff(b1, 0, base, max);
        assert_eq!(b2, Duration::from_secs(15));
        let b3 = next_pressure_backoff(b2, 0, base, max);
        assert_eq!(b3, Duration::from_secs(15));

        // While backed off at 15s, an elapsed time of 5s is suppressed.
        assert!(!should_trigger_wal_pressure(
            4096,
            1024,
            Some(Duration::from_secs(5)),
            b3,
        ));

        // A cycle that reclaims bytes resets backoff to `base`, so 5s triggers again.
        let reset = next_pressure_backoff(b3, 1024 * 1024, base, max);
        assert_eq!(reset, base);
        assert!(should_trigger_wal_pressure(
            4096,
            1024,
            Some(Duration::from_secs(5)),
            reset,
        ));
    }
}
