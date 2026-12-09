// SPDX-License-Identifier: BUSL-1.1

//! Spawn a Data Plane [`CoreLoop`] for tests on a dedicated OS thread with a
//! large stack.
//!
//! [`CoreLoop::open_with_array_catalog`] has deep initialization call stacks
//! that overflow the OS-default 8 MiB blocking thread stack in debug builds;
//! 32 MiB is sufficient. Tokio's `spawn_blocking` worker stack cannot be
//! configured per-task, so the runner uses `std::thread::Builder` inside
//! `spawn_blocking` to get the larger stack while still surrendering the
//! blocking-pool slot when the loop exits.
//!
//! The runner also centralises the tick loop's exit semantics: continue
//! ticking only while the stop channel is `Empty`. Both `Ok(())` (explicit
//! stop) and `Disconnected` (sender dropped, e.g. owning harness dropped
//! mid-panic) terminate the loop. `spawn_blocking` threads cannot be aborted,
//! so a loop that continued on `Disconnected` would block tokio runtime
//! shutdown indefinitely and force nextest to kill the test process at
//! `slow-timeout` (~2 minutes of wasted CI time per flaky test).
//!
//! All four production call sites (three pgwire harness variants plus the
//! cluster harness) share this single implementation — variations are
//! expressed by the [`CoreLoopSpawn`] fields.

use std::path::PathBuf;
use std::sync::{Arc, RwLock};
use std::time::Duration;

use nodedb::bridge::dispatch::CoreChannelDataSide;
use nodedb::control::array_catalog::ArrayCatalog;
use nodedb::control::metrics::SystemMetrics;
use nodedb::control::state::SharedState;
use nodedb::data::executor::core_loop::CoreLoop;
use nodedb::event::EventProducer;
use nodedb::event::interest::EventInterest;
use nodedb_mem::MemoryGovernor;
use nodedb_types::OrdinalClock;
use nodedb_wal::{TombstoneSet, WalRecord};

/// Stack size for the dedicated CoreLoop thread. 32 MiB covers the deepest
/// observed init stack in debug builds with a comfortable margin.
const CORE_LOOP_STACK_SIZE: usize = 32 * 1024 * 1024;

/// One inter-tick sleep duration. Matches the historical value used at every
/// site this helper replaces; centralising it avoids drift.
const TICK_INTERVAL: Duration = Duration::from_millis(1);

/// WAL replay payload threaded through to the new core before the tick loop
/// starts. Used only by the `start_on_dir` variant of the pgwire harness; the
/// cluster harness and the fresh-start variants pass `None`.
pub struct WalReplay {
    pub records: Arc<[WalRecord]>,
    pub tombstones: TombstoneSet,
    /// Total number of Data-Plane cores in this node. WAL replay routes each
    /// record to `vshard_id % num_cores`, so this MUST equal the live node's
    /// core count or records replay onto the wrong core (a multi-core node
    /// with `num_cores = 1` would replay everything onto core 0 while reads
    /// route to `vshard % real_core_count`).
    pub num_cores: usize,
}

/// Configuration for one CoreLoop spawn.
pub struct CoreLoopSpawn {
    /// Core index within the data plane (0-based).
    pub idx: usize,
    /// The node this core runs on, the scope of its fail points. An
    /// in-process cluster runs several nodes, so a test arms one node's core.
    pub node_id: u64,
    /// Total number of Data-Plane cores in this node. The committed-redo apply
    /// routes each record to `vshard_id % num_cores`, the same rule the
    /// dispatcher routes requests by.
    pub num_cores: usize,
    /// SPSC bridge endpoints for this core.
    pub data_side: CoreChannelDataSide,
    /// Storage directory shared with the rest of the harness.
    pub core_dir: PathBuf,
    /// The node's WAL directory and key ring. A committed chunked redo's
    /// install reads its stream back through it.
    pub wal_source: nodedb::wal::WalReadSource,
    /// Per-core array catalog handle from `SharedState::array_catalog`.
    pub core_array_catalog: Arc<RwLock<ArrayCatalog>>,
    /// Event Plane producer endpoint for this core.
    pub event_producer: EventProducer,
    /// Optional system metrics handle wired via `core.set_metrics`.
    pub core_metrics: Option<Arc<SystemMetrics>>,
    /// Optional shared tenant spill quota tracker wired via `core.set_spill_quota`.
    pub spill_quota: Option<Arc<nodedb::data::executor::handlers::spill::SpillQuotaTracker>>,
    /// Memory governor, supplied to `CoreLoop::open_with_array_catalog` at
    /// construction. Production (`data::runtime`) always wires a real one.
    pub governor: Arc<MemoryGovernor>,
    /// WAL replay payload, or `None` for fresh-start cores.
    pub replay: Option<WalReplay>,
    /// Graph engine tuning wired via `core.set_graph_tuning`. Production
    /// (`data::runtime`) wires this from `config.tuning.graph`; the harness
    /// passes `GraphTuning::default()` (100k caps) unless a test overrides the
    /// variable-length expansion caps to drive truncation on small graphs.
    pub graph_tuning: nodedb_types::config::tuning::GraphTuning,
    /// Query execution tuning wired via `core.set_query_tuning`. Production
    /// (`data::runtime`) wires this from `config.tuning.query`; the harness
    /// passes `QueryTuning::default()` (65_536-row columnar flush threshold)
    /// unless a test overrides e.g. `columnar_flush_threshold` to drive flush
    /// on a small dataset.
    pub query_tuning: nodedb_types::config::tuning::QueryTuning,
    /// Timeseries engine tuning wired via `core.set_timeseries_tuning`.
    /// Production (`data::runtime`) wires this from the node's config. The
    /// harness passes `TimeseriesToning::default()` unless a test lowers one
    /// node's memtable budget or tag cardinality.
    pub timeseries_tuning: nodedb_types::config::tuning::TimeseriesToning,
    /// Catalog-sourced `doc_configs` seed, applied BEFORE WAL replay exactly as
    /// production's `seed_catalog_state` does.
    ///
    /// Without it a replayed collection has no declared schema to resolve, so
    /// every engine that consults `doc_configs` during replay falls back to
    /// inference: strict documents re-persist as raw MessagePack, and a
    /// timeseries collection's declared `TIME_KEY` is renamed to the inferred
    /// `timestamp`. That made every restart test here quietly weaker than it
    /// looked — none of them exercised the seeded path production always takes.
    pub doc_config_seed: Vec<nodedb::data::executor::core_loop::DocConfigSeedEntry>,
    /// Soft-dropped collection configs consulted during WAL replay only.
    pub dropped_doc_config_seed: Vec<nodedb::data::executor::core_loop::DocConfigSeedEntry>,
    /// The catalog's user-defined CRS set, installed BEFORE WAL replay exactly
    /// as production's `seed_catalog_state` does, so replay and every later
    /// request resolve user-defined SRIDs.
    pub crs_set_seed: Arc<nodedb_crs::CustomCrsSet>,
    /// The collections some Event Plane consumer reads, as production boot
    /// wires them. Build it with [`event_interest_for`].
    pub event_interest: Arc<EventInterest>,
    /// Stop signal for the tick loop. Sender lives in the harness shutdown path.
    pub stop_rx: std::sync::mpsc::Receiver<()>,
}

/// The consumed-collection set of `shared`'s registries, as production boot
/// installs it once `SharedState` exists.
pub fn event_interest_for(shared: &SharedState) -> Arc<EventInterest> {
    let interest = EventInterest::new();
    interest.install(shared.event_interest_sources());
    interest
}

/// Spawn a `CoreLoop` for one Data Plane core inside `tokio::spawn_blocking`.
///
/// Returns the `JoinHandle` for the blocking task. The inner OS thread is
/// joined inside the blocking task so no thread leaks if the JoinHandle is
/// awaited on shutdown.
pub fn spawn_core_loop(spawn: CoreLoopSpawn) -> tokio::task::JoinHandle<()> {
    let CoreLoopSpawn {
        idx,
        node_id,
        num_cores,
        data_side,
        core_dir,
        wal_source,
        core_array_catalog,
        event_producer,
        core_metrics,
        spill_quota,
        governor,
        replay,
        graph_tuning,
        query_tuning,
        timeseries_tuning,
        doc_config_seed,
        dropped_doc_config_seed,
        crs_set_seed,
        event_interest,
        stop_rx,
    } = spawn;

    tokio::task::spawn_blocking(move || {
        std::thread::Builder::new()
            .name(format!("nodedb-data-core-{idx}"))
            .stack_size(CORE_LOOP_STACK_SIZE)
            .spawn(move || {
                let mut core = CoreLoop::open_with_array_catalog(
                    nodedb::data::executor::core_loop::CoreOpenParams {
                        core_id: idx,
                        request_rx: data_side.request_rx,
                        response_tx: data_side.response_tx,
                        data_dir: &core_dir,
                        wal_source,
                        hlc: Arc::new(OrdinalClock::new()),
                        governor,
                    },
                    core_array_catalog,
                )
                .expect("CoreLoop::open_with_array_catalog");
                core.set_fail_scope(node_id);
                core.set_event_producer(event_producer);
                core.set_event_interest(event_interest);
                core.set_num_cores(num_cores);
                core.set_query_tuning(query_tuning);
                core.set_graph_tuning(graph_tuning);
                core.set_timeseries_tuning(timeseries_tuning);
                if let Some(m) = core_metrics {
                    core.set_metrics(m);
                }
                if let Some(sq) = spill_quota {
                    core.set_spill_quota(sq);
                }
                // Before replay, never after: replay is what consults
                // `doc_configs`, and production seeds it in the same order
                // (`seed_catalog_state` -> `replay_wal_and_rebuild_indexes`).
                core.seed_doc_configs(&doc_config_seed);
                core.set_crs_set(crs_set_seed);
                if let Some(WalReplay {
                    records,
                    tombstones,
                    num_cores: replay_num_cores,
                }) = replay
                {
                    core.seed_dropped_doc_configs(&dropped_doc_config_seed);
                    core.replay_all_wal(&records, replay_num_cores, &tombstones)
                        .expect("WAL replay of the test core");
                }
                while matches!(
                    stop_rx.try_recv(),
                    Err(std::sync::mpsc::TryRecvError::Empty)
                ) {
                    core.tick();
                    std::thread::sleep(TICK_INTERVAL);
                }
            })
            .expect("spawn nodedb-data-core thread")
            .join()
            .expect("nodedb-data-core thread panicked");
    })
}
