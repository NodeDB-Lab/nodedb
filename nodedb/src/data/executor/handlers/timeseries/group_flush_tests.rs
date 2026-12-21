use super::*;
use nodedb_wal::record::WalRecordArgs;

fn record(lsn: u64, collection: &str, lines: &[&str]) -> WalRecord {
    let lines: Vec<String> = lines.iter().map(|l| l.to_string()).collect();
    let resolved = zerompk::to_msgpack_vec(&lines).expect("encode lines");
    let payload = crate::control::server::wal_dispatch::encode_timeseries_ingest_payload(
        crate::control::server::wal_dispatch::TimeseriesIngestRecord {
            rls_write_check: &nodedb_types::RlsWriteCheck::already_decided_elsewhere(),
            collection,
            payload: &resolved,
            provenance: None,
            format: "ilp-msgpack",
            default_timestamp_ms: 0,
        },
    )
    .expect("encode sub-record");
    WalRecord::new(WalRecordArgs {
        record_type: RecordType::TimeseriesBatch as u32,
        lsn,
        tenant_id: 1,
        vshard_id: 0,
        database_id: 0,
        payload,
        encryption_key: None,
        preamble_bytes: None,
    })
    .expect("wal record")
}

#[test]
fn a_record_load_sums_every_sub_record_at_its_lsn() {
    let records = [
        record(7, "m", &["m,host=a value=1i 1"]),
        record(7, "m", &["m,host=b value=2i 2", "m,host=c value=3i 3"]),
        record(7, "n", &["n,host=a value=1i 1"]),
        record(8, "m", &["m,host=d value=4i 4"]),
    ];
    let loads = ts_record_loads(&records, 0, 1, 0);
    let m = (DatabaseId::new(0), TenantId::new(1), "m".to_string());
    let n = (DatabaseId::new(0), TenantId::new(1), "n".to_string());
    assert_eq!(loads.len(), 2);
    assert_eq!(loads[&m].rows, 3, "the lsn-8 record is not part of it");
    assert_eq!(loads[&n].rows, 1);
    assert_eq!(loads[&m].ilp.lines().count(), 3);
    assert!(loads[&m].bytes > 0);
}

/// A resolved sub-record weighs the rows it carries and the bytes its
/// resolve measured, and keeps its batch for the tag-headroom test.
#[test]
fn a_resolved_sub_record_loads_its_rows_and_resolved_bytes() {
    let batch = ResolvedTsBatch {
        measurement: "m".to_string(),
        columns: Vec::new(),
        timestamp_idx: 0,
        drift: crate::engine::timeseries::resolved_ingest::TsDriftPolicy::ApplyByName,
        now_ms: 0,
        resolved_bytes: 4_096,
        emits_events: false,
        rows: vec![
            crate::engine::timeseries::resolved_ingest::ResolvedTsRow {
                line: 0,
                timestamp_ms: 1,
                values: Vec::new(),
                absent: Vec::new(),
                image: Vec::new(),
            };
            3
        ],
        rejected: 0,
        first_rejection: None,
        carried_system: false,
    };
    let encoded = batch.to_bytes().expect("encode batch");
    let payload = crate::control::server::wal_dispatch::encode_timeseries_ingest_payload(
        crate::control::server::wal_dispatch::TimeseriesIngestRecord {
            rls_write_check: &nodedb_types::RlsWriteCheck::already_decided_elsewhere(),
            collection: "m",
            payload: &encoded,
            provenance: None,
            format: RESOLVED_INGEST_FORMAT,
            default_timestamp_ms: 0,
        },
    )
    .expect("encode sub-record");
    let record = WalRecord::new(WalRecordArgs {
        record_type: RecordType::TimeseriesBatch as u32,
        lsn: 9,
        tenant_id: 1,
        vshard_id: 0,
        database_id: 0,
        payload,
        encryption_key: None,
        preamble_bytes: None,
    })
    .expect("wal record");

    let loads = ts_record_loads(&[record], 0, 1, 0);
    let m = (DatabaseId::new(0), TenantId::new(1), "m".to_string());
    assert_eq!(loads[&m].rows, 3);
    assert_eq!(loads[&m].bytes, 4_096);
    assert_eq!(loads[&m].resolved, vec![encoded]);
}

// ── One record installs as one unit ──────────────────────────────────────

use crate::bridge::envelope::Status;
use crate::data::executor::core_loop::tests::{make_core_with_dir, make_default_task};
use crate::data::executor::handlers::transaction::redo_apply::CommittedRedo;
use crate::types::Lsn;
use crate::wal::{RedoRecord, RedoSubRecord};

const COLL: &str = "metrics";

fn key() -> TsKey {
    (DatabaseId::DEFAULT, TenantId::new(1), COLL.to_string())
}

/// A committed redo record whose sub-records each ingest one ILP line
/// into `metrics`.
fn redo(lines: &[&str]) -> Vec<u8> {
    let ops = lines
        .iter()
        .map(|line| {
            let resolved = zerompk::to_msgpack_vec(&vec![line.to_string()]).expect("encode lines");
            RedoSubRecord {
                record_type: RecordType::TimeseriesBatch as u32,
                payload: crate::control::server::wal_dispatch::encode_timeseries_ingest_payload(
                    crate::control::server::wal_dispatch::TimeseriesIngestRecord {
                        rls_write_check: &nodedb_types::RlsWriteCheck::already_decided_elsewhere(),
                        collection: COLL,
                        payload: &resolved,
                        provenance: None,
                        format: "ilp-msgpack",
                        default_timestamp_ms: 0,
                    },
                )
                .expect("encode sub-record"),
            }
        })
        .collect();
    RedoRecord {
        version: 1,
        ops,
        calvin_stamp: None,
        cross_shard_applied: None,
        row_sources: Vec::new(),
        publishes: Vec::new(),
        row_changes: Vec::new(),
        user_roles: Vec::new(),
        sum_targets: Vec::new(),
        pins: Default::default(),
    }
    .to_bytes()
    .expect("encode redo")
}

fn redo_wal_record(lsn: u64, redo: &[u8]) -> WalRecord {
    WalRecord::new(WalRecordArgs {
        record_type: RecordType::TransactionRedo as u32,
        lsn,
        tenant_id: 1,
        vshard_id: 0,
        database_id: DatabaseId::DEFAULT.as_u64(),
        payload: redo.to_vec(),
        encryption_key: None,
        preamble_bytes: None,
    })
    .expect("wal record")
}

fn install(core: &mut CoreLoop, lsn: u64, redo: &[u8]) {
    let mut task = make_default_task();
    task.wal_lsn = Some(Lsn::new(lsn));
    let response = core.execute_apply_transaction_redo(
        &task,
        1,
        CommittedRedo {
            redo,
            collections: &[COLL.to_string()],
            sum_targets: &[],
            pins: &Default::default(),
        },
    );
    assert_eq!(response.status, Status::Ok, "{:?}", response.error_code);
}

/// Row counts of the collection's partitions, sorted.
fn partition_rows(core: &CoreLoop) -> Vec<u64> {
    let mut rows: Vec<u64> = core
        .ts_registries
        .get(&key())
        .map(|registry| registry.iter().map(|(_, e)| e.meta.row_count).collect())
        .unwrap_or_default();
    rows.sort_unstable();
    rows
}

fn memtable_rows(core: &CoreLoop) -> u64 {
    core.columnar_memtables
        .get(&key())
        .map_or(0, |mt| mt.row_count())
}

/// A core and the bridge ends that must outlive it.
type Booted = (
    CoreLoop,
    nodedb_bridge::buffer::Producer<crate::bridge::dispatch::BridgeRequest>,
    nodedb_bridge::buffer::Consumer<crate::bridge::dispatch::BridgeResponse>,
);

/// Boot over `dir` with a one-byte memtable budget, and replay
/// `records` as restart replay does.
fn restart_tiny_budget(dir: &std::path::Path, records: &[WalRecord]) -> Booted {
    let (mut core, req, resp) = make_core_with_dir(dir);
    core.ts_tuning.memtable_budget_bytes = 1;
    core.load_ts_registries().expect("load");
    let wal_end = records.iter().map(|r| r.header.lsn).max().unwrap_or(0);
    core.floors
        .applied_prefix
        .seed_replayed_through(Lsn::new(wal_end));
    core.replay_transaction_redo_wal(records, 1, &nodedb_wal::TombstoneSet::new())
        .expect("replay");
    (core, req, resp)
}

const SEED: &str = "metrics,host=s value=1 1000000000";
const FIRST: &str = "metrics,host=a value=2 2000000000";
const SECOND: &str = "metrics,host=b value=3 3000000000";

/// Live: the memtable holds a row and is over its budget once the first
/// of two sub-records lands. The record flushes once before it and once
/// after it, never between: one partition holds the seed, one holds the
/// whole record. A restart applies neither again.
#[test]
fn a_live_install_never_flushes_between_its_sub_records() {
    let dir = tempfile::tempdir().expect("tempdir");
    let seed = redo(&[SEED]);
    let pair = redo(&[FIRST, SECOND]);
    {
        let (mut core, _req, _resp) = make_core_with_dir(dir.path());
        install(&mut core, 5, &seed);
        assert_eq!(memtable_rows(&core), 1);
        core.ts_tuning.memtable_budget_bytes = 1;
        install(&mut core, 20, &pair);
        assert_eq!(
            partition_rows(&core),
            vec![1, 2],
            "one flush before the record and one after it"
        );
        assert_eq!(memtable_rows(&core), 0);
        let stamp = &core.ts_replay.stamps.get(&key()).expect("stamp").rows;
        assert!(stamp.skips(20), "the settle flush names the whole record");
    }

    let records = [redo_wal_record(5, &seed), redo_wal_record(20, &pair)];
    let (core, _req, _resp) = restart_tiny_budget(dir.path(), &records);
    assert_eq!(partition_rows(&core), vec![1, 2]);
    assert_eq!(
        memtable_rows(&core),
        0,
        "every record is named: none replays"
    );
}

// ── Governor pressure ────────────────────────────────────────────────────

/// Per-engine budget of the pressure tests' governor.
const PRESSURE_BUDGET: usize = 1 << 20;

/// A core whose memtable holds one row, under a governor whose
/// timeseries budget holds `percent` of its limit in a reservation the
/// memtable does not own, as another core's memtables hold it. The
/// reservation lives as long as the returned token.
fn core_under_pressure(
    dir: &std::path::Path,
    percent: usize,
) -> (Booted, nodedb_mem::ReservationToken) {
    let (mut core, req, resp) = make_core_with_dir(dir);
    install(&mut core, 5, &redo(&[SEED]));
    assert_eq!(memtable_rows(&core), 1);
    let governor = std::sync::Arc::new(
        nodedb_mem::MemoryGovernor::new(nodedb_mem::GovernorConfig {
            global_ceiling: PRESSURE_BUDGET * nodedb_mem::EngineId::ALL.len() * 2,
            engine_limits: nodedb_mem::EngineLimits::uniform(PRESSURE_BUDGET),
        })
        .expect("governor"),
    );
    let held = nodedb_mem::ScopedMemory::new(
        governor.clone(),
        DatabaseId::DEFAULT,
        TenantId::new(1),
        nodedb_mem::EngineId::Timeseries,
    )
    .charge(PRESSURE_BUDGET * percent / 100);
    core.governor = governor;
    ((core, req, resp), held)
}

/// The governor reports the timeseries budget at `Critical` pressure:
/// the memtable must flush, however few bytes it holds.
#[test]
fn a_memtable_under_governor_pressure_is_pressed() {
    let dir = tempfile::tempdir().expect("tempdir");
    let ((core, _req, _resp), _held) = core_under_pressure(dir.path(), 90);
    assert!(core.ts_engine_pressed());
    assert!(core.ts_memtable_pressed(&key()));
}

/// The timeseries budget has headroom, and the memtable is under its
/// own budget: it need not flush.
#[test]
fn a_memtable_with_governor_headroom_is_not_pressed() {
    let dir = tempfile::tempdir().expect("tempdir");
    let ((core, _req, _resp), _held) = core_under_pressure(dir.path(), 50);
    assert!(!core.ts_engine_pressed());
    assert!(!core.ts_memtable_pressed(&key()));
}

/// Restart replay: the record's sub-records are only in the WAL. The
/// memtable is over its budget once the first one lands, yet the second
/// lands in the same generation, and the record flushes whole. A second
/// restart applies nothing again.
#[test]
fn restart_replay_never_flushes_between_a_records_sub_records() {
    let dir = tempfile::tempdir().expect("tempdir");
    let seed = redo(&[SEED]);
    let pair = redo(&[FIRST, SECOND]);
    {
        let (mut core, _req, _resp) = make_core_with_dir(dir.path());
        install(&mut core, 5, &seed);
        install(&mut core, 20, &pair);
        assert_eq!(memtable_rows(&core), 3);
        assert!(
            partition_rows(&core).is_empty(),
            "nothing flushed before the crash"
        );
    }

    let records = [redo_wal_record(5, &seed), redo_wal_record(20, &pair)];
    let (core, req, resp) = restart_tiny_budget(dir.path(), &records);
    assert_eq!(
        partition_rows(&core),
        vec![1, 2],
        "the seed record and the pair each flush whole"
    );
    assert_eq!(memtable_rows(&core), 0);
    drop((core, req, resp));

    let (again, _req, _resp) = restart_tiny_budget(dir.path(), &records);
    assert_eq!(partition_rows(&again), vec![1, 2]);
    assert_eq!(
        memtable_rows(&again),
        0,
        "both records applied exactly once"
    );
}
