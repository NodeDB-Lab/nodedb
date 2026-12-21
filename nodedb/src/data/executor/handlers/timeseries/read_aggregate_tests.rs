use super::super::cagg_test_support::{
    COLLECTION, ROWS_A, ROWS_B, TENANT, flush, host_def, ingest, register, task_at,
};
use super::{DatabaseId, ErrorCode, PhysicalPlan, TenantId, TimeseriesOp};
use crate::bridge::envelope::Status;
use crate::data::executor::core_loop::tests::make_core_with_dir;
use crate::engine::timeseries::continuous_agg::RefreshPolicy;
use crate::types::VShardId;
use nodedb_physical::physical_plan::RefreshCut;

/// `(host, count, sum)` of every row the read returns, sorted.
fn read(core: &mut crate::data::executor::core_loop::CoreLoop) -> Vec<(String, i64, i64)> {
    let resp = core.execute_ts_read_aggregate(
        &task_at(20),
        COLLECTION,
        "by_host",
        nodedb_types::SystemTimeScope::Current,
    );
    rows_of(&resp)
}

/// `(host, count, sum)` of every row in a read's response, sorted.
fn rows_of(resp: &crate::bridge::envelope::Response) -> Vec<(String, i64, i64)> {
    assert_eq!(resp.status, Status::Ok, "{:?}", resp.error_code);
    let value = rmpv::decode::read_value(&mut resp.payload.as_ref()).expect("decode rows");
    let mut rows: Vec<(String, i64, i64)> = value
        .as_array()
        .expect("an array of rows")
        .iter()
        .map(|row| {
            let map = row.as_map().expect("a row map");
            let get = |key: &str| {
                map.iter()
                    .find(|(k, _)| k.as_str() == Some(key))
                    .map(|(_, v)| v.clone())
                    .unwrap_or_else(|| panic!("row lacks '{key}': {row:?}"))
            };
            assert!(get("bucket").is_i64() || get("bucket").is_ext());
            let int = |key: &str| get(key).as_i64().unwrap_or(0);
            let host = get("host").as_str().unwrap_or_default().to_string();
            (host, int("c"), int("s"))
        })
        .collect();
    rows.sort();
    rows
}

#[test]
fn a_read_folds_what_the_aggregate_owes_first() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
    assert_eq!(ingest(&mut core, ROWS_A, 1), Status::Ok);
    flush(&mut core);
    register(&mut core, host_def("by_host", RefreshPolicy::OnFlush));
    assert_eq!(
        read(&mut core),
        vec![("a".to_string(), 2, 101), ("b".to_string(), 1, 10)]
    );
}

#[test]
fn a_manual_aggregate_reads_its_last_cut() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
    register(&mut core, host_def("by_host", RefreshPolicy::Manual));
    assert_eq!(ingest(&mut core, ROWS_A, 1), Status::Ok);
    assert!(read(&mut core).is_empty(), "no cut yet");
    let cut = RefreshCut {
        aggregate: "by_host".into(),
        incarnation: host_def("by_host", RefreshPolicy::Manual).incarnation,
        refresh_id: 1,
        periodic: false,
    };
    let resp = core.execute_cagg_refresh_cut(&task_at(9), COLLECTION, &cut);
    assert_eq!(resp.status, Status::Ok);
    assert_eq!(ingest(&mut core, ROWS_B, 2), Status::Ok);
    flush(&mut core);
    assert_eq!(
        read(&mut core),
        vec![("a".to_string(), 2, 101), ("b".to_string(), 1, 10)],
        "the read completes the pending cut and nothing after it"
    );
}

/// A `ReadAggregate` task for `by_host`, as the Control Plane sends it.
fn read_task() -> crate::data::executor::task::ExecutionTask {
    crate::data::executor::core_loop::CoreLoop::replay_task(
        TenantId::new(TENANT),
        DatabaseId::DEFAULT,
        VShardId::new(0),
        PhysicalPlan::Timeseries(TimeseriesOp::ReadAggregate {
            collection: nodedb_types::QualifiedCollection::new(DatabaseId::DEFAULT, COLLECTION),
            aggregate: "by_host".into(),
            system_time: nodedb_types::SystemTimeScope::Current,
        }),
        None,
    )
}

/// One row in a later second of the same hour as `ROWS_A`.
const ROWS_C: &str = "metrics,host=c value=7i 1700000005000000000\n";

#[test]
fn a_read_owing_a_backlog_waits_for_the_budgeted_fold() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _tx, mut rx) = make_core_with_dir(dir.path());
    core.ts_tuning.cagg_fold_partitions_per_tick = 1;
    for (rows, lsn) in [(ROWS_A, 1), (ROWS_B, 2), (ROWS_C, 3)] {
        assert_eq!(ingest(&mut core, rows, lsn), Status::Ok);
        flush(&mut core);
    }
    register(&mut core, host_def("by_host", RefreshPolicy::OnFlush));

    assert!(
        core.hold_cagg_read(read_task()).is_none(),
        "three partitions owed, one folds per tick: the read is held"
    );
    assert_eq!(core.maintenance.cagg_read_waiters.len(), 1);

    let mut ticks = 0;
    while !core.maintenance.cagg_read_waiters.is_empty() {
        ticks += 1;
        assert!(ticks <= 3, "the backlog folds within three ticks");
        assert_eq!(core.fold_pending_cagg_partitions(0), 1);
        if core.maintenance.cagg_read_waiters.is_empty() {
            break;
        }
        assert!(rx.try_pop().is_err(), "no answer while a backlog is owed");
        // The core serves other requests between ticks: this row stays
        // in the memtable, so the aggregate does not include it.
        let row = format!("metrics,host=d value=5i 170000000{ticks}500000000\n");
        assert_eq!(ingest(&mut core, &row, 10 + ticks), Status::Ok);
    }
    assert_eq!(ticks, 3, "one partition per tick, answered after the last");

    let resp = rx.try_pop().expect("the held read is answered").inner;
    assert_eq!(
        rows_of(&resp),
        vec![
            ("a".to_string(), 3, 10_101),
            ("b".to_string(), 2, 1_010),
            ("c".to_string(), 1, 7),
        ]
    );
    assert!(
        core.hold_cagg_read(read_task()).is_some(),
        "a read owing nothing runs at once"
    );
}

#[test]
fn a_held_read_past_its_deadline_is_answered_with_deadline_exceeded() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _tx, mut rx) = make_core_with_dir(dir.path());
    core.ts_tuning.cagg_fold_partitions_per_tick = 1;
    for (rows, lsn) in [(ROWS_A, 1), (ROWS_B, 2)] {
        assert_eq!(ingest(&mut core, rows, lsn), Status::Ok);
        flush(&mut core);
    }
    register(&mut core, host_def("by_host", RefreshPolicy::OnFlush));
    let mut task = read_task();
    task.request.deadline = std::time::Instant::now()
        .checked_sub(std::time::Duration::from_millis(1))
        .expect("an instant one millisecond ago");
    assert!(core.hold_cagg_read(task).is_none());
    core.answer_cagg_read_waiters();
    let resp = rx.try_pop().expect("the expired read is answered").inner;
    assert_ne!(resp.status, Status::Ok);
    assert!(
        matches!(
            resp.error_code.as_deref(),
            Some(ErrorCode::DeadlineExceeded)
        ),
        "{:?}",
        resp.error_code
    );
    assert!(core.maintenance.cagg_read_waiters.is_empty());
}

#[test]
fn reading_an_unknown_aggregate_is_refused() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
    let resp = core.execute_ts_read_aggregate(
        &task_at(20),
        COLLECTION,
        "missing",
        nodedb_types::SystemTimeScope::Current,
    );
    assert_ne!(resp.status, Status::Ok);
}
