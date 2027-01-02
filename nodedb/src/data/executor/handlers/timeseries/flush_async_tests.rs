// SPDX-License-Identifier: BUSL-1.1

use std::collections::HashMap;

use nodedb_types::DatabaseId;

use crate::data::executor::core_loop::ts_flush_worker::{TsFlushJob, TsFlushWorker};
use crate::data::executor::handlers::timeseries::flush::TsPartitionFold;
use crate::data::executor::handlers::timeseries::flush_buckets::stage_and_commit_owned;
use crate::data::executor::timeseries_checkpoint::stamp::{
    TS_STAMP_FILE, TsReplayStamp, read_ts_stamp,
};
use crate::engine::timeseries::columnar_memtable::{
    Cells, ColumnData, ColumnType, ColumnarDrainResult, ColumnarSchema, TimeKind,
};
use crate::engine::timeseries::columnar_segment::{
    ColumnarSegmentReader, ColumnarSegmentWriter, StagedPartitionOptions,
};
use crate::types::TenantId;

fn sample_bucket(ts: i64, val: f64) -> (u64, ColumnarDrainResult) {
    let schema = ColumnarSchema {
        columns: vec![
            ("ts".to_owned(), ColumnType::Timestamp(TimeKind::Millis)),
            ("v".to_owned(), ColumnType::Float64),
        ],
        timestamp_idx: 0,
        codecs: Vec::new(),
    };
    let columns = vec![
        ColumnData::Timestamp(Cells::from(vec![ts])),
        ColumnData::Float64(Cells::from(vec![val])),
    ];
    (
        60_000,
        ColumnarDrainResult {
            columns,
            schema,
            symbol_dicts: HashMap::new(),
            row_count: 1,
            min_ts: ts,
            max_ts: ts,
            max_system_ts: ts,
            series_row_counts: HashMap::new(),
        },
    )
}

#[test]
fn write_partition_staged_writes_extra_file_and_readable_meta() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (_, rows) = sample_bucket(1_000, 3.5);
    let stamp = TsReplayStamp::default();
    let stamp_bytes =
        crate::data::executor::timeseries_checkpoint::stamp::encode_ts_stamp(dir.path(), &stamp)
            .expect("encode stamp");

    let writer = ColumnarSegmentWriter::new(dir.path());
    let meta = writer
        .write_partition_staged(
            "pending-test-0",
            &rows.view(),
            60_000,
            42,
            None,
            StagedPartitionOptions {
                extra_file: Some((TS_STAMP_FILE, &stamp_bytes)),
                sync_parent_dir: false,
            },
        )
        .expect("write_partition_staged");

    assert_eq!(meta.row_count, 1);
    let part_dir = dir.path().join("pending-test-0");
    assert!(read_ts_stamp(&part_dir).expect("read stamp").is_some());
    let read_meta = ColumnarSegmentReader::read_meta(&part_dir, None).expect("read meta");
    assert_eq!(read_meta.row_count, 1);
}

#[test]
fn parallel_stage_and_commit_owned_commits_all_buckets() {
    let dir = tempfile::tempdir().expect("tempdir");
    let buckets: Vec<_> = (0..6)
        .map(|i| sample_bucket((i + 1) * 60_000, i as f64))
        .collect();
    let stamp = TsReplayStamp::default();

    let committed =
        stage_and_commit_owned(dir.path(), buckets, &stamp, 99, None).expect("stage_and_commit");
    assert_eq!(committed.partitions.len(), 6);
    assert_eq!(committed.manifest.moves.len(), 6);
    assert!(
        crate::data::executor::handlers::timeseries::flush_commit::has_uninstalled_flush(
            dir.path()
        )
        .expect("probe manifest")
    );
}

#[test]
fn ts_flush_worker_runs_off_thread_and_drains_cleanly() {
    let dir = tempfile::tempdir().expect("tempdir");
    let key = (DatabaseId::DEFAULT, TenantId::new(1), "metrics".to_owned());
    let buckets: Vec<_> = (0..4)
        .map(|i| sample_bucket((i + 1) * 60_000, i as f64))
        .collect();

    let mut worker = TsFlushWorker::default();
    let job = TsFlushJob {
        key: key.clone(),
        segment_dir: dir.path().to_path_buf(),
        now_ms: 1_000_000,
        fold: TsPartitionFold::Now,
        flush_wal_lsn: 123,
        stamp: TsReplayStamp::default(),
        kek: None,
        buckets,
    };
    assert!(worker.try_submit(job).is_ok(), "submit");
    assert!(worker.has_pending(&key));

    let done = worker.wait_for(&key).expect("completion");
    assert!(!worker.has_pending(&key));
    let committed = done.result.expect("committed");
    assert_eq!(committed.partitions.len(), 4);
    assert!(
        !crate::data::executor::handlers::timeseries::flush_commit::has_uninstalled_flush(
            dir.path()
        )
        .expect("probe manifest"),
        "worker thread must finish install_flush and unlink flush.commit"
    );
}

#[test]
fn cagg_refresh_cut_fences_only_target_collection_and_serves_unrelated() {
    use crate::data::executor::core_loop::ts_flush_worker::PendingTsCaggCut;
    use crate::data::executor::task::ExecutionTask;
    use crate::types::RequestId;
    use nodedb_physical::physical_plan::{PhysicalPlan, RefreshCut, TimeseriesOp};
    use nodedb_types::QualifiedCollection;

    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _req_tx, mut resp_rx) =
        crate::data::executor::core_loop::tests::make_core_with_dir(dir.path());
    let key_m = (DatabaseId::DEFAULT, TenantId::new(1), "m".to_owned());

    let mut cut_req = crate::data::executor::core_loop::tests::make_default_task().request;
    cut_req.request_id = RequestId::new(10);
    cut_req.plan = PhysicalPlan::Timeseries(TimeseriesOp::RefreshAggregate {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "m"),
        cut: RefreshCut {
            aggregate: "m_1m".to_owned(),
            incarnation: nodedb_types::Hlc::new(1, 0),
            refresh_id: 1,
            periodic: false,
        },
    });
    core.ts_replay.flush_worker.park_cut(
        key_m.clone(),
        PendingTsCaggCut {
            task: ExecutionTask::new(cut_req),
            root: "m".to_owned(),
            cut: RefreshCut {
                aggregate: "m_1m".to_owned(),
                incarnation: nodedb_types::Hlc::new(1, 0),
                refresh_id: 1,
                periodic: false,
            },
            now_ms: 1_000_000,
        },
    );

    // Concurrent task on unrelated collection `d1` passes immediately.
    let mut d1_req = crate::data::executor::core_loop::tests::make_default_task().request;
    d1_req.request_id = RequestId::new(11);
    assert!(
        core.hold_cagg_refresh_cut(ExecutionTask::new(d1_req))
            .is_some(),
        "unrelated collection d1 must not be fenced by m's refresh cut"
    );

    // Concurrent task on `m` is held behind m's fence.
    let mut m_req = crate::data::executor::core_loop::tests::make_default_task().request;
    m_req.request_id = RequestId::new(12);
    m_req.plan = PhysicalPlan::Timeseries(TimeseriesOp::Truncate {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "m"),
        restart_identity: false,
    });
    assert!(
        core.hold_cagg_refresh_cut(ExecutionTask::new(m_req))
            .is_none(),
        "concurrent op on m must be fenced while m's cut flushes"
    );

    // Releasing the cut answers request 10 and re-queues request 12.
    let (parked, fenced) = core.ts_replay.flush_worker.release_cut(&key_m);
    assert!(parked.is_some());
    assert_eq!(fenced.len(), 1);
    assert_eq!(fenced[0].request_id().as_u64(), 12);
    assert!(resp_rx.try_pop().is_err());
}

#[test]
fn drop_drains_in_flight_ts_flush_and_discards_orphan_state() {
    use crate::bridge::envelope::Status;
    use crate::data::executor::core_loop::ts_flush_worker::PendingTsCaggCut;
    use crate::data::executor::handlers::clear_versioned_sparse::CollectionClear;
    use crate::data::executor::task::ExecutionTask;
    use crate::types::RequestId;
    use nodedb_physical::physical_plan::{PhysicalPlan, RefreshCut, TimeseriesOp};
    use nodedb_types::QualifiedCollection;

    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _req_tx, mut resp_rx) =
        crate::data::executor::core_loop::tests::make_core_with_dir(dir.path());
    let key = (DatabaseId::DEFAULT, TenantId::new(1), "metrics".to_owned());
    let segment_dir = crate::data::executor::handlers::timeseries::paths::ts_collection_dir(
        dir.path(),
        DatabaseId::DEFAULT.as_u64(),
        1,
        "metrics",
    );
    std::fs::create_dir_all(&segment_dir).expect("create segment_dir");

    let buckets: Vec<_> = (0..4)
        .map(|i| sample_bucket((i + 1) * 60_000, i as f64))
        .collect();
    let job = TsFlushJob {
        key: key.clone(),
        segment_dir: segment_dir.clone(),
        now_ms: 1_000_000,
        fold: TsPartitionFold::Now,
        flush_wal_lsn: 321,
        stamp: TsReplayStamp::default(),
        kek: None,
        buckets,
    };
    assert!(
        core.ts_replay.flush_worker.try_submit(job).is_ok(),
        "submit"
    );
    assert!(core.ts_replay.flush_worker.has_pending(&key));

    let mut cut_req = crate::data::executor::core_loop::tests::make_default_task().request;
    cut_req.request_id = RequestId::new(20);
    let cut = RefreshCut {
        aggregate: "metrics_1m".to_owned(),
        incarnation: nodedb_types::Hlc::new(1, 0),
        refresh_id: 2,
        periodic: false,
    };
    cut_req.plan = PhysicalPlan::Timeseries(TimeseriesOp::RefreshAggregate {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "metrics"),
        cut: cut.clone(),
    });
    core.ts_replay.flush_worker.park_cut(
        key.clone(),
        PendingTsCaggCut {
            task: ExecutionTask::new(cut_req),
            root: "metrics".to_owned(),
            cut,
            now_ms: 1_000_000,
        },
    );

    let mut fenced_req = crate::data::executor::core_loop::tests::make_default_task().request;
    fenced_req.request_id = RequestId::new(21);
    core.ts_replay
        .flush_worker
        .push_fenced(&key, ExecutionTask::new(fenced_req));

    core.clear_collection_all_engines(
        DatabaseId::DEFAULT,
        TenantId::new(1),
        "metrics",
        CollectionClear::Drop,
        true,
        true,
    )
    .expect("clear_collection_all_engines");

    // In-flight worker job drained and discarded; no revived registry or state.
    assert!(!core.ts_replay.flush_worker.has_pending(&key));
    assert!(!core.ts_registries.contains_key(&key));
    assert!(!core.ts_replay.stamps.contains_key(&key));
    assert!(!core.columnar_memtables.contains_key(&key));

    // Polling completions after DROP must not resurrect anything.
    core.poll_ts_flush_completions();
    assert!(!core.ts_registries.contains_key(&key));
    assert!(!core.ts_replay.stamps.contains_key(&key));

    // Parked cut was answered with an error response (CollectionNotFound).
    let resp = resp_rx.try_pop().expect("parked cut error response");
    assert_eq!(resp.inner.request_id.as_u64(), 20);
    assert_eq!(resp.inner.status, Status::Error);

    // Fenced task was re-queued so it does not hang.
    let mut saw_fenced = false;
    while let Some(task) = core.task_queue.pop_front() {
        if task.request_id().as_u64() == 21 {
            saw_fenced = true;
        }
    }
    assert!(saw_fenced, "fenced task 21 must be re-queued after DROP");
}

#[test]
fn ensure_ts_registry_skips_recovery_while_flush_pending() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _req_tx, _resp_rx) =
        crate::data::executor::core_loop::tests::make_core_with_dir(dir.path());
    let key = (DatabaseId::DEFAULT, TenantId::new(1), "metrics".to_owned());
    let segment_dir = crate::data::executor::handlers::timeseries::paths::ts_collection_dir(
        dir.path(),
        DatabaseId::DEFAULT.as_u64(),
        1,
        "metrics",
    );
    let pending_dir = segment_dir.join("pending-0000000000000001-0");
    std::fs::create_dir_all(&pending_dir).expect("create pending dir");

    let buckets: Vec<_> = (0..4)
        .map(|i| sample_bucket((i + 1) * 60_000, i as f64))
        .collect();
    let job = TsFlushJob {
        key: key.clone(),
        segment_dir: segment_dir.clone(),
        now_ms: 1_000_000,
        fold: TsPartitionFold::Now,
        flush_wal_lsn: 1,
        stamp: TsReplayStamp::default(),
        kek: None,
        buckets,
    };
    assert!(
        core.ts_replay.flush_worker.try_submit(job).is_ok(),
        "submit"
    );
    assert!(core.ts_replay.flush_worker.has_pending(&key));

    // Collection is not yet in `ts_registries`; `ensure_ts_registry` must
    // return early without running `recover_interrupted_flushes` (#795).
    core.ensure_ts_registry(TenantId::new(1), DatabaseId::DEFAULT, "metrics")
        .expect("ensure_ts_registry");
    assert!(!core.ts_registries.contains_key(&key));

    // `roll_forward_ts_flush` must also skip while worker owns the directory.
    assert!(
        !core
            .roll_forward_ts_flush(&key, 1_000_000)
            .expect("roll_forward_ts_flush")
    );

    // Drain cleanly.
    let _ = core.ts_replay.flush_worker.wait_for(&key);
}

#[test]
fn failed_offloaded_flush_rearms_idle_retry_timer() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _req_tx, _resp_rx) =
        crate::data::executor::core_loop::tests::make_core_with_dir(dir.path());
    let key = (DatabaseId::DEFAULT, TenantId::new(1), "metrics".to_owned());

    // Place a regular file where `segment_dir` belongs so the worker fails.
    let segment_dir = crate::data::executor::handlers::timeseries::paths::ts_collection_dir(
        dir.path(),
        DatabaseId::DEFAULT.as_u64(),
        1,
        "metrics",
    );
    std::fs::create_dir_all(segment_dir.parent().expect("parent")).expect("mkdir parent");
    std::fs::write(&segment_dir, b"not a directory").expect("write blocker file");

    let buckets: Vec<_> = (0..4)
        .map(|i| sample_bucket((i + 1) * 60_000, i as f64))
        .collect();
    let job = TsFlushJob {
        key: key.clone(),
        segment_dir,
        now_ms: 1_000_000,
        fold: TsPartitionFold::Now,
        flush_wal_lsn: 2,
        stamp: TsReplayStamp::default(),
        kek: None,
        buckets,
    };
    core.last_ts_ingest = None;
    assert!(
        core.ts_replay.flush_worker.try_submit(job).is_ok(),
        "submit"
    );

    // Wait for worker completion by draining into `poll_ts_flush_completions`.
    let start = std::time::Instant::now();
    while core.ts_replay.flush_worker.has_pending(&key) {
        core.poll_ts_flush_completions();
        assert!(
            start.elapsed() < std::time::Duration::from_secs(5),
            "timed out waiting for failing worker job"
        );
        std::thread::yield_now();
    }
    assert!(
        core.last_ts_ingest.is_some(),
        "failed offloaded flush must re-arm last_ts_ingest for automatic retry (#795)"
    );
}
