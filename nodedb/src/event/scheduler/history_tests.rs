use super::*;

#[test]
fn current_job_run_roundtrip() {
    let run = JobRun {
        database_id: 42,
        schedule_name: "cleanup".into(),
        tenant_id: 7,
        started_at: 1_700_000_000_000,
        duration_ms: 150,
        success: false,
        error: Some("timeout".into()),
    };
    let bytes = zerompk::to_msgpack_vec(&run).unwrap();
    let decoded = decode_job_run(&bytes).unwrap();

    assert_eq!(decoded.database_id, 42);
    assert_eq!(decoded.schedule_name, "cleanup");
    assert_eq!(decoded.tenant_id, 7);
    assert_eq!(decoded.started_at, 1_700_000_000_000);
    assert_eq!(decoded.duration_ms, 150);
    assert!(!decoded.success);
    assert_eq!(decoded.error.as_deref(), Some("timeout"));
}

/// A positional run without `database_id` fails to decode.
#[derive(zerompk::ToMessagePack)]
struct PositionalJobRun {
    schedule_name: String,
    tenant_id: u64,
    started_at: u64,
    duration_ms: u64,
    success: bool,
    error: Option<String>,
}

#[test]
fn positional_job_run_is_refused() {
    let positional = PositionalJobRun {
        schedule_name: "cleanup".into(),
        tenant_id: 7,
        started_at: 1_700_000_000_000,
        duration_ms: 150,
        success: false,
        error: Some("timeout".into()),
    };
    let bytes = zerompk::to_msgpack_vec(&positional).unwrap();
    assert!(decode_job_run(&bytes).is_err());
}

#[test]
fn record_and_retrieve() {
    let dir = tempfile::tempdir().unwrap();
    let store = JobHistoryStore::open(dir.path()).unwrap();

    let run = JobRun {
        database_id: 0,
        schedule_name: "cleanup".into(),
        tenant_id: 1,
        started_at: 1700000000000,
        duration_ms: 150,
        success: true,
        error: None,
    };
    store.record(run).unwrap();

    let last = store.last_run(0, 1, "cleanup").unwrap();
    assert_eq!(last.schedule_name, "cleanup");
    assert!(last.success);
}

#[test]
fn last_runs_filtered() {
    let dir = tempfile::tempdir().unwrap();
    let store = JobHistoryStore::open(dir.path()).unwrap();

    for i in 0..5 {
        store
            .record(JobRun {
                database_id: 0,
                schedule_name: "a".into(),
                tenant_id: 1,
                started_at: i,
                duration_ms: 10,
                success: true,
                error: None,
            })
            .unwrap();
    }
    store
        .record(JobRun {
            database_id: 0,
            schedule_name: "b".into(),
            tenant_id: 1,
            started_at: 100,
            duration_ms: 10,
            success: false,
            error: Some("timeout".into()),
        })
        .unwrap();

    let a_runs = store.last_runs(0, 1, "a", 3);
    assert_eq!(a_runs.len(), 3);

    let b_runs = store.last_runs(0, 1, "b", 10);
    assert_eq!(b_runs.len(), 1);
    assert!(!b_runs[0].success);
}

#[test]
fn same_schedule_name_history_is_database_scoped() {
    let dir = tempfile::tempdir().unwrap();
    let store = JobHistoryStore::open(dir.path()).unwrap();
    for database_id in [1, 2] {
        store
            .record(JobRun {
                database_id,
                schedule_name: "cleanup".into(),
                tenant_id: 1,
                started_at: database_id,
                duration_ms: 1,
                success: true,
                error: None,
            })
            .unwrap();
    }
    assert_eq!(store.last_runs(1, 1, "cleanup", 10).len(), 1);
    assert_eq!(store.last_runs(2, 1, "cleanup", 10).len(), 1);
}

#[test]
fn prunes_stale_runs_on_disk_and_bounds_reopen() {
    let dir = tempfile::tempdir().unwrap();
    let make_run = |ts: u64| JobRun {
        database_id: 0,
        schedule_name: "cleanup".into(),
        tenant_id: 1,
        started_at: ts,
        duration_ms: 1,
        success: true,
        error: None,
    };

    {
        let store = JobHistoryStore::open_with_limit(dir.path(), 5).unwrap();
        for ts in 1..=8 {
            store.record(make_run(ts)).unwrap();
        }
        let timestamps: Vec<u64> = store
            .last_runs(0, 1, "cleanup", 20)
            .into_iter()
            .map(|r| r.started_at)
            .collect();
        assert_eq!(timestamps, vec![8, 7, 6, 5, 4]);
    }

    // Reopen with the full default limit: disk pruning must have removed 1..=3.
    {
        let reopened = JobHistoryStore::open(dir.path()).unwrap();
        let timestamps: Vec<u64> = reopened
            .last_runs(0, 1, "cleanup", 20)
            .into_iter()
            .map(|r| r.started_at)
            .collect();
        assert_eq!(timestamps, vec![8, 7, 6, 5, 4]);
    }

    // Reopen with a tighter limit: load must bound the in-memory queue.
    let bounded = JobHistoryStore::open_with_limit(dir.path(), 3).unwrap();
    let timestamps: Vec<u64> = bounded
        .last_runs(0, 1, "cleanup", 20)
        .into_iter()
        .map(|r| r.started_at)
        .collect();
    assert_eq!(timestamps, vec![8, 7, 6]);
}
