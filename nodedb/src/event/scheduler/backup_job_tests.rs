use super::*;

#[test]
fn an_invalid_cron_is_skipped() {
    let schedule = |cron: &str| BackupScheduleSettings {
        database: "sales".into(),
        target: "s3://b/nightly".into(),
        cron: cron.into(),
        keep: 2,
    };
    let jobs = BackupJobs::new(&[schedule("*/5 * * * *"), schedule("bad")]);
    assert_eq!(jobs.jobs.len(), 1);
    assert_eq!(jobs.in_flight(), 0);
}

#[test]
fn each_outcome_is_recorded_in_history_and_metrics() {
    let metrics = SystemMetrics::new();
    let ok = Ok(BackupRun {
        envelope_uri: "s3://b/nightly/sales-1.ndbb".into(),
        bytes: 10,
        deleted: 2,
    });
    let run = record_outcome("backup:sales", 7, 1_000, 3_500, &ok, Some(&metrics));
    assert!(run.success);
    assert_eq!((run.database_id, run.duration_ms), (7, 2_500));
    assert_eq!(
        metrics.backup_schedule_runs_total.load(Ordering::Relaxed),
        1
    );
    assert_eq!(
        metrics
            .backup_schedule_envelopes_deleted_total
            .load(Ordering::Relaxed),
        2
    );
    assert_eq!(
        metrics
            .backup_schedule_last_success_timestamp_seconds
            .load(Ordering::Relaxed),
        3
    );

    let failed = Err(crate::Error::BadRequest {
        detail: "no such database".into(),
    });
    let run = record_outcome("backup:sales", 7, 4_000, 4_000, &failed, Some(&metrics));
    assert!(!run.success);
    assert!(run.error.unwrap().contains("no such database"));
    assert_eq!(
        metrics
            .backup_schedule_failures_total
            .load(Ordering::Relaxed),
        1
    );
}

#[test]
fn history_keeps_backup_runs_by_job_name() {
    let dir = tempfile::tempdir().unwrap();
    let history = JobHistoryStore::open(dir.path()).unwrap();
    let ok = Ok(BackupRun {
        envelope_uri: "u".into(),
        bytes: 1,
        deleted: 0,
    });
    history
        .record(record_outcome("backup:sales:s3://b/p", 7, 1, 2, &ok, None))
        .unwrap();
    assert!(
        history
            .last_run(7, 0, "backup:sales:s3://b/p")
            .unwrap()
            .success
    );
}
