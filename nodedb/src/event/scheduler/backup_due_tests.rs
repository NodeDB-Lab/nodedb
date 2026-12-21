use super::*;

fn every_five() -> CronExpr {
    CronExpr::parse("*/5 * * * *").unwrap()
}

#[test]
fn a_new_schedule_arms_or_runs_the_current_minute_only() {
    assert_eq!(next_step(None, 7, &every_five(), 0), BackupStep::Arm(7));
    assert_eq!(next_step(None, 10, &every_five(), 0), BackupStep::Run(10));
}

#[test]
fn a_due_minute_above_the_mark_runs_whoever_reads_it() {
    // Armed at 7, minute 10 was due, and the clock reads 12.
    assert_eq!(
        next_step(Some(7), 12, &every_five(), 0),
        BackupStep::Run(10)
    );
    assert_eq!(next_step(Some(10), 12, &every_five(), 0), BackupStep::Idle);
    assert_eq!(next_step(Some(10), 10, &every_five(), 0), BackupStep::Idle);
}

#[test]
fn missed_minutes_collapse_into_the_newest() {
    assert_eq!(
        next_step(Some(4), 31, &every_five(), 0),
        BackupStep::Run(30)
    );
    assert_eq!(next_step(Some(30), 34, &every_five(), 0), BackupStep::Idle);
}

#[test]
fn the_timezone_offset_shifts_the_matching_minutes() {
    let hourly = CronExpr::parse("0 * * * *").unwrap();
    // UTC minute 90 is 01:30 UTC, and 02:00 at +00:30.
    assert_eq!(next_step(Some(60), 90, &hourly, 0), BackupStep::Idle);
    assert_eq!(next_step(Some(60), 90, &hourly, 1_800), BackupStep::Run(90));
}
