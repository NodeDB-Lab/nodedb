use super::*;

const SECOND_NS: i64 = 1_000_000_000;

#[test]
fn a_snapshot_within_the_limit_runs() {
    let now = 1_000 * SECOND_NS;
    let limit = Duration::from_secs(300);
    snapshot_age_within(now - 299 * SECOND_NS, now, limit).expect("in time");
    snapshot_age_within(now - 300 * SECOND_NS, now, limit).expect("at the limit");
    snapshot_age_within(now + SECOND_NS, now, limit).expect("a cut ahead of the clock");
}

#[test]
fn an_old_snapshot_fails_naming_its_age_and_the_limit() {
    let now = 1_000 * SECOND_NS;
    let error = snapshot_age_within(now - 301 * SECOND_NS, now, Duration::from_secs(300))
        .expect_err("too old");
    match &error {
        crate::Error::TxnSnapshotTooOld { age_ms, limit_ms } => {
            assert_eq!(*age_ms, 301_000);
            assert_eq!(*limit_ms, 300_000);
        }
        other => panic!("expected TxnSnapshotTooOld, got {other:?}"),
    }
    let message = error.to_string();
    assert!(
        message.contains("301000") && message.contains("300000"),
        "{message}"
    );
}
