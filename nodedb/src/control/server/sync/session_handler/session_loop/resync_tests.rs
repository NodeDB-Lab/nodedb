use std::collections::VecDeque;

use super::*;

#[tokio::test(start_paused = true)]
async fn a_slow_consumer_is_closed() {
    let mut recent = VecDeque::new();
    for _ in 0..SLOW_CONSUMER_RESYNCS {
        assert!(!note_resync(&mut recent, Instant::now()));
        tokio::time::advance(Duration::from_secs(1)).await;
    }
    assert!(
        note_resync(&mut recent, Instant::now()),
        "one resync past the limit in the window closes the session"
    );
}

/// An admin session owes three requested family resyncs at connect.
/// Seven queue drops in the window after that leave it open: only the
/// drops count.
#[tokio::test(start_paused = true)]
async fn connect_resyncs_do_not_count_toward_a_slow_consumer() {
    let mut recent = VecDeque::new();
    for _ in DefinitionFamily::ALL {
        assert!(!note_resync_of(
            ResyncCause::Requested,
            &mut recent,
            Instant::now()
        ));
    }
    for _ in 0..7 {
        assert!(
            !note_resync_of(ResyncCause::Drop, &mut recent, Instant::now()),
            "seven drops after connect closed the session"
        );
        tokio::time::advance(Duration::from_secs(1)).await;
    }
    assert_eq!(recent.len(), 7, "only the drops are recorded");
}

#[tokio::test(start_paused = true)]
async fn a_refused_notice_resync_does_not_count() {
    let mut recent = VecDeque::new();
    for _ in 0..SLOW_CONSUMER_RESYNCS * 2 {
        assert!(!note_resync_of(
            ResyncCause::Requested,
            &mut recent,
            Instant::now()
        ));
    }
    assert!(recent.is_empty());
}

#[tokio::test(start_paused = true)]
async fn resyncs_spread_past_the_window_are_not_slow() {
    let mut recent = VecDeque::new();
    for _ in 0..SLOW_CONSUMER_RESYNCS * 3 {
        assert!(!note_resync(&mut recent, Instant::now()));
        tokio::time::advance(
            SLOW_CONSUMER_WINDOW / SLOW_CONSUMER_RESYNCS as u32 + Duration::from_secs(1),
        )
        .await;
    }
}

#[test]
fn a_resync_flood_is_limited() {
    let mut session = SyncSession::new("resync-flood".into());
    let mut budget = usize::MAX;
    let admitted = (0..1000)
        .filter(|_| admit(&mut session, &mut budget).is_ok())
        .count();
    let burst = crate::control::server::sync::async_dispatch::snapshot_rate().burst as usize;
    assert!(
        admitted <= burst + 1,
        "{admitted} resyncs passed a bucket of burst {burst}"
    );
}

#[test]
fn a_wake_runs_at_most_its_resync_budget() {
    let mut session = SyncSession::new("resync-budget".into());
    let mut budget = MAX_RESYNCS_PER_WAKE;
    let admitted = (0..MAX_RESYNCS_PER_WAKE * 2)
        .filter(|_| admit(&mut session, &mut budget).is_ok())
        .count();
    assert_eq!(admitted, MAX_RESYNCS_PER_WAKE);
}
