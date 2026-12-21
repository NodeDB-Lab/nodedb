use super::*;

fn deadline_in(ms: u64) -> tokio::time::Instant {
    tokio::time::Instant::now() + Duration::from_millis(ms)
}

#[test]
fn a_reservation_releases_on_drop_after_success_or_error() {
    let registry = OrdinalReservations::new();
    let clock = OrdinalClock::new();
    let applied = || -> Result<(), crate::Error> {
        let (_, _guard) = registry.reserve_with(|| Some(clock.next_ordinal()));
        Ok(())
    };
    applied().expect("applied");
    assert_eq!(registry.open_count(), 0, "a write that applied releases");
    let failed = || -> Result<(), crate::Error> {
        let (_, _guard) = registry.reserve_with(|| Some(clock.next_ordinal()));
        Err(crate::Error::Internal {
            detail: "refused".into(),
        })
    };
    assert!(failed().is_err());
    assert_eq!(registry.open_count(), 0, "a write that failed releases");
    let (ordinal, none) = registry.reserve_with(|| None);
    assert!(ordinal.is_none() && none.is_none());
    assert_eq!(registry.open_count(), 0, "no draw registers nothing");
}

/// A write future dropped mid-flight releases its reservation.
#[tokio::test]
async fn a_cancelled_write_releases() {
    let registry = OrdinalReservations::new();
    let clock = OrdinalClock::new();
    let held = Arc::clone(&registry);
    let write = tokio::spawn(async move {
        let (_, _guard) = held.reserve_with(|| Some(clock.next_ordinal()));
        std::future::pending::<()>().await;
    });
    while registry.open_count() == 0 {
        tokio::task::yield_now().await;
    }
    write.abort();
    let _ = write.await;
    assert_eq!(registry.open_count(), 0);
}

/// The close waits for an in-flight reservation below the cut, and a
/// draw after the close stamps above the cut.
#[tokio::test]
async fn the_close_waits_for_a_reservation_below_the_cut() {
    let registry = OrdinalReservations::new();
    let clock = Arc::new(OrdinalClock::new());
    let (ordinal, guard) = registry.reserve_with(|| Some(clock.next_ordinal()));
    let ordinal = ordinal.expect("drawn");
    let cut = ordinal + 10;
    let releaser = tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(50)).await;
        drop(guard);
    });
    let started = Instant::now();
    registry
        .close_through(&clock, cut, deadline_in(5_000))
        .await
        .expect("closed once the write applied");
    assert!(started.elapsed() >= Duration::from_millis(40));
    releaser.await.expect("join");
    assert!(
        clock.next_ordinal() > cut,
        "a later draw stamps above the cut"
    );
}

#[tokio::test]
async fn a_reservation_above_the_cut_does_not_block() {
    let registry = OrdinalReservations::new();
    let clock = OrdinalClock::new();
    let (ordinal, _guard) = registry.reserve_with(|| Some(clock.next_ordinal()));
    let cut = ordinal.expect("drawn") - 1;
    registry
        .close_through(&clock, cut, deadline_in(10))
        .await
        .expect("nothing at or below the cut");
}

#[tokio::test]
async fn an_open_reservation_holds_the_close_until_the_deadline() {
    let registry = OrdinalReservations::new();
    let clock = OrdinalClock::new();
    let (ordinal, _guard) = registry.reserve_with(|| Some(clock.next_ordinal()));
    let ordinal = ordinal.expect("drawn");
    let blocked = registry
        .close_through(&clock, ordinal, deadline_in(30))
        .await
        .expect_err("the write never applied");
    assert_eq!(blocked.ordinal, ordinal);
    assert!(!is_leaked(&blocked), "a fresh reservation is not a leak");
}
