#[test]
fn minted_markers_rise_while_the_wall_repeats() {
    let cuts = super::CalvinCuts::default();
    let markers: Vec<u64> = (0..32).map(|_| cuts.mint_marker(1_000_000, 3)).collect();
    assert!(
        markers.windows(2).all(|pair| pair[0] < pair[1]),
        "markers repeat or fall: {markers:?}"
    );
}

#[test]
fn a_minted_marker_is_a_wall_time_that_carries_the_node() {
    let cuts = super::CalvinCuts::default();
    let wall = 1_797_000_000_123_456_789u64;
    let marker = cuts.mint_marker(wall, 7);
    assert!(
        marker >= wall && marker < wall + 512,
        "marker {marker} is not at the wall {wall}"
    );
    assert_eq!(marker & 0xFF, 7);
}

/// A wall time whose low byte lies above the node id's still mints a
/// marker at or above it: a write stamped at the wall lies below the cut.
#[test]
fn a_marker_never_falls_below_the_wall() {
    let cuts = super::CalvinCuts::default();
    let wall = 1_797_000_000_123_456_000u64 | 0xF0;
    let marker = cuts.mint_marker(wall, 0x0103);
    assert!(marker >= wall, "marker {marker} below the wall {wall}");
    assert!(marker < wall + 256, "marker {marker} far above {wall}");
    assert_eq!(marker & 0xFF, 0x03);
    let fits = (wall & !0xFF) | 0x03;
    let exact = super::CalvinCuts::default().mint_marker(fits, 3);
    assert_eq!(exact, fits, "a wall that fits the node keeps its slot");
}

/// A wall time at the top of the range never wraps the marker to zero.
#[test]
fn a_marker_at_the_top_of_the_range_does_not_wrap() {
    let cuts = super::CalvinCuts::default();
    let first = cuts.mint_marker(u64::MAX - 3, 9);
    let second = cuts.mint_marker(u64::MAX - 3, 9);
    assert!(first > u64::MAX - 512, "the first marker wrapped: {first}");
    assert!(second >= first, "the second marker wrapped: {second}");
    assert_eq!(first & 0xFF, 9);
}

use super::*;

/// `all_passed` agrees with `lagging(..).is_empty()` for every mix of
/// registered and passed vShards, including a pass by an unregistered one.
#[test]
fn all_passed_agrees_with_lagging() {
    let cuts = CalvinCuts::default();
    assert!(cuts.all_passed(7), "no scheduler: nothing lags");
    for vshard in [1, 2, 3] {
        cuts.register(vshard);
    }
    assert!(!cuts.all_passed(7));
    cuts.note_passed(1, 7);
    cuts.note_passed(2, 7);
    assert!(!cuts.all_passed(7));
    assert_eq!(cuts.all_passed(7), cuts.lagging(7).is_empty());
    cuts.note_passed(9, 7);
    assert!(!cuts.all_passed(7), "an unregistered pass does not count");
    assert_eq!(cuts.all_passed(7), cuts.lagging(7).is_empty());
    cuts.note_passed(3, 7);
    assert!(cuts.all_passed(7));
    assert_eq!(cuts.all_passed(7), cuts.lagging(7).is_empty());
    assert!(!cuts.all_passed(8), "another marker passed nothing");
}

#[tokio::test]
async fn a_cut_waits_for_every_registered_scheduler() {
    let cuts = CalvinCuts::default();
    cuts.register(1);
    cuts.register(2);
    cuts.note_passed(1, 50);
    let soon = tokio::time::Instant::now() + std::time::Duration::from_millis(20);
    assert_eq!(cuts.await_passed(50, soon).await, vec![2]);

    cuts.note_passed(2, 50);
    let later = tokio::time::Instant::now() + std::time::Duration::from_secs(1);
    assert!(cuts.await_passed(50, later).await.is_empty());
    assert_eq!(
        cuts.lagging(55),
        vec![1, 2],
        "no scheduler passed marker 55"
    );
}

/// A read cut waits for the marker's instant and every scheduler's pass,
/// and the first marker with a watermark keeps its instant.
#[tokio::test]
async fn a_read_cut_waits_for_the_instant_and_every_pass() {
    let cuts = CalvinCuts::default();
    cuts.register(1);
    cuts.note_passed(1, 70);
    let soon = tokio::time::Instant::now() + std::time::Duration::from_millis(20);
    assert_eq!(cuts.await_instant(70, soon).await, None, "no instant yet");

    cuts.note_instant(70, 4, Some(1_000));
    cuts.note_instant(70, 9, Some(2_000));
    let later = tokio::time::Instant::now() + std::time::Duration::from_secs(1);
    assert_eq!(cuts.await_instant(70, later).await, Some(Some(1_000)));

    // A higher marker passing first says nothing of a lower one placed
    // later in the log.
    cuts.note_instant(60, 12, Some(3_000));
    assert_eq!(cuts.lagging(60), vec![1]);
    cuts.note_passed(1, 60);
    assert!(cuts.lagging(60).is_empty());

    // A retired scheduler is no longer waited on.
    cuts.register(2);
    assert_eq!(cuts.lagging(60), vec![2]);
    cuts.unregister(2);
    assert!(cuts.lagging(60).is_empty());
}

/// A group's cut waits for the marker to apply and for the schedulers of
/// that group's vShards only, and reports the first copy's index.
#[tokio::test]
async fn a_group_cut_waits_for_its_own_vshards() {
    let cuts = CalvinCuts::default();
    cuts.register(1);
    cuts.register(2);
    cuts.register(3);
    let group: BTreeSet<u32> = [1, 2, 9].into_iter().collect();
    let soon = || tokio::time::Instant::now() + std::time::Duration::from_millis(20);

    cuts.note_passed(1, 80);
    cuts.note_passed(2, 80);
    assert_eq!(
        cuts.await_vshards_passed(80, &group, soon()).await,
        None,
        "the marker has not applied here"
    );

    cuts.note_instant(80, 33, None);
    cuts.note_instant(80, 40, None);
    assert_eq!(
        cuts.await_vshards_passed(80, &group, soon()).await,
        Some(33),
        "vShard 3 is not in the group and vShard 9 runs no scheduler here"
    );

    let other: BTreeSet<u32> = [3].into_iter().collect();
    assert_eq!(cuts.await_vshards_passed(80, &other, soon()).await, None);
}

/// A group's barrier waits only on the schedulers of its vShards that
/// run here, and only until each passed exactly the cut's marker.
#[test]
fn a_group_lags_on_its_own_registered_vshards() {
    let cuts = CalvinCuts::default();
    cuts.register(1);
    cuts.register(2);
    assert_eq!(cuts.lagging_among(90, &[1, 2, 9]), vec![1, 2]);
    cuts.note_passed(1, 90);
    cuts.note_passed(2, 91);
    assert_eq!(
        cuts.lagging_among(90, &[1, 2, 9]),
        vec![2],
        "vShard 2 passed another marker; vShard 9 runs no scheduler here"
    );
    cuts.note_passed(2, 90);
    assert!(cuts.lagging_among(90, &[1, 2, 9]).is_empty());
    assert!(cuts.lagging_among(95, &[]).is_empty(), "no vShard, no wait");
}
