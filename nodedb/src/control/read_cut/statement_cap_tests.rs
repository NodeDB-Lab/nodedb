use super::*;

#[test]
fn a_single_node_cut_closes_between_two_writes() {
    let clock = nodedb_types::OrdinalClock::new();
    let before = clock.next_ordinal();
    let cap = StatementCap {
        cap: clock_cap(&clock),
        marker: 0,
    };
    let after = clock.next_ordinal();
    let cut = cap.pin(i64::MAX / nodedb_types::NANOS_PER_MS).ordinal;
    assert!(before <= cut, "a write before the read is under the cut");
    assert!(after > cut, "a write after the read is above the cut");
    assert_eq!(
        cap.pin(5).ordinal,
        nodedb_types::ms_to_ordinal_upper(5),
        "an earlier time is not capped"
    );
    assert_eq!(
        cap.pin(-5).ordinal,
        0,
        "a time before the epoch reads nothing"
    );
}

/// A document version stamped from the Data Plane clock, with no Calvin
/// epoch applied (the marker's cut is `0`), sits under the cluster cap
/// and under a pin at its own millisecond. The marker's cut alone read
/// every such version as absent.
#[test]
fn a_clock_stamped_version_is_under_the_cluster_cut() {
    let clock = nodedb_types::OrdinalClock::new();
    let version = clock.next_ordinal();
    let no_epoch = 0;
    assert!(
        no_epoch < version,
        "the marker's cut alone hides the version"
    );
    let cap = StatementCap {
        cap: cluster_cap(clock_cap(&clock), no_epoch),
        marker: 9,
    };
    assert!(cap.cap >= version);
    let at_its_ms = cap.pin(nodedb_types::ordinal_to_ms(version));
    assert!(
        at_its_ms.ordinal >= version,
        "a cut at the version's ms reads it"
    );
    let future = cap.pin(nodedb_types::ordinal_to_ms(version) + 86_400_000);
    assert!(future.ordinal >= version, "a future cut reads it");
    let pinned = nodedb_types::SystemTimeScope::Pinned {
        ordinal: future.ordinal,
        cut_marker: future.marker,
    };
    assert!(
        pinned.as_of_ordinal() >= Some(version),
        "a pinned scope reads the version"
    );
}

/// A version stamped by a node whose clock leads, folded into this
/// node's clock when it applies, sits under a clock part read after
/// the fold.
#[tokio::test]
async fn a_folded_version_from_a_leading_clock_is_under_the_cap() {
    let clock = nodedb_types::OrdinalClock::new();
    let ahead = clock.next_ordinal() + 1_500_000;
    clock.update_from_remote(ahead);
    let cap = cluster_cap(settled_clock_cap(&clock).await, 0);
    assert!(cap >= ahead, "a folded version is under the cap");
    assert!(clock.next_ordinal() > cap, "a later write is above the cap");
}

/// A cut that ends below a fresh clock ordinal is past: no later stamp
/// falls at or below it. A cut in the clock's millisecond or later is
/// not.
#[test]
fn only_a_cut_below_the_clock_is_past() {
    let clock = nodedb_types::OrdinalClock::new();
    let now = clock.next_ordinal();
    let now_ms = nodedb_types::ordinal_to_ms(now);
    assert!(is_past_cut(now_ms - 1, now));
    assert!(
        !is_past_cut(now_ms, now),
        "the clock's own millisecond is not past"
    );
    assert!(!is_past_cut(now_ms + 1, now));
    let cap = StatementCap {
        cap: now,
        marker: 0,
    };
    assert_eq!(
        cap.pin(now_ms - 1).ordinal,
        nodedb_types::ms_to_ordinal_upper(now_ms - 1),
        "a past cut is never capped"
    );
}

/// Calvin epoch instants that ran ahead of the clock raise the cap.
#[test]
fn a_calvin_cut_ahead_of_the_clock_raises_the_cap() {
    let clock = nodedb_types::OrdinalClock::new();
    let local = clock_cap(&clock);
    let ahead = nodedb_types::ms_to_ordinal_upper(nodedb_types::ordinal_to_ms(local) + 5);
    assert_eq!(cluster_cap(local, ahead), ahead);
    assert_eq!(cluster_cap(local, 0), local);
}

/// The settled clock cap covers every version stamped before it, the
/// whole of its millisecond, and no version stamped after it.
#[tokio::test]
async fn a_settled_clock_cap_closes_its_millisecond() {
    let clock = nodedb_types::OrdinalClock::new();
    let before = clock.next_ordinal();
    let cap = settled_clock_cap(&clock).await;
    let after = clock.next_ordinal();
    assert!(
        before <= cap,
        "a write before the statement is under the cap"
    );
    assert!(after > cap, "a write after the statement is above the cap");
    assert_eq!(
        cap,
        nodedb_types::ms_to_ordinal_upper(nodedb_types::ordinal_to_ms(cap)),
        "the cap is the last ordinal of its millisecond"
    );
}

#[tokio::test]
async fn a_clock_far_ahead_of_the_wall_is_not_waited_out() {
    let clock = nodedb_types::OrdinalClock::new();
    let lead = nodedb_types::wall_now_ns_i64() + 10_000_000_000;
    clock.update_from_remote(lead);
    let started = std::time::Instant::now();
    let cap = settled_clock_cap(&clock).await;
    assert!(started.elapsed() < std::time::Duration::from_secs(1));
    assert_eq!(cap, lead + 1, "a leading clock keeps its fresh ordinal");
}

#[test]
fn every_pin_of_one_statement_shares_its_marker() {
    let cap = StatementCap {
        cap: 10_000_000_000,
        marker: 7,
    };
    let early = cap.pin(3);
    let late = cap.pin(1_000_000);
    assert_eq!(early.marker, 7);
    assert_eq!(late.marker, 7);
    assert_eq!(
        late.ordinal, 10_000_000_000,
        "a future time reads at the cap"
    );
}
