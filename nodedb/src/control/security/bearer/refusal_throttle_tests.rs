use super::*;

#[test]
fn a_peer_past_its_limit_is_counted_once_in_a_summary() {
    let throttle = BearerRefusalThrottle::default();
    for _ in 0..REFUSAL_ROWS_PER_WINDOW {
        assert!(throttle.admit("203.0.113.7:9000"));
    }
    for _ in 0..5 {
        assert!(
            !throttle.admit("203.0.113.7:9001"),
            "the port is not the peer"
        );
    }
    assert!(
        throttle.admit("203.0.113.8:9000"),
        "another peer has its own limit"
    );

    assert_eq!(
        throttle.close_window(),
        vec![RefusalSummary {
            source: "203.0.113.7".to_string(),
            unrecorded: 5,
        }]
    );
    assert!(throttle.close_window().is_empty(), "a window closes once");
    assert!(
        throttle.admit("203.0.113.7:9000"),
        "a new window starts over"
    );
}

#[test]
fn an_ipv6_slash_64_counts_as_one_peer() {
    assert_eq!(
        peer_key("[2001:db8:1:2:aaaa::1]:443"),
        peer_key("[2001:db8:1:2:bbbb::2]:80")
    );
    assert_ne!(
        peer_key("[2001:db8:1:2::1]:443"),
        peer_key("[2001:db8:1:3::1]:443")
    );
}

#[test]
fn many_peers_stay_bounded_and_share_one_count() {
    let throttle = BearerRefusalThrottle::default();
    for i in 0..MAX_TRACKED_PEERS {
        throttle.admit(&format!("peer-{i}"));
    }
    for i in 0..10 {
        assert!(!throttle.admit(&format!("late-{i}")));
    }
    assert_eq!(throttle.lock().refusals.len(), MAX_TRACKED_PEERS);
    assert_eq!(throttle.lock().other_peers, 10);
}

/// Every peer stays under its own limit, and the total limit still stops the rows.
#[test]
fn the_total_row_limit_holds_across_peers() {
    let throttle = BearerRefusalThrottle::default();
    let refusals = MAX_ROWS_PER_WINDOW as usize + 100;
    let rows = (0..refusals)
        .filter(|i| throttle.admit(&format!("peer-{i}")))
        .count();
    assert_eq!(rows, MAX_ROWS_PER_WINDOW as usize);

    let unrecorded: u64 = throttle
        .close_window()
        .iter()
        .map(|summary| summary.unrecorded)
        .sum();
    assert_eq!(unrecorded, 100, "a refusal past the limit stays counted");
}

/// A close writes a bounded number of rows, and the largest counts keep their names.
#[test]
fn summary_rows_stay_bounded_and_the_sum_stays_exact() {
    let throttle = BearerRefusalThrottle::default();
    // The first peer takes its rows and passes its limit by the most.
    for _ in 0..REFUSAL_ROWS_PER_WINDOW + 9 {
        throttle.admit("loud-peer");
    }
    // Spend the total limit, so each later peer's one refusal has no row.
    let spent = MAX_ROWS_PER_WINDOW - REFUSAL_ROWS_PER_WINDOW;
    for i in 0..spent {
        throttle.admit(&format!("filler-{i}"));
    }
    let quiet = MAX_SUMMARY_ROWS_PER_WINDOW * 3;
    for i in 0..quiet {
        assert!(!throttle.admit(&format!("quiet-{i}")));
    }

    let summaries = throttle.close_window();
    assert_eq!(summaries.len(), MAX_SUMMARY_ROWS_PER_WINDOW);
    assert_eq!(summaries[0].source, "loud-peer");
    assert_eq!(summaries[0].unrecorded, 9);
    let last = summaries.last().expect("a summary");
    assert_eq!(last.source, OTHER_PEERS);
    let total: u64 = summaries.iter().map(|summary| summary.unrecorded).sum();
    assert_eq!(total, 9 + quiet as u64, "folding keeps the sum exact");
}

#[test]
fn exactly_the_summary_limit_folds_nothing() {
    let throttle = BearerRefusalThrottle::default();
    for i in 0..MAX_ROWS_PER_WINDOW {
        throttle.admit(&format!("filler-{i}"));
    }
    for i in 0..MAX_SUMMARY_ROWS_PER_WINDOW {
        throttle.admit(&format!("quiet-{i}"));
    }
    let summaries = throttle.close_window();
    assert_eq!(summaries.len(), MAX_SUMMARY_ROWS_PER_WINDOW);
    assert!(
        summaries
            .iter()
            .all(|summary| summary.source != OTHER_PEERS)
    );
}

#[test]
fn a_long_label_is_capped() {
    let key = peer_key(&"x".repeat(MAX_LABEL_CHARS * 4));
    assert_eq!(key.chars().count(), MAX_LABEL_CHARS);
}
