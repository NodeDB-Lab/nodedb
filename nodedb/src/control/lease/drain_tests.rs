use super::*;
use nodedb_cluster::DescriptorKind;

fn id(name: &str) -> DescriptorId {
    DescriptorId::new(0, 1, DescriptorKind::Collection, name.to_string())
}

fn hlc(wall_ns: u64) -> Hlc {
    Hlc::new(wall_ns, 0)
}

const PROPOSER: u64 = 1;
const DDL: DrainOwner = DrainOwner::Ddl;

fn materializer(clone_collection: &str) -> DrainOwner {
    DrainOwner::CloneMaterialize {
        clone_database: 1025,
        tenant_id: 1,
        clone_collection: clone_collection.to_string(),
    }
}

#[test]
fn install_then_is_draining_true_for_versions_in_range() {
    let tracker = DescriptorDrainTracker::new();
    let d = id("orders");
    tracker.install_start(d.clone(), DDL, 5, hlc(1_000_000), PROPOSER);
    // Versions 1..=5 are inside the drain range; version 6 is
    // outside.
    assert!(tracker.is_draining(&d, 1));
    assert!(tracker.is_draining(&d, 3));
    assert!(tracker.is_draining(&d, 5));
    assert!(!tracker.is_draining(&d, 6));
    assert!(!tracker.is_draining(&d, 100));
}

#[test]
fn install_end_clears_entry() {
    let tracker = DescriptorDrainTracker::new();
    let d = id("orders");
    tracker.install_start(d.clone(), DDL, 5, hlc(1_000_000), PROPOSER);
    assert!(tracker.is_draining(&d, 5));

    tracker.install_end(&d, &DDL);
    assert!(!tracker.is_draining(&d, 5));
    assert_eq!(tracker.total_count(), 0);
}

/// A node never judges another node's drain deadline by its own wall
/// clock, so cross-node clock skew cannot end a drain. An entry whose
/// `expires_at` is far in the local past stays active. Only an explicit
/// `install_end` clears it.
#[test]
fn is_draining_stays_active_past_local_wall_clock_expiry() {
    let tracker = DescriptorDrainTracker::new();
    let d = id("stale-clock");
    // expires_at is stamped far in the past relative to any
    // wall clock a checking node can plausibly read.
    tracker.install_start(d.clone(), DDL, 5, hlc(1_000), PROPOSER);
    assert!(tracker.is_draining(&d, 1));
    assert!(tracker.is_draining(&d, 5));
    assert!(!tracker.is_draining(&d, 6));

    // Only an explicit end clears it.
    tracker.install_end(&d, &DDL);
    assert!(!tracker.is_draining(&d, 1));
}

#[test]
fn multiple_descriptors_are_independent() {
    let tracker = DescriptorDrainTracker::new();
    let a = id("a");
    let b = id("b");
    tracker.install_start(a.clone(), DDL, 1, hlc(1_000_000), PROPOSER);
    tracker.install_start(b.clone(), DDL, 10, hlc(1_000_000), PROPOSER);

    assert!(tracker.is_draining(&a, 1));
    assert!(!tracker.is_draining(&a, 2));
    assert!(tracker.is_draining(&b, 5));
    assert!(tracker.is_draining(&b, 10));
    assert!(!tracker.is_draining(&b, 11));
}

#[test]
fn install_start_overwrites_prior_entry() {
    let tracker = DescriptorDrainTracker::new();
    let d = id("orders");
    tracker.install_start(d.clone(), DDL, 5, hlc(1_000_000), PROPOSER);
    // Start again with a higher up_to_version — the new
    // entry extends the drain range.
    tracker.install_start(d.clone(), DDL, 10, hlc(2_000_000), PROPOSER);

    assert!(tracker.is_draining(&d, 10));
    assert_eq!(tracker.total_count(), 1);
    let snap = tracker.snapshot();
    assert_eq!(snap[0].2.up_to_version, 10);
    assert_eq!(snap[0].2.expires_at.wall_ns, 2_000_000);
}

/// `count_active` does not filter by wall-clock expiry, so it equals
/// `total_count` for any installed set, however far in the past
/// `expires_at` is.
#[test]
fn count_active_matches_total_count_regardless_of_expiry() {
    let tracker = DescriptorDrainTracker::new();
    let a = id("live");
    let b = id("expired-by-wall-clock");
    tracker.install_start(a, DDL, 1, hlc(10_000_000), PROPOSER);
    tracker.install_start(b, DDL, 1, hlc(100), PROPOSER);

    assert_eq!(tracker.total_count(), 2);
    assert_eq!(tracker.count_active(), 2);

    tracker.install_end(&id("live"), &DDL);
    assert_eq!(tracker.count_active(), 1);
    assert_eq!(tracker.count_active(), tracker.total_count());
}

#[test]
fn proposed_by_names_only_that_nodes_drains() {
    let tracker = DescriptorDrainTracker::new();
    tracker.install_start(id("a"), DDL, 1, hlc(1), 7);
    tracker.install_start(id("b"), DDL, 1, hlc(1), 8);
    tracker.install_start(id("c"), DDL, 1, hlc(1), 7);

    let mut mine = tracker.proposed_by(7);
    mine.sort_by(|x, y| format!("{x:?}").cmp(&format!("{y:?}")));
    assert_eq!(mine, vec![(id("a"), DDL), (id("c"), DDL)]);
    assert!(tracker.proposed_by(9).is_empty());
}

/// Ending one owner's drain leaves the descriptor drained while another
/// owner's drain remains.
#[test]
fn descriptor_stays_drained_while_any_owner_remains() {
    let tracker = DescriptorDrainTracker::new();
    let d = id("orders");
    tracker.install_start(d.clone(), materializer("a"), u64::MAX, hlc(1), PROPOSER);
    tracker.install_start(d.clone(), DDL, 3, hlc(1), PROPOSER);
    tracker.install_start(d.clone(), materializer("b"), u64::MAX, hlc(1), PROPOSER);
    assert_eq!(tracker.total_count(), 3);

    assert_eq!(
        tracker.draining_owners(&d, 4),
        vec![materializer("a"), materializer("b")],
        "the DDL's version-bounded drain does not cover version 4"
    );
    tracker.install_end(&d, &DDL);
    assert!(
        tracker.is_draining(&d, 4),
        "the DDL's end leaves both holders"
    );
    tracker.install_end(&d, &materializer("a"));
    assert!(tracker.is_draining(&d, 4), "one holder is left");
    tracker.install_end(&d, &materializer("a"));
    assert!(tracker.is_draining(&d, 4), "a repeated end is a no-op");
    tracker.install_end(&d, &materializer("b"));
    assert!(!tracker.is_draining(&d, 4));
    assert_eq!(tracker.total_count(), 0);
}
