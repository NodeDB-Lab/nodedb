use std::time::Duration;

use super::*;

#[test]
fn a_share_survives_the_wire() {
    let sampled_at = Instant::now();
    let mut totals = TenantTotals::new();
    totals.insert((DatabaseId::new(1024), TenantId::new(2)), 300);
    totals.insert((DatabaseId::new(0), TenantId::new(1)), 40);
    let mut groups = BTreeMap::new();
    groups.insert(1, GroupTotals { term: 5, totals });
    groups.insert(2, GroupTotals::default());
    let share = StorageShare {
        groups,
        led_vshards: vec![0, 1, 2],
        sampled_at,
    };

    let answered_at = sampled_at + Duration::from_millis(700);
    let wire = share_to_wire(3, Some(&share), answered_at);
    assert_eq!(wire.node_id, 3);
    let sample = wire.sample.expect("a sample");
    assert_eq!(sample.sample_age_ms, 700);

    let received_at = answered_at + Duration::from_millis(5);
    let back = share_from_wire(sample, received_at);
    assert_eq!(back.groups, share.groups);
    assert!(back.led_vshards.is_empty());
    assert_eq!(back.sampled_at, received_at - Duration::from_millis(700));
}

#[test]
fn no_share_answers_no_sample() {
    assert!(share_to_wire(4, None, Instant::now()).sample.is_none());
}
