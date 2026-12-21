use super::*;

fn cut(hlc: u64) -> OrderedCut {
    OrderedCut {
        hlc,
        restore_point: 0,
        capture: None,
        mirror: None,
    }
}

#[test]
fn only_a_transaction_after_the_marker_waits() {
    let mut holds = CutHolds::default();
    assert!(!holds.holds(9), "no cut, no hold");
    assert!(holds.receive(cut(100), Some(7)));
    assert!(!holds.holds(7), "epoch 7 came before the marker");
    assert!(!holds.holds(3));
    assert!(holds.holds(8), "epoch 8 came after it");
}

#[test]
fn a_marker_before_any_epoch_holds_every_transaction() {
    let mut holds = CutHolds::default();
    holds.receive(cut(100), None);
    assert!(holds.holds(0));
    assert!(holds.holds(1));
}

/// A second copy of a held cut arrives later and keeps the first copy's
/// place: the transactions between the two copies still wait.
#[test]
fn a_copy_of_a_held_cut_keeps_the_first_place() {
    let mut holds = CutHolds::default();
    assert!(holds.receive(cut(100), Some(7)));
    assert!(
        !holds.receive(cut(100), Some(12)),
        "a copy is not a new cut"
    );
    assert!(holds.holds(9), "epoch 9 came after the first copy");
    assert_eq!(holds.cuts().count(), 1);
}

#[test]
fn an_ended_cut_releases_its_transactions() {
    let mut holds = CutHolds::default();
    holds.receive(cut(100), Some(7));
    holds.receive(cut(200), Some(10));
    assert!(!holds.end(|_| false));
    assert!(holds.end(|ended| ended.hlc == 100));
    assert!(!holds.holds(9), "only the later cut holds, from epoch 11");
    assert!(holds.holds(11));
    assert!(holds.end(|_| true));
    assert!(holds.is_empty());
    assert!(!holds.holds(11));
}
