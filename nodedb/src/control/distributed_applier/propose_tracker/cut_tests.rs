use super::*;

#[test]
fn indexes_only_rise_and_stay_per_group() {
    let mut cuts = GroupCuts::default();
    cuts.note_started(1, 9);
    cuts.note_started(1, 4);
    cuts.cover_through(1, 12);
    cuts.cover_through(1, 7);
    assert_eq!(cuts.started_through(1), 9);
    assert_eq!(cuts.covered_through(1), 12);
    assert_eq!(cuts.started_through(2), 0);
    assert_eq!(cuts.covered_through(2), 0);
}
