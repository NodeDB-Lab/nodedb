use super::*;

#[test]
fn a_group_with_no_place_starts_from_its_first_entry() {
    let held = [MirrorGroupPosition {
        group_id: 3,
        log_index: 9,
    }];
    assert_eq!(position_of(&held, 3), 9);
    assert_eq!(position_of(&held, 4), 0);
}
