use super::*;

#[test]
fn a_group_covers_the_partitions_of_its_vshards_in_order() {
    let vshards: HashSet<u32> = [3, 1].into_iter().collect();
    assert_eq!(partitions_of(&vshards), vec![1, 3]);
}

#[test]
fn a_zero_cursor_is_not_carried() {
    assert_eq!(cursor_row(4, CdcOffset::ZERO), None);
    assert_eq!(
        cursor_row(4, CdcOffset::data_event(0, 7, 1)),
        Some((4, 0, 7, CdcOffset::data_event(0, 7, 1).sequence))
    );
}
