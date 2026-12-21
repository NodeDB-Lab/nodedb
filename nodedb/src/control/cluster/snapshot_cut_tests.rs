use super::*;

#[test]
fn the_cut_is_the_higher_of_started_and_applied() {
    assert_eq!(cut_of(12, 9), 12, "entries in flight raise the cut");
    assert_eq!(
        cut_of(0, 40),
        40,
        "a restored group cuts at its applied index"
    );
    assert_eq!(cut_of(40, 40), 40);
}
