use super::*;

#[test]
fn a_cut_key_round_trips_and_sorts_by_ordinal() {
    let early = cut_key("c", 90).unwrap();
    let late = cut_key("c", 1_000).unwrap();
    assert!(early < late);
    assert_eq!(parse_cut_key(&early), Some(("c", 90)));
    assert!(early.starts_with(&cut_prefix("c")));
    assert!(!early.starts_with(&cut_prefix("cc")));
    assert!(cut_key("c", -1).is_err());
}
