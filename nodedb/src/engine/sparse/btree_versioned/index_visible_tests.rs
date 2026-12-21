use super::*;

#[test]
fn upper_bound_admits_prefix_values_below_upper() {
    // "a" < "a!" but "p:a:…" sorts above "p:a!". The bound admits it. A
    // caller filters the parsed value against `upper` exactly.
    let bound = upper_value_bound("p:", "a!");
    assert!("p:a:00000001\u{0}00000000000000000001" < bound.as_str());
    assert!("p:b:00000001" >= bound.as_str());
}

#[test]
fn upper_bound_is_plain_when_no_prefix_sorts_higher() {
    assert_eq!(upper_value_bound("p:", "b"), "p:b");
    assert!("p:a:00000001" < upper_value_bound("p:", "b").as_str());
}

#[test]
fn value_splits_from_the_right() {
    let (value, doc) = split_value_doc("c", "a:b:0000000a", "k").unwrap();
    assert_eq!(value, "a:b");
    assert_eq!(doc, "0000000a");
    assert!(split_value_doc("c", "short", "k").is_err());
}
