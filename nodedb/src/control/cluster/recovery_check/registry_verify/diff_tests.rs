use super::*;

fn s(k: &str, v: &str) -> (String, String) {
    (k.to_string(), v.to_string())
}

#[test]
fn clean_match() {
    let expected = vec![s("a", "1"), s("b", "2")];
    let actual = vec![s("a", "1"), s("b", "2")];
    let d = diff_sorted(&expected, &actual, |a, b| a == b);
    assert!(d.is_clean());
    assert_eq!(d.total(), 0);
}

#[test]
fn only_in_expected() {
    let expected = vec![s("a", "1"), s("b", "2"), s("c", "3")];
    let actual = vec![s("a", "1")];
    let d = diff_sorted(&expected, &actual, |a, b| a == b);
    assert_eq!(d.only_in_expected.len(), 2);
    assert_eq!(d.only_in_actual.len(), 0);
}

#[test]
fn only_in_actual() {
    let expected = vec![s("a", "1")];
    let actual = vec![s("a", "1"), s("b", "2")];
    let d = diff_sorted(&expected, &actual, |a, b| a == b);
    assert_eq!(d.only_in_actual.len(), 1);
    assert_eq!(d.only_in_actual[0].0, "b");
}

#[test]
fn value_mismatch() {
    let expected = vec![s("a", "1"), s("b", "2")];
    let actual = vec![s("a", "1"), s("b", "99")];
    let d = diff_sorted(&expected, &actual, |a, b| a == b);
    assert_eq!(d.mismatched.len(), 1);
    assert_eq!(d.mismatched[0].0, "b");
}

#[test]
fn interleaved_divergence() {
    let expected = vec![s("a", "1"), s("c", "3"), s("e", "5")];
    let actual = vec![s("b", "2"), s("c", "3"), s("d", "4")];
    let d = diff_sorted(&expected, &actual, |a, b| a == b);
    assert_eq!(d.only_in_expected.len(), 2);
    assert_eq!(d.only_in_actual.len(), 2);
    assert!(d.mismatched.is_empty());
}
