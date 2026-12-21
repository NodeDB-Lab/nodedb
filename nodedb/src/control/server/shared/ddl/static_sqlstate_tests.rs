use super::*;

#[test]
fn a_sqlstate_keeps_its_value() {
    assert_eq!(static_sqlstate("42710"), "42710");
    assert_eq!(static_sqlstate("2BP01"), "2BP01");
}

#[test]
fn one_sqlstate_interns_once() {
    let first = static_sqlstate("42P07");
    let second = static_sqlstate(&String::from("42P07"));
    assert!(std::ptr::eq(first, second));
}

#[test]
fn a_malformed_sqlstate_is_internal() {
    assert_eq!(static_sqlstate("bad"), sqlstate::INTERNAL_ERROR);
    assert_eq!(static_sqlstate("42p01"), sqlstate::INTERNAL_ERROR);
    assert_eq!(static_sqlstate("423010"), sqlstate::INTERNAL_ERROR);
}
