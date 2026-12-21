use super::*;

/// Float `=` and `<>` compare exactly, as every other comparison path
/// does. A NaN cell is NULL, so it is neither equal nor unequal.
#[test]
fn float_equality_is_exact() {
    assert_eq!(eval_numeric_f64(1e-20, "eq", 0.0), Some(false));
    assert_eq!(eval_numeric_f64(1e-20, "ne", 0.0), Some(true));
    assert_eq!(eval_numeric_f64(0.5, "eq", 0.5), Some(true));
    assert_eq!(eval_numeric_f64(0.5, "ne", 0.5), Some(false));
    assert_eq!(eval_numeric_f64(f64::NAN, "eq", 1.0), Some(false));
    assert_eq!(eval_numeric_f64(f64::NAN, "ne", 1.0), Some(false));
}
