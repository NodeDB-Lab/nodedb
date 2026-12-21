use super::*;
use std::cmp::Ordering;

#[test]
fn numbers_compare_exactly_across_types() {
    let above = Value::Integer(9_007_199_254_740_993);
    let float = Value::Float(9_007_199_254_740_992.0);
    assert_eq!(compare_values(&above, &float), Ordering::Greater);
    assert_eq!(compare_values(&float, &above), Ordering::Less);
    let u_max = Value::from_u64(u64::MAX);
    assert_eq!(
        compare_values(&u_max, &Value::Integer(i64::MAX)),
        Ordering::Greater
    );
    assert_eq!(
        compare_values(&Value::from_u64(u64::MAX - 1), &u_max),
        Ordering::Less
    );
    assert_eq!(
        compare_values(&Value::Integer(2), &Value::Float(2.5)),
        Ordering::Less
    );
}
