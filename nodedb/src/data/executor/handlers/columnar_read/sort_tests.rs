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

/// A computed key can hold a duration or an array. Neither orders by its
/// text: ten hours follow two, and `[10, 1]` follows `[2, 1]`.
#[test]
fn durations_and_arrays_order_by_value() {
    let hours = |h: i64| Value::Duration(nodedb_types::NdbDuration::from_micros(h * 3_600_000_000));
    assert_eq!(compare_values(&hours(2), &hours(10)), Ordering::Less);
    let array = |n: i64| Value::Array(vec![Value::Integer(n), Value::Integer(1)]);
    assert_eq!(compare_values(&array(2), &array(10)), Ordering::Less);
    assert_eq!(compare_values(&array(-1), &array(-2)), Ordering::Greater);
}
