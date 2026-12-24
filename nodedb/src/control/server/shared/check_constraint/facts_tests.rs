// SPDX-License-Identifier: BUSL-1.1

use super::*;

/// Wrong value: `[1, 1, NULL, NULL]`. Mutation that turns it red: push without
/// the `seen` test. A dropped `NULL` is red too: `NOT IN` then passes a row
/// whose result is unknown, for the wrong reason.
#[test]
fn a_value_and_null_are_each_kept_once() {
    let mut values = DistinctValues::new("known");
    for value in [
        Value::Integer(1),
        Value::Null,
        Value::Integer(1),
        Value::Null,
        Value::String("1".into()),
    ] {
        values.add(value).expect("scalar");
    }
    assert_eq!(
        values.values,
        vec![Value::Integer(1), Value::Null, Value::String("1".into())]
    );
}

#[test]
fn an_array_value_is_refused() {
    let refused = DistinctValues::new("known").add(Value::Array(vec![Value::Integer(1)]));
    assert!(
        matches!(
            &refused,
            Err(crate::Error::DataPlane(ErrorCode::Unsupported { detail }))
                if detail.contains("known")
        ),
        "{refused:?}"
    );
}

/// Wrong value: `Ok`, a write plan with no size bound. Mutation that turns it
/// red: drop the byte count. Repeated values count once.
#[test]
fn values_past_the_bound_are_refused() {
    let mut values = DistinctValues::new("known");
    let half = MAX_CHECK_VALUES_BYTES / 2;
    let text = |fill: &str| Value::String(fill.repeat(half));
    values.add(text("a")).expect("the first half fits");
    values.add(text("a")).expect("a repeat takes no room");
    let refused = values.add(text("b"));
    assert!(
        matches!(
            &refused,
            Err(crate::Error::DataPlane(
                ErrorCode::ProgramLimitExceeded { .. }
            ))
        ),
        "{refused:?}"
    );
}
