use super::*;

const MINUTE: i64 = 60_000;

fn dec(text: &str) -> Decimal {
    Decimal::from_str_exact(text).expect("decimal")
}

/// A result with one decimal aggregate and real buckets at `buckets`.
fn decimal_result(buckets: &[(i64, &str)]) -> GroupedAggResult {
    let mut result = GroupedAggResult::new(1);
    for (ts, value) in buckets {
        let mut a = AggAccum::default();
        a.feed_decimal(dec(value));
        result.groups.insert(bucket_key(*ts, &[]), vec![a]);
    }
    result
}

fn avg_at(result: &GroupedAggResult, ts: i64) -> Value {
    result.groups[&bucket_key(ts, &[])][0]
        .avg_value()
        .expect("avg")
}

fn fill(result: GroupedAggResult, strategy: &str, kind: TsGroupKeyKind) -> GroupedAggResult {
    let aggregates = [("avg".to_string(), "price".to_string())];
    apply_gap_fill_to_grouped(
        result,
        (0, 3 * MINUTE),
        MINUTE,
        strategy,
        &aggregates,
        &[kind],
    )
    .expect("gap fill")
}

/// A literal fill of a numeric AVG is the literal's exact numeric.
#[test]
fn literal_fill_of_a_decimal_avg_is_a_decimal() {
    let filled = fill(
        decimal_result(&[(0, "1.25")]),
        "0.1",
        TsGroupKeyKind::Decimal,
    );
    let Value::Decimal(d) = avg_at(&filled, MINUTE) else {
        panic!("a literal fill of a numeric AVG is a Decimal");
    };
    assert_eq!(d.normalize(), dec("0.1"));
    // An untyped column follows its real buckets.
    let filled = fill(decimal_result(&[(0, "1.25")]), "2", TsGroupKeyKind::Text);
    assert!(matches!(avg_at(&filled, MINUTE), Value::Decimal(_)));
    // A float column fills a float.
    let filled = fill(decimal_result(&[]), "2", TsGroupKeyKind::Float);
    assert_eq!(avg_at(&filled, MINUTE), Value::Float(2.0));
}

/// LOCF and interpolation between decimal buckets stay decimal.
#[test]
fn prev_and_linear_fills_keep_the_decimal_type() {
    let filled = fill(
        decimal_result(&[(0, "1.0"), (2 * MINUTE, "2.0")]),
        "linear",
        TsGroupKeyKind::Decimal,
    );
    let Value::Decimal(mid) = avg_at(&filled, MINUTE) else {
        panic!("an interpolated numeric AVG is a Decimal");
    };
    assert_eq!(mid.normalize(), dec("1.5"));
    let filled = fill(
        decimal_result(&[(0, "1.0")]),
        "prev",
        TsGroupKeyKind::Decimal,
    );
    let Value::Decimal(carried) = avg_at(&filled, 2 * MINUTE) else {
        panic!("a carried numeric AVG is a Decimal");
    };
    assert_eq!(carried.normalize(), dec("1"));
}

/// A real bucket whose AVG fails fails the fill.
#[test]
fn a_failed_bucket_avg_fails_the_fill() {
    let mut result = GroupedAggResult::new(1);
    let mut overflowed = AggAccum::default();
    overflowed.feed_decimal(Decimal::MAX);
    overflowed.feed_decimal(Decimal::MAX);
    result.groups.insert(bucket_key(0, &[]), vec![overflowed]);
    let aggregates = [("avg".to_string(), "price".to_string())];
    let filled = apply_gap_fill_to_grouped(
        result,
        (0, 2 * MINUTE),
        MINUTE,
        "prev",
        &aggregates,
        &[TsGroupKeyKind::Decimal],
    );
    assert!(matches!(filled, Err(EvalError::NumericOverflow { .. })));
}
