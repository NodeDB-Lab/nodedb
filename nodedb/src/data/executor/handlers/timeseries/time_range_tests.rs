use super::*;
use nodedb_types::{InstantKind, Value};

const UNBOUNDED: (i64, i64) = (i64::MIN, i64::MAX);
const MILLIS: TimeKind = TimeKind::Millis;
const NAIVE: TimeKind = TimeKind::Instant(InstantKind::Naive);

fn filter(field: &str, op: FilterOp, value: Value) -> ScanFilter {
    ScanFilter {
        field: field.into(),
        op,
        value,
        clauses: Vec::new(),
        expr: None,
    }
}

#[test]
fn no_declared_time_key_leaves_the_range_alone() {
    let filters = vec![filter("ts", FilterOp::Gt, Value::Integer(100))];
    assert_eq!(narrow_time_range(UNBOUNDED, &filters, None), UNBOUNDED);
}

#[test]
fn bounds_on_the_declared_key_narrow_both_ends() {
    let filters = vec![
        filter("captured_at", FilterOp::Gte, Value::Integer(100)),
        filter("captured_at", FilterOp::Lt, Value::Integer(900)),
    ];
    assert_eq!(
        narrow_time_range(UNBOUNDED, &filters, Some(("captured_at", MILLIS))),
        (100, 899),
        "`< 900` keeps 899 and no later millisecond"
    );
}

/// A strict bound on a whole millisecond keeps an aligned upper edge
/// aligned: `ts < 3600000` ends the inclusive range at 3599999.
#[test]
fn strict_bounds_on_whole_milliseconds_are_exact() {
    let filters = vec![
        filter("ts", FilterOp::Gt, Value::Integer(0)),
        filter("ts", FilterOp::Lt, Value::Integer(3_600_000)),
    ];
    assert_eq!(
        narrow_time_range(UNBOUNDED, &filters, Some(("ts", MILLIS))),
        (1, 3_599_999)
    );
    let inclusive = vec![
        filter("ts", FilterOp::Gte, Value::Integer(0)),
        filter("ts", FilterOp::Lte, Value::Integer(3_600_000)),
    ];
    assert_eq!(
        narrow_time_range(UNBOUNDED, &inclusive, Some(("ts", MILLIS))),
        (0, 3_600_000)
    );
}

/// A literal with a sub-millisecond part narrows to its millisecond and
/// no further: `< 1000.5` still keeps the row at 1000.
#[test]
fn strict_bounds_on_fractional_literals_stay_permissive() {
    let filters = vec![filter("ts", FilterOp::Lt, Value::Float(1_000.5))];
    assert_eq!(
        narrow_time_range(UNBOUNDED, &filters, Some(("ts", MILLIS))),
        (i64::MIN, 1_000)
    );
    let at = nodedb_types::NdbDateTime::from_micros(1_583_402_400_000_500);
    let filters = vec![filter(
        "captured_at",
        FilterOp::Lt,
        Value::NaiveDateTime(at),
    )];
    assert_eq!(
        narrow_time_range(UNBOUNDED, &filters, Some(("captured_at", NAIVE))),
        (i64::MIN, 1_583_402_400_000)
    );
}

/// A declared instant key lowers a typed instant, and text that spells
/// one, to stored milliseconds.
#[test]
fn an_instant_key_lowers_instant_literals() {
    let at = nodedb_types::NdbDateTime::from_micros(1_583_402_400_000_000);
    let filters = vec![
        filter("captured_at", FilterOp::Gte, Value::NaiveDateTime(at)),
        filter(
            "captured_at",
            FilterOp::Lt,
            Value::String("2020-03-05 11:00:00".into()),
        ),
    ];
    assert_eq!(
        narrow_time_range(UNBOUNDED, &filters, Some(("captured_at", NAIVE))),
        (1_583_402_400_000, 1_583_405_999_999)
    );
}

/// A bare integer against an instant key carries no unit, so it narrows
/// nothing; the per-row predicate still decides.
#[test]
fn an_integer_against_an_instant_key_narrows_nothing() {
    let filters = vec![filter("captured_at", FilterOp::Gt, Value::Integer(100))];
    assert_eq!(
        narrow_time_range(UNBOUNDED, &filters, Some(("captured_at", NAIVE))),
        UNBOUNDED
    );
}

#[test]
fn predicates_on_other_columns_are_ignored() {
    // A column literally named `timestamp` that is not the time key must
    // not prune anything — its values are unrelated to partition time.
    let filters = vec![
        filter("timestamp", FilterOp::Gt, Value::Integer(500)),
        filter("value", FilterOp::Lt, Value::Float(1.0)),
    ];
    assert_eq!(
        narrow_time_range(UNBOUNDED, &filters, Some(("captured_at", MILLIS))),
        UNBOUNDED
    );
}

#[test]
fn equality_pins_both_ends() {
    let filters = vec![filter("ts", FilterOp::Eq, Value::Integer(4_200))];
    assert_eq!(
        narrow_time_range(UNBOUNDED, &filters, Some(("ts", MILLIS))),
        (4_200, 4_200)
    );
}

#[test]
fn a_plan_supplied_range_is_never_widened() {
    let filters = vec![
        filter("ts", FilterOp::Gte, Value::Integer(0)),
        filter("ts", FilterOp::Lte, Value::Integer(10_000)),
    ];
    assert_eq!(
        narrow_time_range((100, 900), &filters, Some(("ts", MILLIS))),
        (100, 900)
    );
}

#[test]
fn case_differences_in_the_predicate_still_match_the_key() {
    let filters = vec![filter("TS", FilterOp::Gt, Value::Integer(7))];
    assert_eq!(
        narrow_time_range(UNBOUNDED, &filters, Some(("ts", MILLIS))),
        (8, i64::MAX)
    );
}
