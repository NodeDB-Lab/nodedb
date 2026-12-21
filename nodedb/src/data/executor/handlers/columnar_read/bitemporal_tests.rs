use super::*;
use nodedb_types::value::Value;

fn row(ts_system: i64, value: i64) -> Vec<Value> {
    // [_ts_system, _ts_valid_from, _ts_valid_until, value]
    vec![
        Value::Integer(ts_system),
        Value::Integer(0),
        Value::Integer(i64::MAX),
        Value::Integer(value),
    ]
}

#[test]
fn row_system_time_reads_column() {
    assert_eq!(row_system_time(&row(123, 9), Some(0)), 123);
    // No bitemporal column resolved → sorts first.
    assert_eq!(row_system_time(&row(123, 9), None), i64::MIN);
}

#[test]
fn all_versions_sort_orders_ascending_by_system_time() {
    // A single logical key updated three times: three distinct versions
    // distinguished by `_ts_system`. Under AS OF SYSTEM TIME NULL every
    // version is emitted ordered ascending by system time.
    let mut rows = [row(300, 3), row(100, 1), row(200, 2)];
    let ts_idx = Some(0);
    rows.sort_by_key(|r| row_system_time(r, ts_idx));
    let times: Vec<i64> = rows.iter().map(|r| row_system_time(r, ts_idx)).collect();
    assert_eq!(times, vec![100, 200, 300]);
    // The payload column tracks the version it belongs to.
    let values: Vec<i64> = rows
        .iter()
        .map(|r| match r.get(3) {
            Some(Value::Integer(v)) => *v,
            _ => -1,
        })
        .collect();
    assert_eq!(values, vec![1, 2, 3]);
}

/// Two versions written in one millisecond, one on each side of a
/// pinned cut inside that millisecond: the cut sees the first and hides
/// the second, which a millisecond stamp cannot tell apart.
#[test]
fn a_pinned_cut_splits_two_versions_of_one_millisecond() {
    let ms = 1_700_000_000_000;
    let first = ms * nodedb_types::NANOS_PER_MS + 10;
    let second = ms * nodedb_types::NANOS_PER_MS + 20;
    let cut = nodedb_types::SystemTimeScope::Pinned {
        ordinal: ms * nodedb_types::NANOS_PER_MS + 15,
        cut_marker: 0,
    }
    .as_of_ordinal();
    let visible =
        |ordinal| bitemporal_row_visible(&row(ordinal, 1), Some(0), Some(1), Some(2), cut, None);
    assert!(visible(first), "the version before the cut is visible");
    assert!(!visible(second), "the version after the cut is hidden");
    let whole_ms = nodedb_types::SystemTimeScope::AsOf(ms).as_of_ordinal();
    let visible_at_ms = |ordinal| {
        bitemporal_row_visible(&row(ordinal, 1), Some(0), Some(1), Some(2), whole_ms, None)
    };
    assert!(
        visible_at_ms(first) && visible_at_ms(second),
        "AS OF the millisecond sees both"
    );
}

#[test]
fn all_versions_does_not_apply_system_cutoff() {
    // With no system-time cutoff (Current/AllVersions both pass None to the
    // predicate) every row is visible regardless of `_ts_system`.
    assert!(bitemporal_row_visible(
        &row(999, 1),
        Some(0),
        Some(1),
        Some(2),
        None,
        None
    ));
}
