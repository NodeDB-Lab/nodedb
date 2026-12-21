use super::*;
use crate::control::promql::lexer::tokenize;
use crate::control::promql::parse;

const MIN: i64 = 60_000;

fn reads(q: &str, start: i64, end: i64) -> Vec<SelectorRead> {
    let expr = parse(&tokenize(q).unwrap()).unwrap();
    selector_reads(&expr, start, end, 5 * MIN)
}

#[test]
fn vector_selector_reads_the_lookback_window() {
    let r = reads("up", 100 * MIN, 110 * MIN);
    assert_eq!(r.len(), 1);
    assert_eq!(r[0].min_ts, 95 * MIN);
    assert_eq!(r[0].max_ts, 110 * MIN);
}

#[test]
fn matrix_selector_with_offset_shifts_the_range() {
    let r = reads("rate(x[5m] offset 1m)", 100 * MIN, 110 * MIN);
    assert_eq!(r.len(), 1);
    assert_eq!(r[0].min_ts, 94 * MIN);
    assert_eq!(r[0].max_ts, 109 * MIN);
}

#[test]
fn subquery_widens_the_inner_window() {
    let r = reads("max_over_time(x[10m:1m])", 100 * MIN, 110 * MIN);
    assert_eq!(r.len(), 1);
    assert_eq!(r[0].min_ts, 85 * MIN);
    assert_eq!(r[0].max_ts, 110 * MIN);
}

#[test]
fn subquery_offset_shifts_the_inner_window() {
    let r = reads("max_over_time(x[10m:1m] offset 2m)", 100 * MIN, 110 * MIN);
    assert_eq!(r.len(), 1);
    assert_eq!(r[0].min_ts, 83 * MIN);
    assert_eq!(r[0].max_ts, 108 * MIN);
}

#[test]
fn binary_op_reads_both_sides() {
    let r = reads("a + b", 0, 0);
    assert_eq!(r.len(), 2);
}

#[test]
fn selector_matching_only_empty_values_is_refused() {
    let r = reads(r#"{job=~".*"}"#, 0, 0);
    assert!(matches!(
        r[0].require_selective(),
        Err(PromqlError::UnselectiveSelector)
    ));
    let r = reads(r#"{job="api"}"#, 0, 0);
    assert!(r[0].require_selective().is_ok());
    let r = reads("up", 0, 0);
    assert!(r[0].require_selective().is_ok());
}
