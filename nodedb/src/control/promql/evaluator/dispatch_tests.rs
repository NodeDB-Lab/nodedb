use super::*;

#[test]
fn subquery_rejects_timestamp_underflow_and_exceeded_steps() {
    let inner = Expr::VectorSelector {
        name: Some("up".to_string()),
        matchers: vec![],
        offset: None,
    };
    let base = EvalContext {
        timestamp_ms: i64::MIN,
        ..Default::default()
    };
    let offset_err = eval_subquery(&base, &inner, Duration(1000), None, Some(Duration(1)))
        .expect_err("offset underflow must error");
    assert!(matches!(offset_err, PromqlError::BadParameter { .. }));

    let range_ctx = EvalContext {
        timestamp_ms: i64::MIN + 500,
        ..Default::default()
    };
    let range_err = eval_subquery(&range_ctx, &inner, Duration(1000), None, None)
        .expect_err("window underflow must error");
    assert!(matches!(range_err, PromqlError::BadParameter { .. }));

    // Window starting at i64::MIN aligns without div_euclid*step_ms overflow.
    let min_aligned_ctx = EvalContext {
        timestamp_ms: i64::MIN + 10_000,
        max_points_per_series: 10,
        ..Default::default()
    };
    let res = eval_subquery(
        &min_aligned_ctx,
        &inner,
        Duration(10_000),
        Some(Duration(60_000)),
        None,
    )
    .expect("i64::MIN window alignment must not overflow");
    assert!(matches!(res, Value::Matrix(_)));

    // Step count past max_points_per_series is rejected before looping.
    let cap_ctx = EvalContext {
        timestamp_ms: 100_000,
        max_points_per_series: 5,
        ..Default::default()
    };
    let cap_err = eval_subquery(
        &cap_ctx,
        &inner,
        Duration(10_000),
        Some(Duration(1_000)),
        None,
    )
    .expect_err("step count > max_points_per_series must error");
    assert!(matches!(cap_err, PromqlError::TooManyPoints { limit: 5 }));

    // Exact limit succeeds, and i64::MAX upper bound stops via checked_add.
    let max_ctx = EvalContext {
        timestamp_ms: i64::MAX,
        max_points_per_series: 2,
        ..Default::default()
    };
    let max_res = eval_subquery(
        &max_ctx,
        &inner,
        Duration(1_000),
        Some(Duration(1_000)),
        None,
    )
    .expect("i64::MAX step loop must terminate cleanly");
    assert!(matches!(max_res, Value::Matrix(_)));
}
