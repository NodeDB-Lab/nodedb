use super::*;

#[test]
fn quantile_handles_empty_nan_and_out_of_bounds_q() {
    assert!(compute_agg(AggOp::Quantile, &[], Some(0.5)).is_nan());
    assert!(compute_agg(AggOp::Quantile, &[1.0, 2.0], Some(f64::NAN)).is_nan());
    assert_eq!(
        compute_agg(AggOp::Quantile, &[1.0, 2.0, 3.0], Some(-0.1)),
        f64::NEG_INFINITY
    );
    assert_eq!(
        compute_agg(AggOp::Quantile, &[1.0, 2.0, 3.0], Some(f64::NEG_INFINITY)),
        f64::NEG_INFINITY
    );
    assert_eq!(
        compute_agg(AggOp::Quantile, &[1.0, 2.0, 3.0], Some(1.5)),
        f64::INFINITY
    );
    assert_eq!(
        compute_agg(AggOp::Quantile, &[1.0, 2.0, 3.0], Some(f64::INFINITY)),
        f64::INFINITY
    );
    assert_eq!(
        compute_agg(AggOp::Quantile, &[f64::INFINITY], Some(0.5)),
        f64::INFINITY
    );
    assert_eq!(
        compute_agg(AggOp::Quantile, &[10.0, 20.0, 30.0], Some(0.5)),
        20.0
    );
    assert_eq!(
        compute_agg(AggOp::Quantile, &[10.0, 20.0, 30.0], Some(1.0)),
        30.0
    );
    assert_eq!(
        compute_agg(AggOp::Quantile, &[1.0, f64::NAN, -f64::NAN, 3.0], Some(0.5)),
        2.0
    );
    assert_eq!(
        compute_agg(AggOp::Quantile, &[1.0, f64::NAN, 3.0], Some(0.5)),
        2.0
    );
    assert_eq!(
        compute_agg(AggOp::Quantile, &[1.0, -f64::NAN, 3.0], Some(0.0)),
        1.0
    );
    assert!(compute_agg(AggOp::Quantile, &[f64::NAN, -f64::NAN], Some(0.5)).is_nan());
}

#[test]
fn topk_and_bottomk_place_nan_last_without_panicking() {
    let mk = |name: &str, v: f64| {
        let mut labels = Labels::new();
        labels.insert("k".into(), name.into());
        InstantSample {
            labels,
            value: v,
            timestamp_ms: 1000,
        }
    };
    let mk_input = || {
        Value::Vector(vec![
            mk("nan1", f64::NAN),
            mk("mid", 5.0),
            mk("hi", 10.0),
            mk("nan2", f64::NAN),
            mk("lo", 1.0),
        ])
    };

    let Value::Vector(top) =
        eval_aggregation(AggOp::Topk, mk_input(), Some(2.0), &Grouping::None, 1000)
            .expect("topk with NaN")
    else {
        panic!("expected vector");
    };
    assert_eq!(
        top.iter().map(|s| s.value).collect::<Vec<_>>(),
        vec![10.0, 5.0]
    );

    let Value::Vector(bot) =
        eval_aggregation(AggOp::Bottomk, mk_input(), Some(2.0), &Grouping::None, 1000)
            .expect("bottomk with NaN")
    else {
        panic!("expected vector");
    };
    assert_eq!(
        bot.iter().map(|s| s.value).collect::<Vec<_>>(),
        vec![1.0, 5.0]
    );
}
