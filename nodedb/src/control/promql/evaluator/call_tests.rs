use super::*;
use crate::control::promql::ast::Duration;

fn sample_vec(values: &[f64]) -> Expr {
    let _ = values;
    Expr::VectorSelector {
        name: Some("m".to_string()),
        matchers: vec![],
        offset: None,
    }
}

fn ctx_with(values: &[f64]) -> EvalContext {
    let mut labels = Labels::new();
    labels.insert("__name__".to_string(), "m".to_string());
    let series = values
        .iter()
        .enumerate()
        .map(|(i, &v)| {
            let mut l = labels.clone();
            l.insert("i".to_string(), i.to_string());
            Series {
                labels: l,
                samples: vec![Sample {
                    timestamp_ms: 1000,
                    value: v,
                }],
            }
        })
        .collect::<Vec<_>>();
    EvalContext {
        series: series.into(),
        timestamp_ms: 1000,
        ..Default::default()
    }
}

#[test]
fn clamp_handles_inverted_and_nan_bounds_without_panicking() {
    let ctx = ctx_with(&[-5.0, 5.0, 15.0]);
    let inverted = eval_clamp(
        &ctx,
        &[sample_vec(&[]), Expr::Scalar(10.0), Expr::Scalar(0.0)],
    )
    .expect("min > max must not panic");
    assert!(matches!(inverted, Value::Vector(v) if v.is_empty()));

    for (lo, hi) in [(f64::NAN, 10.0), (0.0, f64::NAN), (f64::NAN, f64::NAN)] {
        let res = eval_clamp(&ctx, &[sample_vec(&[]), Expr::Scalar(lo), Expr::Scalar(hi)])
            .expect("NaN bound must not panic");
        let Value::Vector(samples) = res else {
            panic!("expected vector");
        };
        assert!(samples.iter().all(|s| s.value.is_nan()));
    }

    let normal = eval_clamp(
        &ctx,
        &[sample_vec(&[]), Expr::Scalar(0.0), Expr::Scalar(10.0)],
    )
    .expect("normal clamp");
    let Value::Vector(samples) = normal else {
        panic!("expected vector");
    };
    let vals: Vec<f64> = samples.iter().map(|s| s.value).collect();
    assert_eq!(vals, vec![0.0, 5.0, 10.0]);

    let matrix_err = eval_clamp(
        &ctx,
        &[
            Expr::MatrixSelector {
                selector: Box::new(sample_vec(&[])),
                range: Duration(5000),
            },
            Expr::Scalar(10.0),
            Expr::Scalar(0.0),
        ],
    );
    assert!(matches!(matrix_err, Err(PromqlError::TypeError { .. })));
}

#[test]
fn histogram_quantile_skips_nan_le_bucket_without_panicking() {
    let mk_bucket = |le: &str, count: f64| {
        let mut labels = Labels::new();
        labels.insert("__name__".into(), "req_bucket".into());
        labels.insert("le".into(), le.into());
        Series {
            labels,
            samples: vec![Sample {
                timestamp_ms: 1000,
                value: count,
            }],
        }
    };
    let ctx = EvalContext {
        series: vec![
            mk_bucket("NaN", 5.0),
            mk_bucket("1.0", 5.0),
            mk_bucket("2.0", 10.0),
            mk_bucket("+Inf", 10.0),
        ]
        .into(),
        timestamp_ms: 1000,
        ..Default::default()
    };
    let selector = Expr::VectorSelector {
        name: Some("req_bucket".into()),
        matchers: vec![],
        offset: None,
    };
    let Value::Vector(out) =
        eval_histogram_quantile(&ctx, &[Expr::Scalar(0.5), selector]).expect("histogram_quantile")
    else {
        panic!("expected vector");
    };
    assert_eq!(out.len(), 1);
    assert!((out[0].value - 1.0).abs() < 1e-9, "got {}", out[0].value);
}

#[test]
fn histogram_quantile_handles_out_of_range_phi_and_nan_counts() {
    let buckets = &[(1.0, 5.0), (2.0, 10.0), (f64::INFINITY, 10.0)];
    assert_eq!(
        histogram_quantile_from_buckets(-0.1, buckets),
        f64::NEG_INFINITY
    );
    assert_eq!(histogram_quantile_from_buckets(1.1, buckets), f64::INFINITY);
    assert!(histogram_quantile_from_buckets(f64::NAN, buckets).is_nan());

    let nan_total = &[(1.0, 5.0), (f64::INFINITY, f64::NAN)];
    assert!(histogram_quantile_from_buckets(0.5, nan_total).is_nan());

    let nan_mid = &[(1.0, f64::NAN), (f64::INFINITY, 10.0)];
    assert!(histogram_quantile_from_buckets(0.5, nan_mid).is_nan());

    let neg_total = &[(1.0, -5.0), (f64::INFINITY, -5.0)];
    assert!(histogram_quantile_from_buckets(0.5, neg_total).is_nan());
}

#[test]
fn histogram_quantile_top_inf_bucket_returns_second_highest_bound() {
    // Prometheus spec: rank landing in +Inf bucket returns the upper bound of
    // the second-highest bucket (here 1.0), not +Inf.
    let buckets = &[(1.0, 5.0), (f64::INFINITY, 10.0)];
    assert_eq!(histogram_quantile_from_buckets(0.9, buckets), 1.0);
    assert_eq!(histogram_quantile_from_buckets(1.0, buckets), 1.0);

    // Fewer than 2 buckets or missing +Inf top bucket returns NaN.
    assert!(histogram_quantile_from_buckets(0.5, &[(f64::INFINITY, 10.0)]).is_nan());
    assert!(histogram_quantile_from_buckets(0.5, &[(1.0, 5.0), (2.0, 10.0)]).is_nan());

    // Lowest bucket with le <= 0 returns le directly.
    let neg_buckets = &[(-5.0, 5.0), (f64::INFINITY, 10.0)];
    assert_eq!(histogram_quantile_from_buckets(0.25, neg_buckets), -5.0);
}
