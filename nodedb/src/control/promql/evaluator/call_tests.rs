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
