use super::*;
use crate::control::promql::lexer::tokenize;

fn p(input: &str) -> Expr {
    let tokens = tokenize(input).unwrap();
    parse(&tokens).unwrap()
}

#[test]
fn scalar_literal() {
    assert!(matches!(p("42"), Expr::Scalar(v) if (v - 42.0).abs() < f64::EPSILON));
}

#[test]
fn bare_metric() {
    assert!(matches!(p("up"), Expr::VectorSelector { name: Some(n), .. } if n == "up"));
}

#[test]
fn metric_with_matchers() {
    let expr = p(r#"http_requests{method="GET", code=~"2.."}"#);
    if let Expr::VectorSelector { name, matchers, .. } = expr {
        assert_eq!(name, Some("http_requests".into()));
        assert_eq!(matchers.len(), 2);
    } else {
        panic!("expected VectorSelector");
    }
}

#[test]
fn range_selector() {
    let expr = p("requests[5m]");
    assert!(matches!(expr, Expr::MatrixSelector { range, .. } if range.ms() == 300_000));
}

#[test]
fn rate_function() {
    if let Expr::Call { func, args } = p("rate(requests[5m])") {
        assert_eq!(func, "rate");
        assert_eq!(args.len(), 1);
        assert!(matches!(&args[0], Expr::MatrixSelector { .. }));
    } else {
        panic!("expected Call");
    }
}

#[test]
fn binary_precedence() {
    if let Expr::BinaryOp { op, rhs, .. } = p("a + b * c") {
        assert_eq!(op, BinOp::Add);
        assert!(matches!(*rhs, Expr::BinaryOp { op: BinOp::Mul, .. }));
    } else {
        panic!("expected BinaryOp");
    }
}

#[test]
fn aggregation_by() {
    if let Expr::Aggregate { op, grouping, .. } = p("sum by (job) (rate(requests[5m]))") {
        assert_eq!(op, AggOp::Sum);
        assert_eq!(grouping, Grouping::By(vec!["job".into()]));
    } else {
        panic!("expected Aggregate");
    }
}

#[test]
fn topk_with_param() {
    if let Expr::Aggregate { op, param, .. } = p("topk(5, requests)") {
        assert_eq!(op, AggOp::Topk);
        assert!(param.is_some());
    } else {
        panic!("expected Aggregate");
    }
}

#[test]
fn nested_functions() {
    if let Expr::Call { func, args } = p("histogram_quantile(0.99, rate(http_duration_bucket[5m]))")
    {
        assert_eq!(func, "histogram_quantile");
        assert_eq!(args.len(), 2);
    } else {
        panic!("expected Call");
    }
}

#[test]
fn unary_negate() {
    assert!(matches!(p("-up"), Expr::Negate(_)));
}

#[test]
fn offset_modifier() {
    if let Expr::VectorSelector { offset, .. } = p("up offset 5m") {
        assert_eq!(offset, Some(Duration(300_000)));
    } else {
        panic!("expected VectorSelector");
    }
}

#[test]
fn offset_on_range_selector_reaches_the_inner_selector() {
    let Expr::MatrixSelector { selector, .. } = p("up[5m] offset 1m") else {
        panic!("expected MatrixSelector");
    };
    let Expr::VectorSelector { offset, .. } = *selector else {
        panic!("expected VectorSelector inside the range");
    };
    assert_eq!(offset, Some(Duration(60_000)));
}

#[test]
fn subquery_with_step() {
    let Expr::Subquery {
        expr,
        range,
        step,
        offset,
    } = p("max_over_time(rate(x[5m])[30m:1m])").call_arg0().clone()
    else {
        panic!("expected Subquery");
    };
    assert!(matches!(*expr, Expr::Call { .. }));
    assert_eq!(range, Duration(1_800_000));
    assert_eq!(step, Some(Duration(60_000)));
    assert_eq!(offset, None);
}

#[test]
fn subquery_with_default_step() {
    let Expr::Subquery { range, step, .. } = p("up[5m:]") else {
        panic!("expected Subquery");
    };
    assert_eq!(range, Duration(300_000));
    assert_eq!(step, None);
}

#[test]
fn subquery_of_a_selector_with_step_is_a_subquery() {
    assert!(matches!(p("up[10m:1m]"), Expr::Subquery { .. }));
}

#[test]
fn offset_after_a_subquery() {
    let Expr::Subquery { offset, .. } = p("up[10m:1m] offset 5m") else {
        panic!("expected Subquery");
    };
    assert_eq!(offset, Some(Duration(300_000)));
}

#[test]
fn range_on_a_non_selector_needs_a_colon() {
    let tokens = tokenize("rate(x[5m])[30m]").unwrap();
    assert!(parse(&tokens).is_err());
}

#[test]
fn offset_on_a_function_call_is_an_error() {
    let tokens = tokenize("rate(x[5m]) offset 1m").unwrap();
    assert!(parse(&tokens).is_err());
}

impl Expr {
    fn call_arg0(&self) -> &Expr {
        match self {
            Expr::Call { args, .. } => &args[0],
            other => panic!("expected Call, got {other:?}"),
        }
    }
}

#[test]
fn comparison_bool() {
    if let Expr::BinaryOp { return_bool, .. } = p("up > bool 0") {
        assert!(return_bool);
    } else {
        panic!("expected BinaryOp");
    }
}

#[test]
fn deeply_nested_parens_and_unary_return_error() {
    let depth = 200;
    let parens = format!("{}up{}", "(".repeat(depth), ")".repeat(depth));
    let tokens = tokenize(&parens).unwrap();
    assert!(parse(&tokens).is_err());

    let unary = format!("{}up", "-".repeat(depth));
    let tokens = tokenize(&unary).unwrap();
    assert!(parse(&tokens).is_err());
}
