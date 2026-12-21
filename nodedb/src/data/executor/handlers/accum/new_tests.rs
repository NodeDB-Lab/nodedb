use super::*;
use nodedb_physical::physical_plan::{
    GENERIC_AGGREGATE_FUNCTIONS, PARAMETERIZED_AGGREGATE_FUNCTIONS,
};

fn spec(function: &str, param: Option<AggregateParam>) -> AggregateSpec {
    AggregateSpec {
        function: function.to_string(),
        alias: format!("{function}(v)"),
        user_alias: None,
        field: "v".to_string(),
        expr: None,
        param,
    }
}

/// Every function the planner sends to the generic aggregate has its own
/// accumulator. Only `count` builds the count accumulator.
#[test]
fn every_generic_function_has_an_accumulator() {
    for &function in GENERIC_AGGREGATE_FUNCTIONS {
        let param = match function {
            "approx_topk" => Some(AggregateParam::TopK { k: 1 }),
            f if PARAMETERIZED_AGGREGATE_FUNCTIONS.contains(&f) => {
                Some(AggregateParam::Percentile { fraction: 0.5 })
            }
            _ => None,
        };
        let accum = AggAccum::new(&spec(function, param))
            .unwrap_or_else(|e| panic!("{function} has no accumulator: {e:?}"));
        assert_eq!(
            matches!(accum, AggAccum::Count { .. }),
            function == "count",
            "{function} has no accumulator of its own"
        );
    }
}

/// An unknown name is refused by name, never counted.
#[test]
fn an_unknown_function_is_refused() {
    match AggAccum::new(&spec("median", None)) {
        Err(crate::Error::FeatureNotSupported { detail }) => {
            assert!(detail.contains("median()"), "{detail}");
        }
        Err(other) => panic!("expected FeatureNotSupported, got {other:?}"),
        Ok(_) => panic!("an unknown function built an accumulator"),
    }
}

/// A parameterized function reads its parameter from the spec, and a
/// missing or bad one is an error: `approx_percentile(v, 0.9)` once
/// answered the median and `approx_topk(v, 3)` the top 10.
#[test]
fn a_parameterized_function_uses_its_parameter() {
    let percentile = |fraction| Some(AggregateParam::Percentile { fraction });
    match AggAccum::new(&spec("approx_percentile", percentile(0.9))) {
        Ok(AggAccum::TDigest { pct, .. }) => assert_eq!(pct, 0.9),
        _ => panic!("expected a t-digest at 0.9"),
    }
    match AggAccum::new(&spec("approx_topk", Some(AggregateParam::TopK { k: 3 }))) {
        Ok(AggAccum::TopK { k, .. }) => assert_eq!(k, 3),
        _ => panic!("expected a top-3"),
    }
    for (function, param) in [
        ("approx_percentile", None),
        ("approx_percentile", percentile(1.5)),
        ("approx_percentile", Some(AggregateParam::TopK { k: 3 })),
        ("approx_topk", percentile(0.5)),
        ("approx_topk", Some(AggregateParam::TopK { k: 0 })),
        ("percentile_cont", None),
    ] {
        assert!(
            matches!(
                AggAccum::new(&spec(function, param)),
                Err(crate::Error::BadRequest { .. })
            ),
            "{function} with {param:?} must be refused"
        );
    }
}
