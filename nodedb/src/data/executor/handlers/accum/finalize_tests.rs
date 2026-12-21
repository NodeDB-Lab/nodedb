use super::super::state::AggAccum;
use super::welford_finalize;
use nodedb_physical::physical_plan::AggregateSpec;
use nodedb_types::Value;
use nodedb_types::array_agg::Moments;

/// Values 2, 4, 4, 4, 5, 5, 7, 9: mean 5, sum of squared deviations 32.
const N: u64 = 8;
const M2: f64 = 32.0;

fn moments(count: u64, m2: f64) -> Moments {
    Moments {
        count,
        mean: 0.0,
        m2,
    }
}

fn float(v: Value) -> f64 {
    match v {
        Value::Float(f) => f,
        other => panic!("expected a float, got {other:?}"),
    }
}

#[test]
fn sample_forms_divide_by_n_minus_one() {
    let sample_variance = 32.0 / 7.0;
    for function in ["variance", "var_samp"] {
        assert_eq!(
            float(welford_finalize(function, &moments(N, M2))),
            sample_variance
        );
    }
    for function in ["stddev", "stddev_samp"] {
        assert_eq!(
            float(welford_finalize(function, &moments(N, M2))),
            sample_variance.sqrt()
        );
    }
}

#[test]
fn population_forms_divide_by_n() {
    assert_eq!(float(welford_finalize("var_pop", &moments(N, M2))), 4.0);
    assert_eq!(float(welford_finalize("stddev_pop", &moments(N, M2))), 2.0);
    assert_eq!(float(welford_finalize("ts_stddev", &moments(N, M2))), 2.0);
}

#[test]
fn small_inputs_follow_postgres() {
    for function in ["stddev", "stddev_samp", "variance", "var_samp", "ts_stddev"] {
        assert!(matches!(
            welford_finalize(function, &moments(1, 0.0)),
            Value::Null
        ));
    }
    assert_eq!(float(welford_finalize("stddev_pop", &moments(1, 0.0))), 0.0);
    assert_eq!(float(welford_finalize("var_pop", &moments(1, 0.0))), 0.0);
    for function in ["stddev_pop", "var_pop"] {
        assert!(matches!(
            welford_finalize(function, &moments(0, 0.0)),
            Value::Null
        ));
    }
}

fn string_agg_spec() -> AggregateSpec {
    AggregateSpec {
        function: "string_agg".to_string(),
        alias: "string_agg(v)".to_string(),
        user_alias: None,
        field: "v".to_string(),
        expr: None,
        param: None,
    }
}

#[test]
fn string_agg_over_only_null_parts_is_null() {
    let out = AggAccum::StringAgg { parts: Vec::new() }
        .finalize(&string_agg_spec())
        .unwrap();
    assert!(matches!(out, Value::Null));
}

#[test]
fn string_agg_joins_non_null_parts() {
    let out = AggAccum::StringAgg {
        parts: vec!["a".to_string(), "b".to_string()],
    }
    .finalize(&string_agg_spec())
    .unwrap();
    assert_eq!(out, Value::String("a,b".to_string()));
}
