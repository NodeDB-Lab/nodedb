use super::{parse_condition_raw, parse_insert_target};

#[test]
fn a_condition_names_a_computed_aggregate() {
    assert!(parse_condition_raw("avg(temperature) > 90").is_ok());
    assert!(parse_condition_raw("TS_STDDEV(v) >= 1.5").is_ok());
    match parse_condition_raw("median(temperature) > 90") {
        Err(e) => assert!(format!("{e:?}").contains("'median'"), "{e:?}"),
        Ok(c) => panic!("expected a refusal, got {c:?}"),
    }
}

#[test]
fn insert_target_requires_exact_alert_history_arity() {
    assert!(parse_insert_target("history").is_ok());
    assert!(parse_insert_target("history (a,b,c,d,e,f,g)").is_ok());
    assert!(parse_insert_target("history (a,b)").is_err());
    assert!(parse_insert_target("history (a,b,c,d,e,f,g) trailing").is_err());
}
