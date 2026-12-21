use super::*;

#[test]
fn scalar_json() {
    let r = PromResult::success(Value::Scalar(42.0, 1000));
    let json = r.to_json();
    assert!(json.contains(r#""resultType":"scalar""#));
    assert!(json.contains(r#""status":"success""#));
}

#[test]
fn vector_json() {
    let mut labels = Labels::new();
    labels.insert("__name__".into(), "up".into());
    let r = PromResult::success(Value::Vector(vec![InstantSample {
        labels,
        value: 1.0,
        timestamp_ms: 1000,
    }]));
    let json = r.to_json();
    assert!(json.contains(r#""__name__":"up""#));
    assert!(json.contains(r#""1""#)); // value
}

#[test]
fn error_json() {
    let r = PromResult::error("bad_data", "parse error".into());
    let json = r.to_json();
    assert!(json.contains(r#""status":"error""#));
    assert!(json.contains(r#""errorType":"bad_data""#));
}
