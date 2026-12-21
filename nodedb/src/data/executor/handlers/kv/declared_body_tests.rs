use std::collections::HashMap;

use super::*;

fn declared(declared: &str) -> Vec<DeclaredColumn> {
    vec![DeclaredColumn::from_declared("v", declared).expect("numeric declaration")]
}

fn map_body(value: Value) -> Vec<u8> {
    let mut map = HashMap::new();
    map.insert("v".to_string(), value);
    map.insert("note".to_string(), Value::String("x".into()));
    nodedb_types::value_to_msgpack(&Value::Object(map)).expect("encode body")
}

#[test]
fn map_body_is_retyped_and_stays_a_map() {
    let body = map_body(Value::String("1.005".into()));
    let coerced = coerce_kv_body(&body, &declared("DECIMAL(5,2)")).expect("fits");
    let row = nodedb_types::value_from_msgpack(&coerced).expect("map body");
    assert!(
        matches!(row.get("v"), Some(Value::Decimal(d)) if d.to_string() == "1.01"),
        "{row:?}"
    );
    assert_eq!(row.get("note"), Some(&Value::String("x".into())));
}

#[test]
fn unchanged_body_is_borrowed() {
    let body = map_body(Value::Decimal("1.50".parse().expect("decimal")));
    assert!(matches!(
        coerce_kv_body(&body, &declared("DECIMAL(5,2)")).expect("fits"),
        Cow::Borrowed(_)
    ));
}

#[test]
fn raw_value_body_stays_raw() {
    let declared = vec![DeclaredColumn::from_declared("value", "DECIMAL(5,2)").expect("decimal")];
    let coerced = coerce_kv_body(b"1.005", &declared).expect("fits");
    assert_eq!(coerced.as_ref(), b"1.01");
}

#[test]
fn computed_image_is_fitted_or_refused() {
    let declared = vec![DeclaredColumn::from_declared("value", "DECIMAL(5,2)").expect("decimal")];
    assert_eq!(
        fit_kv_image(b"1.505", &declared).expect("fits"),
        Some(b"1.51".to_vec())
    );
    assert_eq!(fit_kv_image(b"1.50", &declared).expect("unchanged"), None);
    let err = fit_replayed_kv_image(b"1000.99", &declared).expect_err("past precision");
    assert!(
        matches!(
            err,
            AtomicError::Declared(ref e)
                if matches!(**e, crate::Error::NumericValueOutOfRange { .. })
        ),
        "{err:?}"
    );
}

#[test]
fn out_of_range_body_is_refused() {
    let err = coerce_kv_body(&map_body(Value::Integer(40000)), &declared("SMALLINT"))
        .expect_err("past smallint");
    assert!(
        matches!(err, crate::Error::NumericValueOutOfRange { .. }),
        "{err:?}"
    );
}
