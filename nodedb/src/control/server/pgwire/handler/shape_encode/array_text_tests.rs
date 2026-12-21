use std::sync::Arc;

use pgwire::error::PgWireError;

use super::*;

fn floats(values: &[f64]) -> Value {
    Value::Array(values.iter().copied().map(Value::Float).collect())
}

fn text_of(v: &Value, width: FloatWidth) -> String {
    float_array_text("c", v, width).expect("encodes")
}

fn message_of(err: PgWireError) -> String {
    let PgWireError::UserError(info) = err else {
        panic!("expected a UserError, got {err:?}");
    };
    info.message.clone()
}

#[test]
fn float_arrays_render_postgres_text() {
    assert_eq!(
        text_of(&floats(&[1.0, 2.5, -0.125]), FloatWidth::F64),
        "{1,2.5,-0.125}"
    );
    assert_eq!(text_of(&floats(&[]), FloatWidth::F64), "{}");
    assert_eq!(
        text_of(&Value::Array(vec![Value::Integer(3)]), FloatWidth::F64),
        "{3}"
    );
    // `float4` elements render the shortest text of the `f32` value.
    assert_eq!(text_of(&floats(&[0.1]), FloatWidth::F32), "{0.1}");
    assert_eq!(
        text_of(&Value::Vector(Arc::from([0.5f32, -2.0])), FloatWidth::F32),
        "{0.5,-2}"
    );
}

#[test]
fn non_finite_and_null_elements_render_postgres_words() {
    let v = Value::Array(vec![
        Value::Float(f64::NAN),
        Value::Null,
        Value::Float(f64::INFINITY),
        Value::Float(f64::NEG_INFINITY),
    ]);
    assert_eq!(
        text_of(&v, FloatWidth::F64),
        "{NaN,NULL,Infinity,-Infinity}"
    );
    assert_eq!(
        text_of(&v, FloatWidth::F32),
        "{NaN,NULL,Infinity,-Infinity}"
    );
}

#[test]
fn nested_arrays_are_extra_dimensions() {
    let v = Value::Array(vec![floats(&[1.0, 2.0]), floats(&[3.0, 4.0])]);
    assert_eq!(text_of(&v, FloatWidth::F64), "{{1,2},{3,4}}");
}

#[test]
fn ragged_and_mixed_arrays_are_refused() {
    let ragged = Value::Array(vec![floats(&[1.0, 2.0]), floats(&[3.0])]);
    let message =
        message_of(float_array_text("emb", &ragged, FloatWidth::F64).expect_err("ragged"));
    assert!(
        message.contains("column \"emb\" holds a ragged array"),
        "{message}"
    );

    let mixed = Value::Array(vec![Value::Float(1.0), floats(&[2.0])]);
    assert!(float_array_text("emb", &mixed, FloatWidth::F64).is_err());
}

#[test]
fn non_float_elements_and_non_arrays_are_refused() {
    let text_element = Value::Array(vec![Value::String("x".into())]);
    let message =
        message_of(float_array_text("emb", &text_element, FloatWidth::F64).expect_err("text"));
    assert!(
        message.contains("holds text where a float is required"),
        "{message}"
    );

    let message = message_of(
        float_array_text("emb", &Value::String("[1]".into()), FloatWidth::F64)
            .expect_err("not an array"),
    );
    assert!(
        message.contains("holds text where an array is required"),
        "{message}"
    );
}

#[test]
fn float4_overflow_is_refused() {
    let PgWireError::UserError(info) =
        float_array_text("c", &floats(&[1e39]), FloatWidth::F32).expect_err("out of range")
    else {
        panic!("expected a UserError");
    };
    assert_eq!(info.code, "22003");
    assert_eq!(text_of(&floats(&[1e39]), FloatWidth::F64), "{1e+39}");
}

#[test]
fn elements_are_quoted_as_postgres_quotes_them() {
    let quoted = |text: &str| {
        let mut out = String::new();
        push_element(&mut out, text);
        out
    };
    assert_eq!(quoted("1.5"), "1.5");
    assert_eq!(quoted("abc"), "abc");
    assert_eq!(quoted(""), "\"\"");
    assert_eq!(quoted("NULL"), "\"NULL\"");
    assert_eq!(quoted("null"), "\"null\"");
    assert_eq!(quoted("a,b"), "\"a,b\"");
    assert_eq!(quoted("{x}"), "\"{x}\"");
    assert_eq!(quoted("two words"), "\"two words\"");
    assert_eq!(quoted("say \"hi\""), "\"say \\\"hi\\\"\"");
    assert_eq!(quoted("back\\slash"), "\"back\\\\slash\"");
}
