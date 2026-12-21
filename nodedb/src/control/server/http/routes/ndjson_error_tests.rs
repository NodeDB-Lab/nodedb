use super::*;

fn parse(line: &str) -> serde_json::Value {
    assert!(line.ends_with('\n'), "an NDJSON line ends with a newline");
    sonic_rs::from_str(line.trim_end()).expect("error line is JSON")
}

fn dispatch_error() -> crate::Error {
    crate::Error::Dispatch {
        detail: "boom".into(),
    }
}

#[test]
fn a_line_carries_the_public_code() {
    let value = parse(&error_line(&dispatch_error()));
    assert_eq!(value["code"], "NDB-9002");
    let message = value["error"].as_str().expect("message is text");
    assert!(
        message.contains("boom"),
        "message keeps the detail: {message}"
    );
}

#[test]
fn a_context_line_prefixes_the_message_and_keeps_the_code() {
    let value = parse(&error_line_in_context(
        "malformed response batch",
        &dispatch_error(),
    ));
    assert_eq!(value["code"], "NDB-9002");
    let message = value["error"].as_str().expect("message is text");
    assert!(
        message.starts_with("malformed response batch: "),
        "context comes first: {message}"
    );
    assert!(
        message.contains("boom"),
        "message keeps the detail: {message}"
    );
}

#[test]
fn a_shape_error_line_keeps_the_shaper_code() {
    let value = parse(&shape_error_line(&NodeDbError::division_by_zero()));
    assert_eq!(value["code"], "NDB-1204");
    assert_eq!(value["error"], "division by zero");

    let value = parse(&shape_error_line(&NodeDbError::data_exception(
        "column \"ts\" holds an integer where a timestamp is required",
    )));
    assert_eq!(value["code"], "NDB-1208");
}

#[test]
fn the_error_value_carries_the_public_code() {
    let value = error_value(&dispatch_error());
    assert_eq!(value["code"], "NDB-9002");
    assert!(value["error"].is_string());
}
