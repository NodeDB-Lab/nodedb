use super::super::create::ParsedCreateFunction;
use super::validate_function_body;
use crate::control::security::catalog::{FunctionParam, FunctionVolatility};

fn make_parsed(params: Vec<(&str, &str)>, return_type: &str, body: &str) -> ParsedCreateFunction {
    ParsedCreateFunction {
        or_replace: false,
        name: "test_fn".into(),
        parameters: params
            .into_iter()
            .map(|(n, t)| FunctionParam {
                name: n.into(),
                data_type: t.into(),
            })
            .collect(),
        return_type: return_type.into(),
        volatility: FunctionVolatility::Immutable,
        body_sql: body.into(),
    }
}

#[test]
fn valid_text_body() {
    let p = make_parsed(vec![("email", "TEXT")], "TEXT", "SELECT LOWER(TRIM(email))");
    assert!(validate_function_body(&p).is_ok());
}

#[test]
fn valid_numeric_body() {
    let p = make_parsed(vec![("x", "FLOAT")], "FLOAT", "SELECT x * 2.0");
    assert!(validate_function_body(&p).is_ok());
}

#[test]
fn valid_no_params() {
    let p = make_parsed(vec![], "FLOAT", "SELECT 3.14159");
    assert!(validate_function_body(&p).is_ok());
}

#[test]
fn invalid_body_syntax() {
    let p = make_parsed(vec![("x", "TEXT")], "TEXT", "SELECT ((");
    assert!(validate_function_body(&p).is_err());
}
