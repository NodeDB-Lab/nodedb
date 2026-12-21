use super::*;

#[test]
fn parse_basic_wasm_create() {
    let sql = "CREATE FUNCTION add(a INT, b INT) RETURNS INT LANGUAGE WASM AS 'AGFzbQ=='";
    let parsed = parse_wasm_create(sql).unwrap();
    assert_eq!(parsed.name, "add");
    assert_eq!(parsed.parameters.len(), 2);
    assert_eq!(parsed.return_type, "INT");
    assert_eq!(parsed.base64_body, "AGFzbQ==");
    assert!(!parsed.or_replace);
}

#[test]
fn parse_or_replace() {
    let sql = "CREATE OR REPLACE FUNCTION f() RETURNS INT LANGUAGE WASM AS 'AGFzbQ=='";
    let parsed = parse_wasm_create(sql).unwrap();
    assert!(parsed.or_replace);
}

#[test]
fn parse_with_limits() {
    let sql = "CREATE FUNCTION f(x INT) RETURNS INT LANGUAGE WASM WITH (FUEL = 500000, MEMORY = 8388608) AS 'AGFzbQ=='";
    let parsed = parse_wasm_create(sql).unwrap();
    assert_eq!(parsed.fuel, Some(500000));
    assert_eq!(parsed.memory, Some(8388608));
}

#[test]
fn parse_missing_language() {
    let sql = "CREATE FUNCTION f() RETURNS INT AS 'body'";
    assert!(parse_wasm_create(sql).is_err());
}
