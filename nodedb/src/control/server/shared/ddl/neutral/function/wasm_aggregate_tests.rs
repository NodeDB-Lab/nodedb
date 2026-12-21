use super::*;

#[test]
fn parse_basic() {
    let sql = "CREATE AGGREGATE FUNCTION my_sum(val INT) RETURNS INT LANGUAGE WASM AS 'AGFzbQ=='";
    let parsed = parse_aggregate_create(sql).unwrap();
    assert_eq!(parsed.name, "my_sum");
    assert_eq!(parsed.parameters.len(), 1);
    assert_eq!(parsed.return_type, "INT");
    assert!(!parsed.or_replace);
}

#[test]
fn parse_or_replace() {
    let sql =
        "CREATE OR REPLACE AGGREGATE FUNCTION f(x INT) RETURNS INT LANGUAGE WASM AS 'AGFzbQ=='";
    assert!(parse_aggregate_create(sql).unwrap().or_replace);
}
