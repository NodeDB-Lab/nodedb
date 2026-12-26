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

#[test]
fn parse_reads_limits() {
    let sql = "CREATE AGGREGATE FUNCTION f(x INT) RETURNS INT LANGUAGE WASM \
               WITH (FUEL = 500, MEMORY = 131072) AS 'AGFzbQ=='";
    let parsed = parse_aggregate_create(sql).unwrap();
    assert_eq!(parsed.limits.fuel, Some(500));
    assert_eq!(parsed.limits.memory, Some(131_072));
}
