use super::*;

#[test]
fn parse_basic() {
    let sql =
        "CREATE PROCEDURE archive(cutoff INT) AS BEGIN DELETE FROM old WHERE age > cutoff; END";
    let parsed = parse_create_procedure(sql).unwrap();
    assert_eq!(parsed.name, "archive");
    assert_eq!(parsed.parameters.len(), 1);
    assert_eq!(parsed.parameters[0].name, "cutoff");
    assert_eq!(parsed.parameters[0].data_type, "INT");
    assert!(parsed.body_sql.starts_with("BEGIN"));
}

#[test]
fn parse_or_replace() {
    let sql = "CREATE OR REPLACE PROCEDURE p() AS BEGIN RETURN; END";
    let parsed = parse_create_procedure(sql).unwrap();
    assert!(parsed.or_replace);
}

#[test]
fn parse_with_clause() {
    let sql = "CREATE PROCEDURE p() WITH (MAX_ITERATIONS = 500, TIMEOUT = 30) AS BEGIN RETURN; END";
    let parsed = parse_create_procedure(sql).unwrap();
    assert_eq!(parsed.max_iterations, 500);
    assert_eq!(parsed.timeout_secs, 30);
}

#[test]
fn parse_out_param() {
    let sql = "CREATE PROCEDURE p(IN x INT, OUT result TEXT) AS BEGIN RETURN; END";
    let parsed = parse_create_procedure(sql).unwrap();
    assert_eq!(parsed.parameters[0].direction, ParamDirection::In);
    assert_eq!(parsed.parameters[1].direction, ParamDirection::Out);
    assert_eq!(parsed.parameters[1].name, "result");
}

#[test]
fn parse_no_params() {
    let sql = "CREATE PROCEDURE cleanup() AS BEGIN DELETE FROM temp; END";
    let parsed = parse_create_procedure(sql).unwrap();
    assert!(parsed.parameters.is_empty());
}

#[test]
fn reject_overflowing_timeout_in_with_clause() {
    let sql = "CREATE PROCEDURE p() WITH (TIMEOUT = 18446744073709551615) AS BEGIN RETURN; END";
    let err = parse_create_procedure(sql).unwrap_err();
    assert_eq!(err.sqlstate, "22003");
}
