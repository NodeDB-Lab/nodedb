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

fn with_options(options: &str) -> Result<ParsedCreateProcedure, DdlError> {
    parse_create_procedure(&format!(
        "CREATE PROCEDURE p() WITH ({options}) AS BEGIN COMMIT; END"
    ))
}

/// A parser that reads the raw text as a number refuses every quoted row.
#[test]
fn a_timeout_reads_seconds_and_durations() {
    for (value, secs) in [
        ("5", 5),
        ("'30'", 30),
        ("5s", 5),
        ("'5s'", 5),
        ("'2m'", 120),
        ("'1h'", 3_600),
        ("'1d'", 86_400),
        ("'2 minutes'", 120),
        ("'3000ms'", 3),
    ] {
        let parsed = with_options(&format!("TIMEOUT = {value}, MAX_ITERATIONS = 1000")).unwrap();
        assert_eq!(parsed.timeout_secs, secs, "TIMEOUT = {value}");
        assert_eq!(parsed.max_iterations, 1_000);
    }
}

/// Zero seconds passes when the lower bound is gone, and `'1500ms'` reads 1
/// when the remainder is dropped.
#[test]
fn a_timeout_that_is_no_whole_second_is_refused() {
    for value in ["0", "'0s'", "'1500ms'", "''", "'soon'", "-1", "1.5"] {
        let err = with_options(&format!("TIMEOUT = {value}")).unwrap_err();
        assert_eq!(err.sqlstate, "42601", "TIMEOUT = {value}: {}", err.message);
        assert!(err.message.contains(value), "{}", err.message);
    }
    for value in ["99999999999999999999", "'9999999999999999999d'"] {
        let err = with_options(&format!("TIMEOUT = {value}")).unwrap_err();
        assert_eq!(err.sqlstate, "22003", "TIMEOUT = {value}: {}", err.message);
    }
}

/// A `_ => {}` arm stores the default timeout for each of these.
#[test]
fn an_unread_option_is_refused() {
    for (options, named) in [
        ("MAX_ITERATION = 3", "'MAX_ITERATION'"),
        ("TIMEOUT = 5, retries = 2", "'RETRIES'"),
        ("bogus", "'bogus'"),
        ("TIMEOUT 5", "'TIMEOUT 5'"),
        ("TIMEOUT = 5, TIMEOUT = 6", "TIMEOUT given twice"),
    ] {
        let err = with_options(options).unwrap_err();
        assert_eq!(err.sqlstate, "42601", "{options}");
        assert!(err.message.contains(named), "{options}: {}", err.message);
    }
}

#[test]
fn an_empty_with_clause_keeps_the_defaults() {
    let parsed = with_options("").unwrap();
    assert_eq!(parsed.max_iterations, DEFAULT_MAX_ITERATIONS);
    assert_eq!(parsed.timeout_secs, DEFAULT_TIMEOUT_SECS);
}
