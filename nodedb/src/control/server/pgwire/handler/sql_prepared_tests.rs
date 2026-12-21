use super::*;

#[test]
fn count_placeholders_basic() {
    assert_eq!(count_placeholders("SELECT $1, $2, $3"), 3);
    assert_eq!(count_placeholders("SELECT 1"), 0);
    assert_eq!(count_placeholders("WHERE id = $1 AND name = $1"), 1);
    assert_eq!(count_placeholders("$10 $2"), 10);
    assert_eq!(count_placeholders("SELECT '$1', $2 -- $3"), 2);
}

#[test]
fn count_placeholders_bounded_against_absurd_index() {
    assert_eq!(count_placeholders("SELECT $99999999999999"), 0);
    assert_eq!(count_placeholders("SELECT $65536"), 0);
    assert_eq!(count_placeholders("SELECT $65535"), 65535);
}

#[test]
fn substitute_params_preserves_literal_types_and_quoting() {
    let sql = "SELECT * FROM users WHERE id = $1 AND name = $2 AND note = $3";
    let values = vec![
        "42".to_string(),
        "'42'".to_string(),
        "'it''s NULL'".to_string(),
    ];
    assert_eq!(
        substitute_sql_params(sql, &values),
        "SELECT * FROM users WHERE id = 42 AND name = '42' AND note = 'it''s NULL'"
    );
}

#[test]
fn substitute_null_and_quoted_null() {
    let sql = "INSERT INTO t (a, b) VALUES ($1, $2)";
    let values = vec!["NULL".to_string(), "'NULL'".to_string()];
    assert_eq!(
        substitute_sql_params(sql, &values),
        "INSERT INTO t (a, b) VALUES (NULL, 'NULL')"
    );
}

#[test]
fn substitute_complex_expression_parenthesized() {
    let sql = "SELECT 10 * $1";
    let values = vec!["1 + 2".to_string()];
    assert_eq!(substitute_sql_params(sql, &values), "SELECT 10 * (1 + 2)");
}

#[test]
fn substitute_params_skips_literals_and_comments() {
    let sql = "SELECT '$1' AS literal, col FROM t WHERE id = $1 -- $1";
    let values = vec!["42".to_string()];
    assert_eq!(
        substitute_sql_params(sql, &values),
        "SELECT '$1' AS literal, col FROM t WHERE id = 42 -- $1"
    );
}
