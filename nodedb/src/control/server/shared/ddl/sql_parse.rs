// SPDX-License-Identifier: BUSL-1.1

//! SQL parsing helpers shared across DDL handlers.

use nodedb_sql::parser::preprocess::lex::{
    find_ascii_case_insensitive, find_ascii_case_insensitive_from,
};

use super::result::DdlError;

pub(crate) use super::sql_split::{split_value_tuples, split_values};

/// Parse one `VALUES` cell to a typed value.
///
/// The cell resolves through the planner's own `VALUES` cell rule first, so
/// a typed literal, a cast (`'...'::uuid`, `12.50::decimal`), a typed object
/// and a fractional literal (an exact `Decimal`) keep the type the SQL
/// `INSERT` path gives them. Text that spells no value of its type is
/// refused with the planner's error. A cell the rule cannot read as a
/// constant falls back to the forms below. A cell none of them reads is
/// refused with the planner's error, as the SQL `INSERT` path refuses it:
/// storing its text would turn `now()` or a column reference into a string.
#[cfg(test)]
pub(crate) fn parse_sql_value(
    val: &str,
    crs: &nodedb_crs::CrsContext<'_>,
) -> Result<nodedb_types::Value, nodedb_sql::SqlError> {
    parse_sql_value_with_session(val, crs, &nodedb_sql::SessionEvalContext::default())
}

/// Parse one `VALUES` cell to a typed value, resolving session scalar
/// functions against `session`.
pub(crate) fn parse_sql_value_with_session(
    val: &str,
    crs: &nodedb_crs::CrsContext<'_>,
    session: &nodedb_sql::SessionEvalContext,
) -> Result<nodedb_types::Value, nodedb_sql::SqlError> {
    let trimmed = val.trim();
    let unread = match nodedb_sql::planner::dml_helpers::parse_values_cell_with_session(
        trimmed, crs, session,
    ) {
        Ok((value, _)) => return Ok(sql_value_to_ndb_value(value)),
        Err(error) if is_data_error(&error) => return Err(error),
        Err(error) => error,
    };
    if nodedb_types::starts_with_ascii_case_insensitive(trimmed, "ARRAY[") && trimmed.ends_with(']')
    {
        let inner = trimmed
            .get("ARRAY[".len()..trimmed.len().saturating_sub(1))
            .unwrap_or_default();
        // An inner list the tokenizer refuses is refused below, as any other
        // cell this reader cannot read.
        let items = if inner.trim().is_empty() {
            Some(Vec::new())
        } else {
            match split_values(inner) {
                Ok(items) => Some(
                    items
                        .into_iter()
                        .map(|item| parse_sql_value_with_session(item, crs, session))
                        .collect::<Result<Vec<_>, _>>()?,
                ),
                Err(_) => None,
            }
        };
        if let Some(items) = items {
            return Ok(nodedb_types::Value::Array(items));
        }
    }
    if trimmed.eq_ignore_ascii_case("NULL") {
        return Ok(nodedb_types::Value::Null);
    }
    if trimmed.eq_ignore_ascii_case("TRUE") {
        return Ok(nodedb_types::Value::Bool(true));
    }
    if trimmed.eq_ignore_ascii_case("FALSE") {
        return Ok(nodedb_types::Value::Bool(false));
    }
    // One literal only: an unpaired quote inside means an expression such as
    // `'a' || b || 'c'`.
    if let Some(inner) = trimmed
        .strip_prefix('\'')
        .and_then(|s| s.strip_suffix('\''))
        && !inner.replace("''", "").contains('\'')
    {
        let unescaped = inner.replace("''", "'");
        return Ok(nodedb_types::Value::String(unescaped));
    }
    if let Ok(i) = trimmed.parse::<i64>() {
        return Ok(nodedb_types::Value::Integer(i));
    }
    // A bare `nan` or `inf`, signed or not, is a column name, not a number.
    let numeric_start = trimmed
        .trim_start_matches(['+', '-'])
        .starts_with(|c: char| c.is_ascii_digit() || c == '.');
    if numeric_start && let Ok(f) = trimmed.parse::<f64>() {
        return Ok(nodedb_types::Value::Float(f));
    }
    // A bare identifier like `current_timestamp` that SQL treats as a
    // zero-arg function with no parentheses. Route through the shared
    // evaluator so the UPSERT fast-path stays aligned with the SQL
    // planner's VALUES path. A parenthesized call such as `now()` is not a
    // constant and falls through to the refusal below.
    if let Some(v) = try_eval_scalar_function(trimmed, crs, session) {
        return Ok(v);
    }
    Err(unread)
}

/// Parse a single SQL argument as a constant value with no raw-identifier
/// fallback. Refuses column references, subqueries, volatile/unknown
/// functions, and trailing tokens.
pub(crate) fn parse_constant_sql_value_with_session(
    val: &str,
    crs: &nodedb_crs::CrsContext<'_>,
    session: &nodedb_sql::SessionEvalContext,
) -> Result<nodedb_types::Value, nodedb_sql::SqlError> {
    let trimmed = val.trim();
    if trimmed.is_empty() {
        return Err(nodedb_sql::SqlError::Parse {
            detail: "empty constant expression".to_string(),
        });
    }
    let (value, _) =
        nodedb_sql::planner::dml_helpers::parse_values_cell_with_session(trimmed, crs, session)?;
    Ok(sql_value_to_ndb_value(value))
}

/// Whether `error` refuses the cell's value itself (text that spells no
/// value of its type, an overflow), rather than saying the cell is not a
/// constant the `VALUES` rule reads.
fn is_data_error(error: &nodedb_sql::SqlError) -> bool {
    use nodedb_sql::SqlError;
    matches!(
        error,
        SqlError::InvalidTextRepresentation { .. }
            | SqlError::InvalidDatetimeFormat { .. }
            | SqlError::ConstantOverflow { .. }
            | SqlError::NumericLiteralOutOfRange { .. }
            | SqlError::DivisionByZero
            | SqlError::DataException { .. }
            | SqlError::MathDomain(_)
            | SqlError::UndefinedFunctionSignature { .. }
    )
}

/// Evaluate a scalar function expression like `now()` or a bare SQL
/// keyword like `current_timestamp` via the shared `nodedb_query`
/// evaluator. Returns `None` if the input isn't a recognizable call
/// form or the function is unknown.
fn try_eval_scalar_function(
    s: &str,
    crs: &nodedb_crs::CrsContext<'_>,
    session: &nodedb_sql::SessionEvalContext,
) -> Option<nodedb_types::Value> {
    // Bare identifier: SQL treats `current_timestamp`, `current_date`,
    // etc. as zero-arg function references without parentheses.
    let is_bare_ident = s.chars().all(|c| c.is_ascii_alphanumeric() || c == '_')
        && !s.is_empty()
        && !s.chars().next().is_some_and(|c| c.is_ascii_digit());

    if is_bare_ident {
        let name = s.to_lowercase();
        // Only fold if the registry knows this name. Gate via nodedb-sql's
        // registry so we don't accidentally evaluate user identifiers.
        let registry = nodedb_sql::planner::const_fold::default_registry();
        if registry.lookup(&name).is_some() {
            // Zero-arg call: `math::try_eval`'s zero-modulus arm (the only
            // fallible arm in the scalar-function table) cannot be reached
            // with an empty argument list, so folding the
            // `Result` to `Value::Null` on error is unreachable in practice,
            // not a silent swallow.
            let val = nodedb_query::functions::eval_function_with_session(&name, &[], crs, session)
                .unwrap_or(nodedb_types::Value::Null);
            if !matches!(val, nodedb_types::Value::Null) {
                return Some(val);
            }
        }
        return None;
    }

    // Call form `name(args...)`. Parse via sqlparser + fold via const_fold.
    if !s.ends_with(')') || !s.contains('(') {
        return None;
    }
    let stmt_sql = format!("SELECT {s}");
    let dialect = sqlparser::dialect::PostgreSqlDialect {};
    // reconstructed-sql: parser-only validates one constant-expression AST without execution
    let stmts = sqlparser::parser::Parser::parse_sql(&dialect, &stmt_sql).ok()?;
    let stmt = stmts.into_iter().next()?;
    let sqlparser::ast::Statement::Query(query) = stmt else {
        return None;
    };
    let sqlparser::ast::SetExpr::Select(select) = *query.body else {
        return None;
    };
    let item = select.projection.into_iter().next()?;
    let ast_expr = match item {
        sqlparser::ast::SelectItem::UnnamedExpr(e)
        | sqlparser::ast::SelectItem::ExprWithAlias { expr: e, .. } => e,
        _ => return None,
    };
    // A DDL constant expression has no FROM clause, so no identifier is
    // checkable against a relation here.
    let scope = nodedb_sql::resolver::ColumnScope::Unchecked;
    let mut sql_expr = nodedb_sql::resolver::expr::convert_expr(&ast_expr, &scope).ok()?;
    nodedb_sql::planner::session_substitute::resolve_session_expr(&mut sql_expr, session, crs);
    let folded = nodedb_sql::planner::const_fold::fold_constant_default(&sql_expr, crs).ok()??;
    Some(sql_value_to_ndb_value(folded))
}

fn sql_value_to_ndb_value(v: nodedb_sql::types::SqlValue) -> nodedb_types::Value {
    use nodedb_sql::types::SqlValue;
    match v {
        SqlValue::Null => nodedb_types::Value::Null,
        SqlValue::Bool(b) => nodedb_types::Value::Bool(b),
        SqlValue::Int(i) => nodedb_types::Value::Integer(i),
        SqlValue::Float(f) => nodedb_types::Value::Float(f),
        SqlValue::Decimal(d) => nodedb_types::Value::Decimal(d),
        SqlValue::String(s) => nodedb_types::Value::String(s),
        SqlValue::Bytes(b) => nodedb_types::Value::Bytes(b),
        SqlValue::Uuid(u) => nodedb_types::Value::Uuid(u),
        SqlValue::Object(fields) => nodedb_types::Value::Object(
            fields
                .into_iter()
                .map(|(key, value)| (key, sql_value_to_ndb_value(value)))
                .collect(),
        ),
        SqlValue::Array(a) => {
            nodedb_types::Value::Array(a.into_iter().map(sql_value_to_ndb_value).collect())
        }
        SqlValue::Timestamp(dt) => nodedb_types::Value::NaiveDateTime(dt),
        SqlValue::Timestamptz(dt) => nodedb_types::Value::DateTime(dt),
        SqlValue::Geometry(g) => nodedb_types::Value::Geometry(g),
        SqlValue::Duration(d) => nodedb_types::Value::Duration(d),
    }
}

/// Extract a clause value delimited by known keywords.
///
/// Given `upper = "TYPE INT DEFAULT 0 ASSERT $value > 0"`, `original` (same
/// text in original case), and `keyword = "TYPE"`, returns `Some("int")`.
/// The value spans from after the keyword to the next keyword or end of string.
///
/// `all_keywords` lists every keyword that can terminate the value.
pub(crate) fn extract_clause(
    _upper: &str,
    original: &str,
    keyword: &str,
    all_keywords: &[&str],
) -> Option<String> {
    let kw_with_space = format!("{keyword} ");
    let start = find_ascii_case_insensitive(original, &kw_with_space)?;
    let value_start = start + kw_with_space.len();

    let end = all_keywords
        .iter()
        .filter(|&&k| !k.eq_ignore_ascii_case(keyword))
        .filter_map(|k| {
            let needle = format!("{k} ");
            find_ascii_case_insensitive_from(original, &needle, value_start)
        })
        .min()
        .unwrap_or(original.len());

    let value = original.get(value_start..end)?.trim().to_string();
    if value.is_empty() { None } else { Some(value) }
}

/// Extract the raw collection token after a SQL keyword marker.
///
/// Given `sql = "SHOW CHANGES FOR users SINCE ..."` and `marker = " FOR "`,
/// returns `Some("users")`. Returns `None` when the marker is missing or no
/// token follows it.
///
/// The token keeps its quoting. Each caller decodes it through
/// [`parse_ident_token`], or through `nodedb_sql::reserved::check_identifier`
/// when it reports a different error type.
pub(crate) fn extract_collection_token_after<'a>(sql: &'a str, marker: &str) -> Option<&'a str> {
    let pos = find_ascii_case_insensitive(sql, marker)?;
    sql.get(pos + marker.len()..)?.split_whitespace().next()
}

/// Parse a timestamp from a SINCE clause.
///
/// Accepts ISO 8601 datetime strings or raw milliseconds.
/// Returns an error with a descriptive message for invalid formats.
pub(crate) fn parse_since_timestamp(input: &str) -> crate::Result<u64> {
    // Try ISO 8601 first.
    if let Some(dt) = nodedb_types::NdbDateTime::parse(input) {
        return Ok(dt.unix_millis() as u64);
    }
    // Fall back to raw u64 milliseconds.
    input.parse::<u64>().map_err(|_| crate::Error::BadRequest {
        detail: format!(
            "invalid SINCE format: '{input}'. Expected ISO 8601 datetime or milliseconds"
        ),
    })
}

/// Resolve a raw statement token to the stored identifier it names.
///
/// Handlers that read a name straight out of a whitespace-split statement get
/// the token with its double quotes still attached. `check_identifier` decodes
/// it the way the DDL parser front end does: a quoted token keeps its case, a
/// bare token lowercases, and a malformed or reserved token is rejected.
///
/// The same function guards `CREATE COLLECTION`, so a name it rejects here can
/// name no stored object.
pub fn parse_ident_token(token: &str) -> Result<String, DdlError> {
    nodedb_sql::reserved::check_identifier(token)
        .map_err(|error| DdlError::new("42602", error.to_string()))
}

/// Resolve a raw statement token to the name it spells, with no reserved
/// word or grammar check.
///
/// A double-quoted token keeps its case, with `""` read as one quote. A bare
/// token lowercases. This is the rule the DDL parser applies to a name its
/// statement reads without the reserved-word check, such as a schedule or
/// alert name. A name that must pass that check goes through
/// [`parse_ident_token`].
pub fn resolve_name_token(token: &str) -> String {
    match token
        .strip_prefix('"')
        .and_then(|quoted| quoted.strip_suffix('"'))
    {
        Some(quoted) if !quoted.is_empty() => quoted.replace("\"\"", "\""),
        _ => token.to_lowercase(),
    }
}

/// Resolve a raw token that names an identifier or the `*` wildcard.
///
/// A clause meaning "every column" or "every collection" carries `*` where an
/// identifier otherwise sits. Only the clauses whose grammar accepts the
/// wildcard call this; every other slot stays on [`parse_ident_token`].
pub fn parse_ident_or_wildcard_token(token: &str) -> Result<String, DdlError> {
    nodedb_sql::reserved::check_identifier_or_wildcard(token)
        .map_err(|error| DdlError::new("42602", error.to_string()))
}

/// Resolve a raw token that names a relation, which can be a system catalog
/// relation such as `_system.audit_log` or `pg_catalog.pg_class`.
///
/// Only a statement whose target can be a catalog relation calls this. A
/// statement that addresses user collections alone stays on
/// [`parse_ident_token`], so a qualified name there is still rejected.
pub fn parse_relation_token(token: &str) -> Result<String, DdlError> {
    nodedb_sql::parser::normalize::check_relation_token(token)
        .map_err(|error| DdlError::new("42602", error.to_string()))
}

/// Resolve a raw stream token, keeping the `topic:` buffer-key prefix.
///
/// A consumer group names either a change stream or a topic. The `topic:`
/// prefix is a storage key, not part of the identifier, so it passes through
/// while the name after it goes through [`parse_ident_token`].
pub fn parse_stream_ident_token(token: &str) -> Result<String, DdlError> {
    match token.strip_prefix("topic:") {
        Some(topic) => Ok(format!("topic:{}", parse_ident_token(topic)?)),
        None => parse_ident_token(token),
    }
}

/// Decode a hex string into bytes.
///
/// Returns `None` if the input has an odd number of characters or contains
/// characters that are not valid hexadecimal digits.
pub fn hex_decode(s: &str) -> Option<Vec<u8>> {
    if !s.len().is_multiple_of(2) {
        return None;
    }
    let mut bytes = Vec::with_capacity(s.len() / 2);
    for i in (0..s.len()).step_by(2) {
        let byte = u8::from_str_radix(s.get(i..i + 2)?, 16).ok()?;
        bytes.push(byte);
    }
    Some(bytes)
}

#[cfg(test)]
mod tests {
    use super::{
        extract_clause, parse_ident_token, parse_sql_value, parse_stream_ident_token,
        resolve_name_token,
    };

    #[test]
    fn name_token_follows_the_identifier_rule() {
        assert_eq!(resolve_name_token("Notes"), "notes");
        assert_eq!(resolve_name_token("\"Notes\""), "Notes");
        assert_eq!(resolve_name_token("\"a\"\"b\""), "a\"b");
        assert_eq!(resolve_name_token("\"\""), "\"\"");
    }

    #[test]
    fn bare_ident_token_lowercases() {
        assert_eq!(parse_ident_token("MiXeD").expect("bare"), "mixed");
        assert_eq!(parse_ident_token("USERS").expect("bare"), "users");
    }

    #[test]
    fn bare_lowercase_ident_token_is_unchanged() {
        assert_eq!(parse_ident_token("users").expect("bare"), "users");
    }

    #[test]
    fn quoted_ident_token_preserves_case() {
        assert_eq!(parse_ident_token("\"MiXeD\"").expect("quoted"), "MiXeD");
        assert_eq!(
            parse_ident_token("\"MiXeD 雪\"").expect("quoted"),
            "MiXeD 雪"
        );
    }

    #[test]
    fn quoted_lowercase_ident_token_is_unchanged() {
        assert_eq!(parse_ident_token("\"users\"").expect("quoted"), "users");
    }

    #[test]
    fn malformed_ident_tokens_are_rejected() {
        // A name `check_identifier` rejects can name no stored object, so the
        // handler reports it instead of looking it up.
        for token in ["\"unterminated", "\"a\"\"b\"", "\"\"", "\"", "name;drop"] {
            let error = parse_ident_token(token).expect_err(token);
            assert_eq!(error.sqlstate, "42602", "{token}");
        }
    }

    #[test]
    fn reserved_bare_ident_token_is_rejected() {
        // `CREATE COLLECTION match` is rejected by the same check, so no
        // collection named `match` exists to look up.
        assert!(parse_ident_token("match").is_err());
        assert_eq!(parse_ident_token("\"MATCH\"").expect("quoted"), "MATCH");
    }

    #[test]
    fn stream_ident_token_keeps_topic_prefix() {
        assert_eq!(
            parse_stream_ident_token("topic:MiXeD").expect("bare topic"),
            "topic:mixed"
        );
        assert_eq!(
            parse_stream_ident_token("topic:\"MiXeD\"").expect("quoted topic"),
            "topic:MiXeD"
        );
        assert_eq!(
            parse_stream_ident_token("\"MiXeD\"").expect("change stream"),
            "MiXeD"
        );
    }

    #[test]
    fn parse_sql_value_keeps_typed_literals_and_objects_typed() {
        let crs = nodedb_crs::CrsContext::builtin_only();
        let uuid = "550e8400-e29b-41d4-a716-446655440000";
        assert_eq!(
            parse_sql_value(&format!("UUID '{uuid}'"), &crs),
            Ok(nodedb_types::Value::Uuid(uuid.into()))
        );
        assert_eq!(
            parse_sql_value(&format!("'{uuid}'::UUID"), &crs),
            Ok(nodedb_types::Value::Uuid(uuid.into()))
        );
        assert_eq!(
            parse_sql_value("BYTEA '\\x01ff'", &crs),
            Ok(nodedb_types::Value::Bytes(vec![1, 0xff]))
        );
        assert_eq!(
            parse_sql_value(&format!("jsonb_build_object('u', UUID '{uuid}')"), &crs),
            Ok(nodedb_types::Value::Object(
                [("u".to_string(), nodedb_types::Value::Uuid(uuid.into()))].into()
            ))
        );
        let exact: rust_decimal::Decimal = "12.50".parse().expect("decimal");
        assert_eq!(
            parse_sql_value("12.50", &crs),
            Ok(nodedb_types::Value::Decimal(exact))
        );
        assert_eq!(
            parse_sql_value("12.50::decimal", &crs),
            Ok(nodedb_types::Value::Decimal(exact))
        );
    }

    #[test]
    fn parse_sql_value_refuses_text_its_type_cannot_read() {
        let crs = nodedb_crs::CrsContext::builtin_only();
        assert!(matches!(
            parse_sql_value("'nope'::uuid", &crs),
            Err(nodedb_sql::SqlError::InvalidTextRepresentation { .. })
        ));
        for cell in [
            "some_identifier",
            "now()",
            "gen_random_uuid()",
            "DEFAULT",
            "1 + other_col",
            "'a' || other_col || 'b'",
            "nan",
            "inf",
            "-inf",
            "+nan",
            "-NaN",
        ] {
            assert!(
                parse_sql_value(cell, &crs).is_err(),
                "a cell no rule reads as a constant must be refused, not stored as text: {cell}"
            );
        }
    }

    #[test]
    fn parse_sql_value_unescapes_a_doubled_quote() {
        let crs = nodedb_crs::CrsContext::builtin_only();
        assert_eq!(
            parse_sql_value("'it''s'", &crs),
            Ok(nodedb_types::Value::String("it's".to_string()))
        );
    }

    #[test]
    fn parse_sql_value_decodes_numeric_array_literals() {
        let value = parse_sql_value(
            "ARRAY[1.0, 2, 3.5]",
            &nodedb_crs::CrsContext::builtin_only(),
        );

        assert_eq!(
            value,
            Ok(nodedb_types::Value::Array(vec![
                nodedb_types::Value::Float(1.0),
                nodedb_types::Value::Integer(2),
                nodedb_types::Value::Float(3.5),
            ]))
        );
    }

    #[test]
    fn parse_sql_value_decodes_nested_arrays_and_strings() {
        let value = parse_sql_value(
            "ARRAY['rust', ARRAY[1, 2]]",
            &nodedb_crs::CrsContext::builtin_only(),
        );

        assert_eq!(
            value,
            Ok(nodedb_types::Value::Array(vec![
                nodedb_types::Value::String("rust".into()),
                nodedb_types::Value::Array(vec![
                    nodedb_types::Value::Integer(1),
                    nodedb_types::Value::Integer(2),
                ]),
            ]))
        );
    }

    #[test]
    fn extract_clause_with_unicode_value_preserves_original_offsets() {
        let original = "TYPE ﬀﬀ DEFAULT 0 ASSERT $value > 0";
        let upper = original.to_uppercase();
        assert_eq!(
            extract_clause(&upper, original, "TYPE", &["TYPE", "DEFAULT", "ASSERT"]),
            Some("ﬀﬀ".to_string())
        );
    }

    #[test]
    fn parse_sql_value_with_session_resolves_session_functions() {
        let crs = nodedb_crs::CrsContext::builtin_only();
        let session = nodedb_sql::SessionEvalContext::default()
            .with_current_user("u2")
            .with_session_user("alice")
            .with_current_database("d2")
            .with_client_encoding("LATIN1");

        assert_eq!(
            super::parse_sql_value_with_session("current_user", &crs, &session),
            Ok(nodedb_types::Value::String("u2".into()))
        );
        assert_eq!(
            super::parse_sql_value_with_session("session_user", &crs, &session),
            Ok(nodedb_types::Value::String("alice".into()))
        );
        assert_eq!(
            super::parse_sql_value_with_session("current_role", &crs, &session),
            Ok(nodedb_types::Value::String("u2".into()))
        );
        assert_eq!(
            super::parse_sql_value_with_session("user", &crs, &session),
            Ok(nodedb_types::Value::String("u2".into()))
        );
        assert_eq!(
            super::parse_sql_value_with_session("current_catalog", &crs, &session),
            Ok(nodedb_types::Value::String("d2".into()))
        );
        assert_eq!(
            super::parse_sql_value_with_session("current_database()", &crs, &session),
            Ok(nodedb_types::Value::String("d2".into()))
        );
        assert_eq!(
            super::parse_sql_value_with_session("pg_client_encoding()", &crs, &session),
            Ok(nodedb_types::Value::String("LATIN1".into()))
        );
        assert_eq!(
            super::parse_sql_value_with_session("pg_encoding_to_char(6)", &crs, &session),
            Ok(nodedb_types::Value::String("UTF8".into()))
        );
        assert_eq!(
            super::parse_sql_value_with_session("upper(current_user)", &crs, &session),
            Ok(nodedb_types::Value::String("U2".into()))
        );
    }

    #[test]
    fn parse_constant_sql_value_rejects_non_constants_and_trailing_sql() {
        let crs = nodedb_crs::CrsContext::builtin_only();
        let session = nodedb_sql::SessionEvalContext::default().with_current_user("alice");

        assert_eq!(
            super::parse_constant_sql_value_with_session("90", &crs, &session),
            Ok(nodedb_types::Value::Integer(90))
        );
        assert_eq!(
            super::parse_constant_sql_value_with_session("1 + 2", &crs, &session),
            Ok(nodedb_types::Value::Integer(3))
        );
        assert_eq!(
            super::parse_constant_sql_value_with_session("'it''s ok'", &crs, &session),
            Ok(nodedb_types::Value::String("it's ok".into()))
        );
        assert_eq!(
            super::parse_constant_sql_value_with_session("ARRAY[1, 2]", &crs, &session),
            Ok(nodedb_types::Value::Array(vec![
                nodedb_types::Value::Integer(1),
                nodedb_types::Value::Integer(2),
            ]))
        );
        assert_eq!(
            super::parse_constant_sql_value_with_session("current_user", &crs, &session),
            Ok(nodedb_types::Value::String("alice".into()))
        );

        for rejected in [
            "",
            "some_identifier",
            "x + 1",
            "(SELECT 1)",
            "EXISTS (SELECT 1)",
            "1; DROP TABLE users",
            "unknown_fn(1)",
            "ARRAY[some_col]",
        ] {
            assert!(
                super::parse_constant_sql_value_with_session(rejected, &crs, &session).is_err(),
                "must reject non-constant '{rejected}'"
            );
        }
    }
}
