// SPDX-License-Identifier: BUSL-1.1

//! Parser for SQL-level `PREPARE`, `EXECUTE`, and `DEALLOCATE`.
//!
//! Follows PostgreSQL identifier normalization: unquoted statement names fold
//! to lowercase while double-quoted names preserve case (unescaping `""`).

use pgwire::error::PgWireResult;

use crate::control::server::shared::sql_split::split_statements;

use super::sql_prepared_cursor::{SqlCursor, is_ident_cont, syntax_error};

/// Target of a SQL `DEALLOCATE` statement.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum DeallocateTarget {
    /// `DEALLOCATE ALL` / `DEALLOCATE PREPARE ALL` (unquoted `ALL`).
    All,
    /// `DEALLOCATE [PREPARE] <name>` (including quoted `"ALL"`).
    Named(String),
}

/// Return true if the first unquoted token of `sql` (ignoring leading whitespace
/// and SQL comments) is `keyword` (ASCII case-insensitive).
pub(in crate::control::server::pgwire::handler) fn starts_with_sql_keyword(
    sql: &str,
    keyword: &str,
) -> bool {
    let mut cursor = SqlCursor::new(sql);
    if cursor.skip_ws_and_comments().is_err() {
        return false;
    }
    let Ok(ident) = cursor.parse_ident("") else {
        return false;
    };
    !ident.quoted && ident.value.eq_ignore_ascii_case(keyword)
}

/// Return true if `sql` is a SQL-level prepared-statement command
/// (`PREPARE`, `EXECUTE`, or `DEALLOCATE`).
pub(in crate::control::server::pgwire::handler) fn is_sql_prepared_command(sql: &str) -> bool {
    let mut cursor = SqlCursor::new(sql);
    if cursor.skip_ws_and_comments().is_err() {
        return false;
    }
    let Ok(ident) = cursor.parse_ident("") else {
        return false;
    };
    !ident.quoted && matches!(ident.value.as_str(), "prepare" | "execute" | "deallocate")
}

/// Parse `PREPARE name [(type, ...)] AS query`.
///
/// Returns `(normalized_name, param_type_names, body_sql)`.
pub(super) fn parse_prepare_statement(sql: &str) -> PgWireResult<(String, Vec<String>, String)> {
    const SYNTAX: &str = "syntax error: PREPARE name [(type, ...)] AS query";
    let mut cursor = SqlCursor::new(sql);
    cursor.expect_keyword("prepare", SYNTAX)?;

    let name = cursor.parse_ident(SYNTAX)?.value;
    cursor.skip_ws_and_comments()?;

    let param_type_names = if cursor.peek_char() == Some('(') {
        parse_prepare_type_list(&mut cursor)?
    } else {
        Vec::new()
    };

    cursor.expect_keyword("as", SYNTAX)?;
    cursor.skip_ws_and_comments()?;

    let raw_body = cursor.rest().trim();
    if raw_body.is_empty() {
        return Err(syntax_error("PREPARE statement body is empty"));
    }

    let stmts = split_statements(raw_body);
    let body_sql = match stmts.as_slice() {
        [] => return Err(syntax_error("PREPARE statement body is empty")),
        [single] => single.text.clone(),
        _ => {
            return Err(syntax_error(
                "cannot insert multiple commands into a prepared statement",
            ));
        }
    };

    if is_sql_prepared_command(&body_sql) {
        return Err(syntax_error(
            "PREPARE cannot wrap PREPARE, EXECUTE, or DEALLOCATE",
        ));
    }

    Ok((name, param_type_names, body_sql))
}

fn parse_prepare_type_list(cursor: &mut SqlCursor<'_>) -> PgWireResult<Vec<String>> {
    // Consume `(`.
    cursor.pos += 1;
    cursor.skip_ws_and_comments()?;
    if cursor.peek_char() == Some(')') {
        cursor.pos += 1;
        return Ok(Vec::new());
    }

    let mut types = Vec::new();
    let mut item_start = cursor.pos;
    let mut paren_depth = 0usize;

    loop {
        if cursor.rest().starts_with("--") || cursor.rest().starts_with("/*") {
            cursor.skip_ws_and_comments()?;
            continue;
        }
        let Some(ch) = cursor.peek_char() else {
            return Err(syntax_error("unterminated parameter type list in PREPARE"));
        };
        match ch {
            '"' => cursor.skip_double_quoted()?,
            '\'' => cursor.skip_single_quoted(false)?,
            '(' => {
                paren_depth += 1;
                cursor.pos += 1;
            }
            ')' => {
                if paren_depth == 0 {
                    let segment = cursor.src[item_start..cursor.pos].trim();
                    if segment.is_empty() {
                        return Err(syntax_error("syntax error in PREPARE parameter type list"));
                    }
                    types.push(segment.to_owned());
                    cursor.pos += 1;
                    return Ok(types);
                }
                paren_depth -= 1;
                cursor.pos += 1;
            }
            ',' if paren_depth == 0 => {
                let segment = cursor.src[item_start..cursor.pos].trim();
                if segment.is_empty() {
                    return Err(syntax_error("syntax error in PREPARE parameter type list"));
                }
                types.push(segment.to_owned());
                cursor.pos += 1;
                cursor.skip_ws_and_comments()?;
                item_start = cursor.pos;
            }
            _ => cursor.pos += ch.len_utf8(),
        }
    }
}

/// Parse `EXECUTE name [(arg1, arg2, ...)]`.
///
/// Returns `(normalized_name, sql_argument_fragments)`.
pub(super) fn parse_execute_statement(sql: &str) -> PgWireResult<(String, Vec<String>)> {
    const SYNTAX: &str = "syntax error: EXECUTE name [(value, ...)]";
    let mut cursor = SqlCursor::new(sql);
    cursor.expect_keyword("execute", SYNTAX)?;

    let name = cursor.parse_ident(SYNTAX)?.value;
    cursor.skip_ws_and_comments()?;

    let args = if cursor.peek_char() == Some('(') {
        parse_execute_arg_list(&mut cursor)?
    } else {
        Vec::new()
    };

    cursor.expect_end_after_optional_semicolon(SYNTAX)?;
    Ok((name, args))
}

fn parse_execute_arg_list(cursor: &mut SqlCursor<'_>) -> PgWireResult<Vec<String>> {
    cursor.pos += 1; // `(`
    cursor.skip_ws_and_comments()?;
    if cursor.peek_char() == Some(')') {
        cursor.pos += 1;
        return Ok(Vec::new());
    }

    let mut args = Vec::new();
    let mut item_start = cursor.pos;
    let mut paren_depth = 0usize;
    let mut bracket_depth = 0usize;
    let mut word = String::new();
    let mut prev = '\0';

    loop {
        if cursor.rest().starts_with("--") || cursor.rest().starts_with("/*") {
            word.clear();
            cursor.skip_ws_and_comments()?;
            prev = '\0';
            continue;
        }
        if cursor.peek_char() == Some('$') && cursor.try_skip_dollar_quoted()? {
            word.clear();
            prev = '\0';
            continue;
        }
        let Some(ch) = cursor.peek_char() else {
            return Err(syntax_error("unterminated parameter list in EXECUTE"));
        };
        match ch {
            '\'' => {
                let escape_backslash = prev != '\'' && matches!(word.as_str(), "e" | "E");
                word.clear();
                cursor.skip_single_quoted(escape_backslash)?;
                prev = '\'';
            }
            '"' => {
                word.clear();
                cursor.skip_double_quoted()?;
                prev = '"';
            }
            '(' => {
                word.clear();
                paren_depth += 1;
                cursor.pos += 1;
                prev = ch;
            }
            ')' => {
                word.clear();
                if paren_depth == 0 && bracket_depth == 0 {
                    let segment = cursor.src[item_start..cursor.pos].trim();
                    if segment.is_empty() {
                        return Err(syntax_error("syntax error in EXECUTE parameter list"));
                    }
                    args.push(segment.to_owned());
                    cursor.pos += 1;
                    return Ok(args);
                }
                paren_depth = paren_depth.saturating_sub(1);
                cursor.pos += 1;
                prev = ch;
            }
            '[' => {
                word.clear();
                bracket_depth += 1;
                cursor.pos += 1;
                prev = ch;
            }
            ']' => {
                word.clear();
                bracket_depth = bracket_depth.saturating_sub(1);
                cursor.pos += 1;
                prev = ch;
            }
            ',' if paren_depth == 0 && bracket_depth == 0 => {
                word.clear();
                let segment = cursor.src[item_start..cursor.pos].trim();
                if segment.is_empty() {
                    return Err(syntax_error("syntax error in EXECUTE parameter list"));
                }
                args.push(segment.to_owned());
                cursor.pos += 1;
                cursor.skip_ws_and_comments()?;
                item_start = cursor.pos;
                prev = ch;
            }
            _ => {
                if is_ident_cont(ch) {
                    word.push(ch);
                } else {
                    word.clear();
                }
                cursor.pos += ch.len_utf8();
                prev = ch;
            }
        }
    }
}

/// Parse `DEALLOCATE [PREPARE] { name | ALL }`.
pub(super) fn parse_deallocate_statement(sql: &str) -> PgWireResult<DeallocateTarget> {
    const SYNTAX: &str = "syntax error: DEALLOCATE [PREPARE] { name | ALL }";
    let mut cursor = SqlCursor::new(sql);
    cursor.expect_keyword("deallocate", SYNTAX)?;

    let first = cursor.parse_ident(SYNTAX)?;
    let target = if !first.quoted && first.value == "prepare" {
        cursor.parse_ident(SYNTAX)?
    } else {
        first
    };

    cursor.expect_end_after_optional_semicolon(SYNTAX)?;

    if !target.quoted && target.value == "all" {
        Ok(DeallocateTarget::All)
    } else {
        Ok(DeallocateTarget::Named(target.value))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn prepare_parses_case_folding_and_quotes() {
        let (name, types, body) =
            parse_prepare_statement("PREPARE MyStmt AS SELECT * FROM users WHERE id = $1").unwrap();
        assert_eq!(name, "mystmt");
        assert!(types.is_empty());
        assert_eq!(body, "SELECT * FROM users WHERE id = $1");

        let (qname, qtypes, qbody) = parse_prepare_statement(
            "PREPARE \"My\"\"Stmt\" (NUMERIC(10, 2), INT[]) AS SELECT $1, $2",
        )
        .unwrap();
        assert_eq!(qname, "My\"Stmt");
        assert_eq!(qtypes, vec!["NUMERIC(10, 2)", "INT[]"]);
        assert_eq!(qbody, "SELECT $1, $2");

        let (uname, _, ubody) = parse_prepare_statement("PREPARE nﬀﬀ AS SELECT 1").unwrap();
        assert_eq!(uname, "nﬀﬀ");
        assert_eq!(ubody, "SELECT 1");
    }

    #[test]
    fn deallocate_parses_all_and_prepare_variants() {
        assert_eq!(
            parse_deallocate_statement("DEALLOCATE ALL").unwrap(),
            DeallocateTarget::All
        );
        assert_eq!(
            parse_deallocate_statement("DEALLOCATE PREPARE ALL").unwrap(),
            DeallocateTarget::All
        );
        assert_eq!(
            parse_deallocate_statement("/* c */ deallocate  prepare  all ;").unwrap(),
            DeallocateTarget::All
        );
        assert_eq!(
            parse_deallocate_statement("DEALLOCATE \"ALL\"").unwrap(),
            DeallocateTarget::Named("ALL".into())
        );
        assert_eq!(
            parse_deallocate_statement("DEALLOCATE PREPARE \"ALL\"").unwrap(),
            DeallocateTarget::Named("ALL".into())
        );
        assert_eq!(
            parse_deallocate_statement("DEALLOCATE MyStmt").unwrap(),
            DeallocateTarget::Named("mystmt".into())
        );
        assert_eq!(
            parse_deallocate_statement("DEALLOCATE PREPARE MyStmt").unwrap(),
            DeallocateTarget::Named("mystmt".into())
        );
        assert_eq!(
            parse_deallocate_statement("DEALLOCATE PREPARE \"MyStmt\"").unwrap(),
            DeallocateTarget::Named("MyStmt".into())
        );
        assert_eq!(
            parse_deallocate_statement("DEALLOCATE \"prepare\"").unwrap(),
            DeallocateTarget::Named("prepare".into())
        );
        assert!(parse_deallocate_statement("DEALLOCATE").is_err());
        assert!(parse_deallocate_statement("DEALLOCATE PREPARE").is_err());
        assert!(parse_deallocate_statement("DEALLOCATE \"\"").is_err());
        assert!(parse_deallocate_statement("DEALLOCATE a b").is_err());
    }

    #[test]
    fn execute_parses_quoted_names_and_preserves_sql_literals() {
        let (n1, a1) = parse_execute_statement("EXECUTE GetUser").unwrap();
        assert_eq!(n1, "getuser");
        assert!(a1.is_empty());

        let (n2, a2) = parse_execute_statement(
            "EXECUTE \"GetUser\"(42, '42', 'it''s, fine', 'NULL', NULL, ARRAY[1, 2])",
        )
        .unwrap();
        assert_eq!(n2, "GetUser");
        assert_eq!(
            a2,
            vec![
                "42",
                "'42'",
                "'it''s, fine'",
                "'NULL'",
                "NULL",
                "ARRAY[1, 2]"
            ]
        );
    }
}
