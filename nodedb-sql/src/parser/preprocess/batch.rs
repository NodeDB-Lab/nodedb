// SPDX-License-Identifier: Apache-2.0

//! Detection of a multi-statement text that uses a rewrite extension.

use super::lex::{SqlSegment, first_sql_word, has_brace_outside_literals, segments};
use super::temporal::extract as extract_temporal;
use crate::error::SqlError;

/// `Some(statements)` when `sql` uses a NodeDB rewrite extension and holds
/// more than one top-level statement.
///
/// A caller plans each statement of a request on its own, so one of these texts
/// is a caller error. The count never parses the SQL: `INSERT INTO docs { .. };
/// SELECT 1` does not parse, and the caller must be told it is unsupported
/// rather than shown a syntax error.
pub fn rewritten_batch(sql: &str) -> Result<Option<usize>, SqlError> {
    let statements = top_level_statements(sql);
    if statements < 2 {
        return Ok(None);
    }
    let trimmed = sql.trim();
    let uses_upsert =
        first_sql_word(trimmed).is_some_and(|word| word.eq_ignore_ascii_case("UPSERT"));
    let uses_object_literal = has_brace_outside_literals(trimmed);
    let uses_temporal = extract_temporal(trimmed)
        .map_err(|e| SqlError::Parse { detail: e.0 })?
        .is_some();
    Ok((uses_upsert || uses_object_literal || uses_temporal).then_some(statements))
}

/// How many non-empty statements `sql` holds at top level.
///
/// A semicolon inside a literal, a quoted identifier or a comment does not
/// separate statements, so those segments are skipped.
fn top_level_statements(sql: &str) -> usize {
    let mut count = 0;
    let mut holds_content = false;
    for segment in segments(sql) {
        match segment {
            SqlSegment::Text(text) => {
                for c in text.chars() {
                    if c == ';' {
                        if holds_content {
                            count += 1;
                            holds_content = false;
                        }
                    } else if !c.is_whitespace() {
                        holds_content = true;
                    }
                }
            }
            SqlSegment::SingleQuotedString(_) | SqlSegment::QuotedIdent(_) => holds_content = true,
            SqlSegment::LineComment(_) | SqlSegment::BlockComment(_) => {}
        }
    }
    if holds_content {
        count += 1;
    }
    count
}

#[cfg(test)]
mod tests {
    use super::rewritten_batch;

    #[test]
    fn plain_multi_statement_is_none() {
        assert_eq!(rewritten_batch("SELECT 1; SELECT 2").unwrap(), None);
        assert_eq!(
            rewritten_batch("SELECT * FROM t; UPDATE t SET v = 1").unwrap(),
            None
        );
    }

    #[test]
    fn semicolon_inside_literal_or_comment_is_single_statement() {
        assert_eq!(
            rewritten_batch("INSERT INTO docs { id: 'a;b' };").unwrap(),
            None
        );
        assert_eq!(
            rewritten_batch("SELECT 1; /* { a: 1 } */ SELECT 2").unwrap(),
            None
        );
    }

    #[test]
    fn object_literal_beside_another_statement_is_detected() {
        assert_eq!(
            rewritten_batch("INSERT INTO docs { id: 'a' }; SELECT 1").unwrap(),
            Some(2)
        );
        assert_eq!(
            rewritten_batch("SELECT 1; INSERT INTO docs { id: 'a' }").unwrap(),
            Some(2)
        );
    }

    #[test]
    fn upsert_or_temporal_batch_is_detected() {
        assert_eq!(
            rewritten_batch("UPSERT INTO docs (id) VALUES ('a'); SELECT 1").unwrap(),
            Some(2)
        );
        assert_eq!(
            rewritten_batch("SELECT * FROM docs FOR SYSTEM_TIME AS OF 1; SELECT 2").unwrap(),
            Some(2)
        );
    }
}
