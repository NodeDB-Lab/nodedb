// SPDX-License-Identifier: Apache-2.0

//! `INSERT INTO ARRAY` statement parsing.
//!
//! `INSERT INTO ARRAY <name> COORDS (...) VALUES (...) [, ...]
//! [VALID_TIME <from> [UNTIL <until>]]`. The tail sets the valid time of
//! every inserted cell.
//!
//! `parse_coord_literal` is also shared with `DELETE FROM ARRAY` parsing
//! (`delete_stmt.rs`), which reuses the same coordinate-literal grammar.

use crate::error::Result;
use crate::parser::array_stmt::ast::InsertArrayAst;
use crate::parser::array_stmt::lexer::Tok;
use crate::types::ValidInterval;
use crate::types_array::{ArrayAttrLiteral, ArrayCoordLiteral, ArrayInsertRow};
use crate::types_expr::SqlValue;
use crate::valid_time::{ClauseBound, ClauseValue, ValidTimeClause};

use super::core::Parser;

/// The statement name a valid-time refusal carries.
const INSERT: &str = "INSERT INTO ARRAY";

impl<'a> Parser<'a> {
    pub(in crate::parser::array_stmt::parse) fn parse_insert(&mut self) -> Result<InsertArrayAst> {
        let name = self.expect_ident()?;
        let mut rows = Vec::new();
        loop {
            self.expect_kw("COORDS")?;
            self.expect(&Tok::LParen)?;
            let mut coords = Vec::new();
            loop {
                coords.push(self.parse_coord_literal()?);
                if !self.match_token(&Tok::Comma) {
                    break;
                }
            }
            self.expect(&Tok::RParen)?;

            self.expect_kw("VALUES")?;
            self.expect(&Tok::LParen)?;
            let mut attrs = Vec::new();
            loop {
                attrs.push(self.parse_attr_literal()?);
                if !self.match_token(&Tok::Comma) {
                    break;
                }
            }
            self.expect(&Tok::RParen)?;

            rows.push(ArrayInsertRow { coords, attrs });
            if !self.match_token(&Tok::Comma) {
                break;
            }
        }
        let valid_time = self.parse_valid_time_tail(&name)?;
        if !self.at_end() {
            return Err(self.err(format!(
                "trailing tokens after INSERT INTO ARRAY: {:?}",
                self.peek()
            )));
        }
        Ok(InsertArrayAst {
            name,
            rows,
            valid_time,
        })
    }

    /// The optional tail `VALID_TIME <from> [UNTIL <until>]` of an insert
    /// into array `name`. `crate::valid_time` coerces and checks it, as it
    /// does the `GRAPH INSERT EDGE` clause. No tail gives `None`.
    fn parse_valid_time_tail(&mut self, name: &str) -> Result<Option<ValidInterval>> {
        let mut clause = ValidTimeClause::default();
        loop {
            let bound = match self.peek() {
                Some(Tok::Ident(word)) => ClauseBound::of(word),
                _ => None,
            };
            let Some(bound) = bound else {
                break;
            };
            if clause.has(bound) {
                return Err(self.err(format!(
                    "{INSERT}: {} given more than once in the insert into '{name}'",
                    bound.keyword()
                )));
            }
            self.i += 1;
            let value = self.parse_valid_time_value(bound)?;
            clause.set(bound, value);
        }
        clause.resolve(INSERT, name)
    }

    /// One `VALID_TIME` or `UNTIL` value: a number, a string, NULL, a
    /// `TIMESTAMP '...'` literal, or a bare word.
    fn parse_valid_time_value(&mut self, bound: ClauseBound) -> Result<ClauseValue> {
        let keyword = bound.keyword();
        match self.bump().map(|t| &t.tok) {
            Some(Tok::Int(n)) => Ok(ClauseValue::Literal(SqlValue::Int(*n))),
            Some(Tok::Float(f)) => Ok(ClauseValue::Literal(SqlValue::Float(*f))),
            Some(Tok::Str(s)) => Ok(ClauseValue::Literal(SqlValue::String(s.clone()))),
            Some(Tok::Null) => Ok(ClauseValue::Literal(SqlValue::Null)),
            Some(Tok::Ident(word)) if ClauseValue::is_time_type(word) => {
                match self.bump().map(|t| &t.tok) {
                    Some(Tok::Str(s)) => Ok(ClauseValue::Literal(SqlValue::String(s.clone()))),
                    other => Err(self.err(format!(
                        "{INSERT}: {keyword} {word} needs a quoted time, got {other:?}"
                    ))),
                }
            }
            Some(Tok::Ident(word)) => Ok(ClauseValue::of_word(word)),
            other => Err(self.err(format!("{INSERT}: {keyword} needs a time, got {other:?}"))),
        }
    }

    pub(super) fn parse_coord_literal(&mut self) -> Result<ArrayCoordLiteral> {
        match self.bump().map(|t| &t.tok) {
            Some(Tok::Int(n)) => Ok(ArrayCoordLiteral::Int64(*n)),
            Some(Tok::Float(f)) => Ok(ArrayCoordLiteral::Float64(*f)),
            Some(Tok::Str(s)) => Ok(ArrayCoordLiteral::String(s.clone())),
            other => Err(self.err(format!("expected coord literal, got {other:?}"))),
        }
    }

    fn parse_attr_literal(&mut self) -> Result<ArrayAttrLiteral> {
        match self.bump().map(|t| &t.tok) {
            Some(Tok::Null) => Ok(ArrayAttrLiteral::Null),
            Some(Tok::Int(n)) => Ok(ArrayAttrLiteral::Int64(*n)),
            Some(Tok::Float(f)) => Ok(ArrayAttrLiteral::Float64(*f)),
            Some(Tok::Str(s)) => Ok(ArrayAttrLiteral::String(s.clone())),
            other => Err(self.err(format!("expected attr literal, got {other:?}"))),
        }
    }
}

#[cfg(test)]
mod tests {
    use crate::error::SqlError;
    use crate::parser::array_stmt::{ArrayStatement, try_parse_array_statement};
    use crate::types::ValidInterval;
    use crate::valid_time::ValidTimeWriteError as Fault;

    /// `2024-01-15T00:00:00Z` in milliseconds since the Unix epoch.
    const JAN_15_MS: i64 = 1_705_276_800_000;

    const ROW: &str = "INSERT INTO ARRAY g COORDS (1) VALUES (2.5)";

    fn valid_time(tail: &str) -> Option<ValidInterval> {
        let sql = format!("{ROW} {tail}");
        match try_parse_array_statement(&sql) {
            Ok(Some(ArrayStatement::Insert(insert))) => insert.valid_time,
            other => panic!("{sql}: expected an insert, got {other:?}"),
        }
    }

    fn refusal(tail: &str) -> SqlError {
        let sql = format!("{ROW} {tail}");
        match try_parse_array_statement(&sql) {
            Err(error) => error,
            other => panic!("{sql}: expected a refusal, got {other:?}"),
        }
    }

    fn interval(from_ms: i64, until_ms: Option<i64>) -> Option<ValidInterval> {
        Some(ValidInterval { from_ms, until_ms })
    }

    #[test]
    fn no_tail_carries_no_interval() {
        assert_eq!(valid_time(""), None);
    }

    #[test]
    fn each_value_form_parses() {
        assert_eq!(valid_time("VALID_TIME 1000"), interval(1000, None));
        assert_eq!(
            valid_time("VALID_TIME -5 UNTIL 1000"),
            interval(-5, Some(1000))
        );
        assert_eq!(
            valid_time("valid_time '2024-01-15T00:00:00Z'"),
            interval(JAN_15_MS, None)
        );
        assert_eq!(
            valid_time("VALID_TIME 0 UNTIL TIMESTAMP '2024-01-15T00:00:00Z'"),
            interval(0, Some(JAN_15_MS))
        );
        assert_eq!(
            valid_time("VALID_TIME TIMESTAMPTZ '2024-01-15T00:00:00Z'"),
            interval(JAN_15_MS, None)
        );
    }

    #[test]
    fn until_without_valid_time_is_refused() {
        let error = refusal("UNTIL 5");
        assert!(
            matches!(
                error,
                SqlError::ValidTimeWrite(Fault::ClauseUntilWithoutFrom { ref target, .. })
                    if target == "g"
            ),
            "{error}"
        );
    }

    #[test]
    fn an_empty_interval_is_refused() {
        for tail in ["VALID_TIME 5 UNTIL 5", "VALID_TIME 6 UNTIL 5"] {
            let error = refusal(tail);
            assert!(
                matches!(
                    error,
                    SqlError::ValidTimeWrite(Fault::ClauseEmptyInterval { .. })
                ),
                "{tail}: {error}"
            );
        }
    }

    #[test]
    fn a_value_that_is_not_a_time_is_refused() {
        for tail in [
            "VALID_TIME 1.5",
            "VALID_TIME NULL",
            "VALID_TIME NOW",
            "VALID_TIME 1 UNTIL TRUE",
        ] {
            let error = refusal(tail);
            assert!(
                matches!(
                    error,
                    SqlError::ValidTimeWrite(Fault::ClauseNotATime { .. })
                ),
                "{tail}: {error}"
            );
        }
        let error = refusal("VALID_TIME 'soon'");
        assert!(
            matches!(
                error,
                SqlError::ValidTimeWrite(Fault::ClauseBadTimeString {
                    clause: "VALID_TIME",
                    ..
                })
            ),
            "{error}"
        );
    }

    #[test]
    fn a_malformed_tail_is_a_parse_error() {
        for tail in [
            "VALID_TIME 1 VALID_TIME 2",
            "VALID_TIME",
            "VALID_TIME TIMESTAMP 5",
            "VALID_TIME 1 COORDS",
        ] {
            let error = refusal(tail);
            assert!(matches!(error, SqlError::Parse { .. }), "{tail}: {error}");
        }
    }
}
