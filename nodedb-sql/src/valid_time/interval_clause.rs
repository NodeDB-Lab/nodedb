// SPDX-License-Identifier: Apache-2.0

//! The `VALID_TIME <from> [UNTIL <until>]` clause of a write statement.
//!
//! `GRAPH INSERT EDGE` and `INSERT INTO ARRAY` both take the clause. Each
//! parser reads the bound values off its own tokens. This module coerces
//! them and checks the interval, so both statements apply one rule. The
//! coercion is the one a `_ts_valid_from` column value takes.

use super::coerce::{TimeFault, time_ms};
use super::error::ValidTimeWriteError;
use crate::error::Result;
use crate::types::ValidInterval;
use crate::types_expr::SqlValue;

/// One bound keyword of the clause.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ClauseBound {
    /// `VALID_TIME <from>`: the first valid instant.
    ValidTime,
    /// `UNTIL <until>`: the first instant past the valid time.
    Until,
}

impl ClauseBound {
    /// The bound `keyword` names, case ignored. `None` for any other word.
    pub(crate) fn of(keyword: &str) -> Option<Self> {
        if keyword.eq_ignore_ascii_case("VALID_TIME") {
            Some(Self::ValidTime)
        } else if keyword.eq_ignore_ascii_case("UNTIL") {
            Some(Self::Until)
        } else {
            None
        }
    }

    /// The keyword as a refusal names it.
    pub(crate) fn keyword(self) -> &'static str {
        match self {
            Self::ValidTime => "VALID_TIME",
            Self::Until => "UNTIL",
        }
    }
}

/// One value a clause bound names, as the statement's tokenizer read it.
#[derive(Debug, Clone, PartialEq)]
pub(crate) enum ClauseValue {
    /// A literal. A `TIMESTAMP '...'` literal arrives as its string.
    Literal(SqlValue),
    /// A bare word that is no literal, such as `NOW`.
    Word(String),
}

impl ClauseValue {
    /// The value of the bare word `word`: an integer, a float, `NULL`, a
    /// boolean, or else the word itself.
    pub(crate) fn of_word(word: &str) -> Self {
        if let Ok(ms) = word.parse::<i64>() {
            return Self::Literal(SqlValue::Int(ms));
        }
        if let Ok(float) = word.parse::<f64>() {
            return Self::Literal(SqlValue::Float(float));
        }
        if word.eq_ignore_ascii_case("NULL") {
            return Self::Literal(SqlValue::Null);
        }
        if word.eq_ignore_ascii_case("TRUE") || word.eq_ignore_ascii_case("FALSE") {
            return Self::Literal(SqlValue::Bool(word.eq_ignore_ascii_case("TRUE")));
        }
        Self::Word(word.to_string())
    }

    /// Whether `word` opens a typed time literal, as in `TIMESTAMP '...'`.
    pub(crate) fn is_time_type(word: &str) -> bool {
        word.eq_ignore_ascii_case("TIMESTAMP") || word.eq_ignore_ascii_case("TIMESTAMPTZ")
    }
}

/// The bounds of one `VALID_TIME ... UNTIL ...` clause, read so far.
#[derive(Debug, Clone, Default, PartialEq)]
pub(crate) struct ValidTimeClause {
    from: Option<ClauseValue>,
    until: Option<ClauseValue>,
}

impl ValidTimeClause {
    /// Whether the clause already names `bound`.
    pub(crate) fn has(&self, bound: ClauseBound) -> bool {
        match bound {
            ClauseBound::ValidTime => self.from.is_some(),
            ClauseBound::Until => self.until.is_some(),
        }
    }

    /// Store `value` as `bound`. The caller refuses a bound named twice.
    pub(crate) fn set(&mut self, bound: ClauseBound, value: ClauseValue) {
        match bound {
            ClauseBound::ValidTime => self.from = Some(value),
            ClauseBound::Until => self.until = Some(value),
        }
    }

    /// The interval the clause names for a `statement` that writes `target`.
    ///
    /// No clause gives `None`, and the write then takes all valid time.
    /// `VALID_TIME` alone is open-ended. `UNTIL` alone is refused. So are
    /// bounds that leave the interval empty and a value that is no time.
    pub(crate) fn resolve(
        self,
        statement: &'static str,
        target: &str,
    ) -> Result<Option<ValidInterval>> {
        let (from, until) = match (self.from, self.until) {
            (None, None) => return Ok(None),
            (None, Some(_)) => {
                return Err(ValidTimeWriteError::ClauseUntilWithoutFrom {
                    statement,
                    target: target.to_string(),
                }
                .into());
            }
            (Some(from), until) => (from, until),
        };
        let from_ms = bound_ms(statement, target, ClauseBound::ValidTime, &from)?;
        let until_ms = until
            .map(|until| bound_ms(statement, target, ClauseBound::Until, &until))
            .transpose()?;
        clause_interval(statement, target, Some(from_ms), until_ms).map_err(Into::into)
    }
}

/// The interval a `VALID_TIME <from> [UNTIL <until>]` clause names, from
/// bounds already in milliseconds.
///
/// A native write that skips the parser calls this with its own bounds. No
/// bound gives `None`. `UNTIL` alone and an empty interval are refused with
/// the clause variants, the same errors `ValidTimeClause::resolve` raises.
pub fn clause_interval(
    statement: &'static str,
    target: &str,
    from_ms: Option<i64>,
    until_ms: Option<i64>,
) -> std::result::Result<Option<ValidInterval>, ValidTimeWriteError> {
    match (from_ms, until_ms) {
        (None, None) => Ok(None),
        (None, Some(_)) => Err(ValidTimeWriteError::ClauseUntilWithoutFrom {
            statement,
            target: target.to_string(),
        }),
        (Some(from_ms), until_ms) => {
            if let Some(until_ms) = until_ms
                && from_ms >= until_ms
            {
                return Err(ValidTimeWriteError::ClauseEmptyInterval {
                    statement,
                    target: target.to_string(),
                    from_ms,
                    until_ms,
                });
            }
            Ok(Some(ValidInterval { from_ms, until_ms }))
        }
    }
}

/// The millisecond `value` names as `bound` of `statement` on `target`.
fn bound_ms(
    statement: &'static str,
    target: &str,
    bound: ClauseBound,
    value: &ClauseValue,
) -> Result<i64> {
    let literal = match value {
        ClauseValue::Literal(literal) => literal,
        ClauseValue::Word(word) => {
            return Err(ValidTimeWriteError::ClauseNotATime {
                statement,
                target: target.to_string(),
                clause: bound.keyword(),
                found: format!("the word `{word}`"),
            }
            .into());
        }
    };
    time_ms(literal).map_err(|fault| {
        let refusal = match fault {
            TimeFault::NotATime(found) => ValidTimeWriteError::ClauseNotATime {
                statement,
                target: target.to_string(),
                clause: bound.keyword(),
                found: found.to_string(),
            },
            TimeFault::BadString(text) => ValidTimeWriteError::ClauseBadTimeString {
                statement,
                target: target.to_string(),
                clause: bound.keyword(),
                text: text.to_string(),
            },
        };
        refusal.into()
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::error::SqlError;

    /// `2024-01-15T00:00:00Z` in milliseconds since the Unix epoch.
    const JAN_15_MS: i64 = 1_705_276_800_000;

    fn clause(from: Option<ClauseValue>, until: Option<ClauseValue>) -> ValidTimeClause {
        let mut clause = ValidTimeClause::default();
        if let Some(from) = from {
            clause.set(ClauseBound::ValidTime, from);
        }
        if let Some(until) = until {
            clause.set(ClauseBound::Until, until);
        }
        clause
    }

    fn fault(clause: ValidTimeClause) -> ValidTimeWriteError {
        match clause.resolve("STMT", "t") {
            Err(SqlError::ValidTimeWrite(fault)) => fault,
            other => panic!("expected a valid-time refusal, got {other:?}"),
        }
    }

    #[test]
    fn each_value_form_coerces_to_ms() {
        let iso = ClauseValue::Literal(SqlValue::String("2024-01-15T00:00:00Z".into()));
        let resolved = clause(Some(ClauseValue::of_word("-5")), Some(iso))
            .resolve("STMT", "t")
            .expect("resolves");
        assert_eq!(
            resolved,
            Some(ValidInterval {
                from_ms: -5,
                until_ms: Some(JAN_15_MS)
            })
        );
        let open = clause(Some(ClauseValue::of_word("7")), None)
            .resolve("STMT", "t")
            .expect("resolves");
        assert_eq!(
            open,
            Some(ValidInterval {
                from_ms: 7,
                until_ms: None
            })
        );
        assert_eq!(
            ValidTimeClause::default().resolve("STMT", "t").ok(),
            Some(None)
        );
    }

    #[test]
    fn until_alone_and_an_empty_interval_are_refused() {
        let until_only = fault(clause(None, Some(ClauseValue::of_word("5"))));
        assert!(
            matches!(
                until_only,
                ValidTimeWriteError::ClauseUntilWithoutFrom { .. }
            ),
            "{until_only}"
        );
        for (from, until) in [("5", "5"), ("6", "5")] {
            let empty = fault(clause(
                Some(ClauseValue::of_word(from)),
                Some(ClauseValue::of_word(until)),
            ));
            assert!(
                matches!(empty, ValidTimeWriteError::ClauseEmptyInterval { .. }),
                "{empty}"
            );
        }
    }

    #[test]
    fn a_value_that_is_not_a_time_is_refused() {
        for word in ["NOW", "1.5", "NULL", "true"] {
            let refused = fault(clause(Some(ClauseValue::of_word(word)), None));
            assert!(
                matches!(
                    refused,
                    ValidTimeWriteError::ClauseNotATime {
                        clause: "VALID_TIME",
                        ..
                    }
                ),
                "{word}: {refused}"
            );
        }
        let soon = ClauseValue::Literal(SqlValue::String("soon".into()));
        let refused = fault(clause(Some(ClauseValue::of_word("1")), Some(soon)));
        assert!(
            matches!(
                refused,
                ValidTimeWriteError::ClauseBadTimeString {
                    clause: "UNTIL",
                    ..
                }
            ),
            "{refused}"
        );
    }
}
