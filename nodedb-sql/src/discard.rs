// SPDX-License-Identifier: Apache-2.0

//! Parser-backed classification for PostgreSQL `DISCARD` statements.
//!
//! Covers `DISCARD ALL`, `DISCARD PLANS`, `DISCARD SEQUENCES`, and
//! `DISCARD TEMP` / `DISCARD TEMPORARY` with arbitrary whitespace, SQL
//! comments, casing, and trailing semicolons.

use sqlparser::ast::{DiscardObject, Statement};
use sqlparser::dialect::PostgreSqlDialect;
use sqlparser::parser::Parser;

/// Target object named by a valid `DISCARD` statement.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DiscardTarget {
    /// `DISCARD ALL`
    All,
    /// `DISCARD PLANS`
    Plans,
    /// `DISCARD SEQUENCES`
    Sequences,
    /// `DISCARD TEMP` or `DISCARD TEMPORARY`
    Temp,
}

impl DiscardTarget {
    /// PostgreSQL `CommandComplete` tag for this statement.
    pub fn command_tag(self) -> &'static str {
        match self {
            Self::All => "DISCARD ALL",
            Self::Plans => "DISCARD PLANS",
            Self::Sequences => "DISCARD SEQUENCES",
            Self::Temp => "DISCARD TEMP",
        }
    }
}

/// Classify a single SQL statement as `DISCARD <target>`, returning `None`
/// for non-`DISCARD` SQL, multi-statement strings, or invalid syntax.
pub fn classify_discard(sql: &str) -> Option<DiscardTarget> {
    if !sql
        .as_bytes()
        .windows(7)
        .any(|window| window.eq_ignore_ascii_case(b"discard"))
    {
        return None;
    }

    let dialect = PostgreSqlDialect {};
    let statements = Parser::parse_sql(&dialect, sql).ok()?;
    let [statement] = statements.as_slice() else {
        return None;
    };
    let Statement::Discard { object_type } = statement else {
        return None;
    };
    Some(match object_type {
        DiscardObject::ALL => DiscardTarget::All,
        DiscardObject::PLANS => DiscardTarget::Plans,
        DiscardObject::SEQUENCES => DiscardTarget::Sequences,
        DiscardObject::TEMP => DiscardTarget::Temp,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_valid_discard_targets_with_comments_and_whitespace() {
        assert_eq!(classify_discard("DISCARD ALL"), Some(DiscardTarget::All));
        assert_eq!(
            classify_discard("  discard   all ; "),
            Some(DiscardTarget::All)
        );
        assert_eq!(
            classify_discard("/* reset */ DISCARD\n\tALL -- tail\n"),
            Some(DiscardTarget::All)
        );
        assert_eq!(
            classify_discard("DISCARD PLANS"),
            Some(DiscardTarget::Plans)
        );
        assert_eq!(
            classify_discard("discard  sequences;"),
            Some(DiscardTarget::Sequences)
        );
        assert_eq!(classify_discard("DISCARD TEMP"), Some(DiscardTarget::Temp));
        assert_eq!(
            classify_discard("discard temporary"),
            Some(DiscardTarget::Temp)
        );
    }

    #[test]
    fn rejects_invalid_or_multi_statement_discard() {
        for sql in [
            "SELECT 1",
            "DISCARD",
            "DISCARD FOOBAR",
            "DISCARD ALL NOW",
            "DISCARD ALL; SELECT 1",
            "SELECT 'DISCARD ALL'",
        ] {
            assert_eq!(classify_discard(sql), None, "{sql}");
        }
    }
}
