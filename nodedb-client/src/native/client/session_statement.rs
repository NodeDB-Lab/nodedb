// SPDX-License-Identifier: Apache-2.0

//! The SQL statements that change a pinned session, and the settings it
//! replays on a new connection.

use nodedb_types::error::{NodeDbError, NodeDbResult};

/// A session setting this client applied, replayed on every connection the
/// session pins after the first.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) enum SessionSetting {
    /// `set_parameter(key, value)`.
    Param(String, String),
    /// A `SET` or `RESET` statement sent as SQL text.
    Sql(String),
}

/// How a session statement runs on the pinned connection.
#[derive(Clone, Copy)]
pub(super) enum SessionExec<'a> {
    Sql(&'a [nodedb_types::value::Value]),
    Ddl,
}

/// What a SQL text does to the pinned session, read from its leading words.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum SessionStatement {
    Begin,
    Commit,
    Rollback,
    /// `COMMIT AND CHAIN` or `ROLLBACK AND CHAIN`: ends a transaction and
    /// starts the next on the same connection.
    Chain,
    Setting,
}

impl SessionStatement {
    /// The session effect of `sql`, or `None` for an ordinary statement. A
    /// `ROLLBACK TO` a savepoint and a `SET LOCAL` keep the transaction and
    /// change no session setting. Leading comments are skipped. A session
    /// statement inside a text of several statements is refused: the client
    /// could not tell where the transaction or the setting begins.
    pub(super) fn classify(sql: &str) -> NodeDbResult<Option<Self>> {
        let statements: Vec<&str> = sql
            .split(';')
            .map(skip_leading_comments)
            .filter(|s| !s.is_empty())
            .collect();
        let kinds: Vec<Option<Self>> = statements.iter().map(|s| Self::of(s)).collect();
        if kinds.len() > 1 && kinds.iter().any(Option::is_some) {
            return Err(NodeDbError::invalid_transaction_state(
                "send BEGIN, COMMIT, ROLLBACK, SET and RESET as a statement of their own",
            ));
        }
        Ok(kinds.into_iter().next().flatten())
    }

    /// The session effect of one statement with no leading comment.
    pub(super) fn of(sql: &str) -> Option<Self> {
        let words: Vec<String> = sql
            .split(|c: char| c.is_whitespace() || c == ';')
            .filter(|w| !w.is_empty())
            .take(3)
            .map(str::to_ascii_uppercase)
            .collect();
        let word = |i: usize| words.get(i).map(String::as_str);
        let chained = word(1) == Some("AND") && word(2) == Some("CHAIN");
        match (word(0)?, word(1)) {
            ("BEGIN", _) | ("START", Some("TRANSACTION")) => Some(Self::Begin),
            ("COMMIT" | "END" | "ROLLBACK" | "ABORT", _) if chained => Some(Self::Chain),
            ("COMMIT", _) | ("END", _) => Some(Self::Commit),
            ("ROLLBACK", Some("TO")) => None,
            ("ROLLBACK", _) | ("ABORT", _) => Some(Self::Rollback),
            ("SET", Some("LOCAL")) => None,
            ("SET", _) | ("RESET", _) => Some(Self::Setting),
            _ => None,
        }
    }
}

/// `sql` with leading whitespace, `--` line comments and `/* */` block
/// comments removed.
fn skip_leading_comments(sql: &str) -> &str {
    let mut rest = sql.trim_start();
    loop {
        if let Some(line) = rest.strip_prefix("--") {
            rest = line
                .split_once('\n')
                .map_or("", |(_, tail)| tail)
                .trim_start();
        } else if let Some(block) = rest.strip_prefix("/*") {
            rest = block
                .split_once("*/")
                .map_or("", |(_, tail)| tail)
                .trim_start();
        } else {
            return rest;
        }
    }
}
