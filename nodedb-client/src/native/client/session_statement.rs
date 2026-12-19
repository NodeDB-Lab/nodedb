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
    /// `RESET ALL`: forgets every setting of the session.
    ResetAll,
}

impl SessionStatement {
    /// The session effect of `sql`, or `None` for an ordinary statement. A
    /// `ROLLBACK TO` a savepoint and a `SET LOCAL` keep the transaction and
    /// change no session setting. Leading comments are skipped. A session
    /// statement inside a text of several statements is refused: the client
    /// could not tell where the transaction or the setting begins.
    pub(super) fn classify(sql: &str) -> NodeDbResult<Option<Self>> {
        let statements: Vec<&str> = split_statements(sql)
            .into_iter()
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
            .take(5)
            .map(str::to_ascii_uppercase)
            .collect();
        let word = |i: usize| words.get(i).map(String::as_str);
        // `COMMIT`, `END`, `ROLLBACK` and `ABORT` take an optional `WORK` or
        // `TRANSACTION` before `AND CHAIN` or `TO`.
        let next = if matches!(word(1), Some("WORK" | "TRANSACTION")) {
            2
        } else {
            1
        };
        let chained = word(next) == Some("AND") && word(next + 1) == Some("CHAIN");
        match (word(0)?, word(1)) {
            ("BEGIN", _) | ("START", Some("TRANSACTION")) => Some(Self::Begin),
            ("COMMIT" | "END" | "ROLLBACK" | "ABORT", _) if chained => Some(Self::Chain),
            ("COMMIT", _) | ("END", _) => Some(Self::Commit),
            ("ROLLBACK", _) if word(next) == Some("TO") => None,
            ("ROLLBACK", _) | ("ABORT", _) => Some(Self::Rollback),
            // These end with the transaction, as `SET LOCAL` does.
            ("SET", Some("LOCAL" | "TRANSACTION" | "CONSTRAINTS")) => None,
            ("RESET", Some("ALL")) => Some(Self::ResetAll),
            ("SET", _) | ("RESET", _) | ("USE", Some("DATABASE")) => Some(Self::Setting),
            _ => None,
        }
    }
}

/// `sql` split at each `;` outside a string literal, a quoted identifier and a
/// comment. A doubled quote inside a literal or identifier is one quote, and a
/// block comment may nest.
fn split_statements(sql: &str) -> Vec<&str> {
    let bytes = sql.as_bytes();
    let mut parts = Vec::new();
    let (mut start, mut i) = (0, 0);
    while i < bytes.len() {
        match bytes[i] {
            quote @ (b'\'' | b'"') => {
                let escapes = quote == b'\'' && starts_escape_string(bytes, i);
                i += 1;
                while i < bytes.len() {
                    if escapes && bytes[i] == b'\\' {
                        i += 2;
                        continue;
                    }
                    if bytes[i] == quote {
                        if bytes.get(i + 1) == Some(&quote) {
                            i += 2;
                            continue;
                        }
                        break;
                    }
                    i += 1;
                }
                i += 1;
            }
            b'$' if !i.checked_sub(1).is_some_and(|p| is_word_byte(bytes[p])) => {
                match dollar_tag_len(&bytes[i..]) {
                    Some(tag_len) => {
                        let tag = &bytes[i..i + tag_len];
                        i += tag_len;
                        while i < bytes.len() && !bytes[i..].starts_with(tag) {
                            i += 1;
                        }
                        i = (i + tag_len).min(bytes.len());
                    }
                    None => i += 1,
                }
            }
            b'-' if bytes.get(i + 1) == Some(&b'-') => {
                while i < bytes.len() && bytes[i] != b'\n' {
                    i += 1;
                }
            }
            b'/' if bytes.get(i + 1) == Some(&b'*') => {
                let mut depth = 1;
                i += 2;
                while i < bytes.len() && depth > 0 {
                    match (bytes[i], bytes.get(i + 1)) {
                        (b'/', Some(b'*')) => {
                            depth += 1;
                            i += 2;
                        }
                        (b'*', Some(b'/')) => {
                            depth -= 1;
                            i += 2;
                        }
                        _ => i += 1,
                    }
                }
            }
            b';' => {
                parts.push(&sql[start..i]);
                i += 1;
                start = i;
            }
            _ => i += 1,
        }
    }
    parts.push(&sql[start.min(sql.len())..]);
    parts
}

/// `block` after the `*/` that closes the comment whose `/*` was just read.
/// A nested `/* */` pair stays inside the comment. An unclosed comment leaves
/// an empty tail.
fn after_block_comment(block: &str) -> &str {
    let bytes = block.as_bytes();
    let (mut depth, mut i) = (1, 0);
    while i < bytes.len() {
        match (bytes[i], bytes.get(i + 1)) {
            (b'/', Some(b'*')) => {
                depth += 1;
                i += 2;
            }
            (b'*', Some(b'/')) => {
                depth -= 1;
                i += 2;
                if depth == 0 {
                    return &block[i..];
                }
            }
            _ => i += 1,
        }
    }
    ""
}

fn is_word_byte(b: u8) -> bool {
    b.is_ascii_alphanumeric() || b == b'_'
}

/// True when the `'` at `quote` opens an `E'...'` string, where a backslash
/// escapes the next byte.
fn starts_escape_string(bytes: &[u8], quote: usize) -> bool {
    quote >= 1
        && matches!(bytes[quote - 1], b'E' | b'e')
        && !quote.checked_sub(2).is_some_and(|p| is_word_byte(bytes[p]))
}

/// Length of the dollar-quote tag (`$$` or `$name$`) that starts `rest`.
fn dollar_tag_len(rest: &[u8]) -> Option<usize> {
    let name = rest.get(1..)?;
    let end = name.iter().position(|b| !is_word_byte(*b))?;
    let valid = name[..end].first().is_none_or(|b| !b.is_ascii_digit());
    (name[end] == b'$' && valid).then_some(end + 2)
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
            rest = after_block_comment(block).trim_start();
        } else {
            return rest;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn kind(sql: &str) -> Option<SessionStatement> {
        SessionStatement::classify(sql).expect("one statement")
    }

    #[test]
    fn a_semicolon_in_a_comment_or_literal_does_not_split_a_statement() {
        for sql in [
            "/* note; COMMIT */ SELECT 1",
            "-- note; BEGIN\nSELECT 1",
            "INSERT INTO t VALUES ('a; BEGIN; b')",
            "SELECT 'it''s; COMMIT'",
            "SELECT \"a;b\" FROM t",
            "/* outer /* inner; COMMIT */ still; COMMIT */ SELECT 1",
        ] {
            assert_eq!(kind(sql), None, "{sql}");
        }
        assert_eq!(kind("/* c; x */ COMMIT"), Some(SessionStatement::Commit));
        assert_eq!(kind("COMMIT;"), Some(SessionStatement::Commit));
    }

    #[test]
    fn a_nested_block_comment_is_skipped_whole() {
        assert_eq!(kind("/* outer /* inner */ COMMIT */ SELECT 1"), None);
        assert_eq!(
            kind("/* outer /* inner */ */ COMMIT"),
            Some(SessionStatement::Commit)
        );
        assert_eq!(
            kind("/* a /* b /* c */ */ */ BEGIN"),
            Some(SessionStatement::Begin)
        );
    }

    #[test]
    fn a_dollar_quoted_body_or_escape_string_does_not_split() {
        for sql in [
            "CREATE TRIGGER t AFTER INSERT ON c FOR EACH ROW AS $$ BEGIN SELECT 1; COMMIT; END $$",
            "SELECT $$a; BEGIN; b$$",
            "SELECT $tag$a; COMMIT; $$ b$tag$",
            "SELECT E'it\\'s; COMMIT'",
            "SELECT e'a\\\\'; ",
        ] {
            let parts = split_statements(sql);
            let filled = parts.iter().filter(|p| !p.trim().is_empty()).count();
            assert_eq!(filled, 1, "{sql}: {parts:?}");
        }
        assert_eq!(kind("SELECT $$a; BEGIN; b$$"), None);
        assert_eq!(kind("SELECT E'it\\'s; COMMIT'"), None);
        assert_eq!(kind("SELECT a$b$ FROM t; "), None);
    }

    #[test]
    fn a_session_statement_among_several_is_refused() {
        for sql in [
            "COMMIT; SELECT 1",
            "SELECT 1; BEGIN",
            "SELECT ';'; SET x = 1",
        ] {
            assert!(SessionStatement::classify(sql).is_err(), "{sql}");
        }
        assert!(SessionStatement::classify("SELECT 1; SELECT ';COMMIT'").is_ok());
    }

    #[test]
    fn reset_all_is_its_own_kind_and_a_named_reset_is_a_setting() {
        assert_eq!(kind("RESET ALL"), Some(SessionStatement::ResetAll));
        assert_eq!(kind("reset all;"), Some(SessionStatement::ResetAll));
        assert_eq!(kind("RESET work_mem"), Some(SessionStatement::Setting));
    }

    #[test]
    fn a_rollback_to_a_savepoint_keeps_the_transaction_with_or_without_a_noise_word() {
        for sql in [
            "ROLLBACK TO s",
            "ROLLBACK TO SAVEPOINT s",
            "ROLLBACK WORK TO SAVEPOINT s",
            "ROLLBACK TRANSACTION TO SAVEPOINT s",
        ] {
            assert_eq!(kind(sql), None, "{sql}");
        }
        assert_eq!(kind("ROLLBACK WORK"), Some(SessionStatement::Rollback));
        assert_eq!(
            kind("ROLLBACK TRANSACTION"),
            Some(SessionStatement::Rollback)
        );
        assert_eq!(kind("COMMIT WORK AND CHAIN"), Some(SessionStatement::Chain));
        assert_eq!(
            kind("ROLLBACK TRANSACTION AND CHAIN"),
            Some(SessionStatement::Chain)
        );
    }

    #[test]
    fn a_transaction_scoped_set_is_no_session_setting_and_use_database_is() {
        for sql in [
            "SET LOCAL x = 1",
            "SET TRANSACTION ISOLATION LEVEL SERIALIZABLE",
            "SET CONSTRAINTS ALL DEFERRED",
        ] {
            assert_eq!(kind(sql), None, "{sql}");
        }
        assert_eq!(kind("SET x = 1"), Some(SessionStatement::Setting));
        assert_eq!(kind("USE DATABASE d2"), Some(SessionStatement::Setting));
    }
}
