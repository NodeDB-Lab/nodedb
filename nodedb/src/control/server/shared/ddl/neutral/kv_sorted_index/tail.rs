// SPDX-License-Identifier: BUSL-1.1

//! The clauses of `CREATE SORTED INDEX` after the sort column list:
//!
//! ```text
//! KEY key_col
//!   [WINDOW {DAILY | WEEKLY | MONTHLY} [ON ts_col]]
//!   [WINDOW CUSTOM START bound END bound [ON ts_col]]
//! ```
//!
//! Identifiers keep their quoting, so a quoted mixed-case column resolves
//! the same way the sort column list resolves it. A bound is integer
//! milliseconds since the Unix epoch or an ISO 8601 instant.

use nodedb_types::NdbDateTime;

use super::super::super::result::DdlError;
use super::parse::ddl_err;
use crate::control::server::shared::ddl::sql_parse::parse_ident_token;

/// The timestamp column a window reads when the clause names none.
const DEFAULT_TIMESTAMP_COLUMN: &str = "updated_at";

/// The parsed clauses after the sort column list.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct IndexTail {
    pub key_column: String,
    pub window: WindowClause,
}

/// A parsed `WINDOW` clause, in the shape `RegisterSortedIndex` carries.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct WindowClause {
    /// `none`, `daily`, `weekly`, `monthly` or `custom`.
    pub window_type: String,
    /// Empty when `window_type` is `none`.
    pub timestamp_column: String,
    /// Custom windows only: the half-open range `[start_ms, end_ms)`.
    pub start_ms: u64,
    pub end_ms: u64,
}

impl WindowClause {
    fn none() -> Self {
        Self {
            window_type: "none".into(),
            timestamp_column: String::new(),
            start_ms: 0,
            end_ms: 0,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum Token<'a> {
    /// A bare word or a double-quoted identifier, quotes kept.
    Word(&'a str),
    /// A single-quoted string literal, unescaped.
    Literal(String),
}

impl Token<'_> {
    fn is_keyword(&self, keyword: &str) -> bool {
        matches!(self, Token::Word(word) if word.eq_ignore_ascii_case(keyword))
    }

    fn describe(&self) -> String {
        match self {
            Token::Word(word) => (*word).to_string(),
            Token::Literal(text) => format!("'{text}'"),
        }
    }
}

/// Parse the text after the sort column list's closing parenthesis.
///
/// `sort_columns` are the parsed sort columns. A window timestamp column must
/// be one of them.
pub(super) fn parse_index_tail(
    text: &str,
    sort_columns: &[(String, String)],
) -> Result<IndexTail, DdlError> {
    let tokens = tokenize(text)?;
    let (key_column, rest) = match tokens.as_slice() {
        [key, Token::Word(name), tail @ ..] if key.is_keyword("KEY") => {
            (parse_ident_token(name)?, tail)
        }
        _ => {
            return Err(ddl_err(
                "42601",
                "missing KEY clause: expected KEY <column>",
            ));
        }
    };

    let window = match rest {
        [] => WindowClause::none(),
        [window, tail @ ..] if window.is_keyword("WINDOW") => parse_window(tail)?,
        [other, ..] => {
            return Err(ddl_err(
                "42601",
                format!("unexpected '{}' after KEY {key_column}", other.describe()),
            ));
        }
    };

    if window.window_type != "none"
        && !sort_columns
            .iter()
            .any(|(name, _)| *name == window.timestamp_column)
    {
        return Err(ddl_err(
            "42601",
            format!(
                "WINDOW timestamp column '{}' must be one of the sort columns",
                window.timestamp_column
            ),
        ));
    }

    Ok(IndexTail { key_column, window })
}

fn parse_window(tokens: &[Token<'_>]) -> Result<WindowClause, DdlError> {
    let (kind, rest) = match tokens {
        [Token::Word(kind), rest @ ..] => (kind.to_ascii_lowercase(), rest),
        [other, ..] => return Err(unknown_window(&other.describe())),
        [] => return Err(ddl_err("42601", "WINDOW requires a window type")),
    };
    match kind.as_str() {
        "daily" | "weekly" | "monthly" => {
            let timestamp_column = match rest {
                [] => DEFAULT_TIMESTAMP_COLUMN.to_string(),
                [on, Token::Word(column)] if on.is_keyword("ON") => parse_ident_token(column)?,
                [other, ..] => return Err(unexpected_in_window(other)),
            };
            Ok(WindowClause {
                window_type: kind,
                timestamp_column,
                start_ms: 0,
                end_ms: 0,
            })
        }
        "custom" => parse_custom_window(rest),
        _ => Err(unknown_window(&kind)),
    }
}

/// `START bound END bound [ON ts_col]`, each clause at most once, any order.
fn parse_custom_window(mut rest: &[Token<'_>]) -> Result<WindowClause, DdlError> {
    let mut start_ms = None;
    let mut end_ms = None;
    let mut timestamp_column = None;
    while let [keyword, value, tail @ ..] = rest {
        let duplicate = if keyword.is_keyword("START") {
            start_ms.replace(parse_bound(value)?).is_some()
        } else if keyword.is_keyword("END") {
            end_ms.replace(parse_bound(value)?).is_some()
        } else if keyword.is_keyword("ON") {
            let Token::Word(column) = value else {
                return Err(unexpected_in_window(value));
            };
            timestamp_column
                .replace(parse_ident_token(column)?)
                .is_some()
        } else {
            return Err(unexpected_in_window(keyword));
        };
        if duplicate {
            return Err(ddl_err(
                "42601",
                format!("WINDOW CUSTOM repeats '{}'", keyword.describe()),
            ));
        }
        rest = tail;
    }
    if let [dangling] = rest {
        return Err(ddl_err(
            "42601",
            format!("WINDOW CUSTOM '{}' has no value", dangling.describe()),
        ));
    }

    let (Some(start_ms), Some(end_ms)) = (start_ms, end_ms) else {
        return Err(ddl_err("42601", "WINDOW CUSTOM requires START and END"));
    };
    if end_ms <= start_ms {
        return Err(ddl_err(
            "42601",
            format!("WINDOW CUSTOM END ({end_ms} ms) must be after START ({start_ms} ms)"),
        ));
    }
    Ok(WindowClause {
        window_type: "custom".into(),
        timestamp_column: timestamp_column.unwrap_or_else(|| DEFAULT_TIMESTAMP_COLUMN.into()),
        start_ms,
        end_ms,
    })
}

/// Integer milliseconds since the Unix epoch, or an ISO 8601 instant at or
/// after the epoch.
fn parse_bound(token: &Token<'_>) -> Result<u64, DdlError> {
    let text = match token {
        Token::Word(word) => *word,
        Token::Literal(text) => text.as_str(),
    };
    if let Ok(ms) = text.trim().parse::<u64>() {
        return Ok(ms);
    }
    NdbDateTime::parse(text)
        .and_then(|instant| u64::try_from(instant.unix_millis()).ok())
        .ok_or_else(|| {
            ddl_err(
                "42601",
                format!(
                    "invalid WINDOW CUSTOM bound {}: expected milliseconds since the Unix \
                     epoch or an ISO 8601 instant at or after 1970-01-01",
                    token.describe()
                ),
            )
        })
}

fn unknown_window(kind: &str) -> DdlError {
    ddl_err(
        "42601",
        format!("unknown WINDOW type '{kind}', expected DAILY, WEEKLY, MONTHLY or CUSTOM"),
    )
}

fn unexpected_in_window(token: &Token<'_>) -> DdlError {
    ddl_err(
        "42601",
        format!("unexpected '{}' in WINDOW clause", token.describe()),
    )
}

/// Split `text` into words, double-quoted identifiers and single-quoted
/// literals. A trailing `;` ends the statement.
fn tokenize(text: &str) -> Result<Vec<Token<'_>>, DdlError> {
    let mut tokens = Vec::new();
    let mut rest = text.trim_start();
    while let Some(first) = rest.chars().next() {
        let consumed = match first {
            ';' => {
                if !rest[1..].trim().is_empty() {
                    return Err(ddl_err(
                        "42601",
                        format!("unexpected text after ';': {}", rest[1..].trim()),
                    ));
                }
                break;
            }
            '\'' => {
                let (literal, len) = quoted(rest, '\'')?;
                tokens.push(Token::Literal(literal));
                len
            }
            '"' => {
                let (_, len) = quoted(rest, '"')?;
                tokens.push(Token::Word(&rest[..len]));
                len
            }
            _ => {
                let len = rest
                    .find(|c: char| c.is_whitespace() || c == ';')
                    .unwrap_or(rest.len());
                tokens.push(Token::Word(&rest[..len]));
                len
            }
        };
        rest = rest[consumed..].trim_start();
    }
    Ok(tokens)
}

/// The unescaped body of the quoted token at the start of `text`, and the
/// token's byte length. A doubled quote inside is one quote.
fn quoted(text: &str, quote: char) -> Result<(String, usize), DdlError> {
    let mut body = String::new();
    let mut chars = text.char_indices().skip(1).peekable();
    while let Some((at, ch)) = chars.next() {
        if ch != quote {
            body.push(ch);
            continue;
        }
        if chars.peek().is_some_and(|&(_, next)| next == quote) {
            body.push(quote);
            chars.next();
            continue;
        }
        return Ok((body, at + ch.len_utf8()));
    }
    Err(ddl_err(
        "42601",
        format!("unterminated quoted text: {text}"),
    ))
}

#[cfg(test)]
#[path = "tail_tests.rs"]
mod tests;
