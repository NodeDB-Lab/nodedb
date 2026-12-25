// SPDX-License-Identifier: BUSL-1.1

//! Procedural SQL tokenizer.
//!
//! Splits procedural SQL text into a stream of tokens. SQL expressions
//! between procedural keywords are captured as opaque `SqlFragment` tokens
//! — DataFusion parses them later during compilation.

use super::error::ProceduralError;
use crate::control::sql_dispatch::leading::{read_leading_word, skip_ws_and_comments};

/// A token in the procedural SQL stream.
#[derive(Debug, Clone, PartialEq)]
pub enum Token {
    // ── Block delimiters ──
    Begin,
    End,

    // ── Control flow ──
    If,
    Then,
    Elsif,
    Else,
    EndIf, // "END IF"
    Loop,
    EndLoop, // "END LOOP"
    While,
    For,
    In,
    Reverse,
    DotDot, // ".."
    Break,
    Continue,

    // ── Declarations ──
    Declare,
    /// `:=` assignment operator.
    Assign,

    // ── Return ──
    Return,
    ReturnQuery, // "RETURN QUERY"

    // ── Error handling ──
    Raise,
    Notice,
    Warning,
    Exception,

    // ── DML (detected for rejection in function bodies) ──
    Insert,
    Update,
    Delete,
    Commit,
    Rollback,
    Savepoint,
    Release,
    To,

    // ── Structure ──
    Semicolon,

    /// An identifier (variable name, type name, etc.).
    Ident(String),

    /// A SQL expression fragment — everything between procedural keywords.
    /// Contains raw SQL text that DataFusion will parse.
    SqlFragment(String),

    /// A string literal ('...').
    StringLit(String),

    /// A numeric literal.
    NumberLit(String),
}

impl Token {
    /// Whether this token is a `--` or `/* */` comment.
    pub fn is_comment(&self) -> bool {
        matches!(self, Token::SqlFragment(text) if text.starts_with("--") || text.starts_with("/*"))
    }
}

/// The tokens of one source text, each with its byte span in that text.
///
/// A parser reads the tokens through `Deref`. It takes the SQL a statement or
/// expression covers from the source through [`TokenStream::source_of`], so
/// the SQL keeps its original spelling. Rejoining the tokens will split
/// multi-character operators (`>=`, `||`, `::`) and re-space every literal.
#[derive(Debug)]
pub struct TokenStream<'a> {
    source: &'a str,
    tokens: Vec<Token>,
    spans: Vec<std::ops::Range<usize>>,
}

impl<'a> TokenStream<'a> {
    /// The source text from the start of token `first` to the end of token
    /// `last`, both included. `None` when either index is out of range or
    /// `last` precedes `first`.
    pub fn source_of(&self, first: usize, last: usize) -> Option<&'a str> {
        let start = self.spans.get(first)?.start;
        let end = self.spans.get(last)?.end;
        self.source.get(start..end)
    }
}

impl std::ops::Deref for TokenStream<'_> {
    type Target = [Token];

    fn deref(&self) -> &[Token] {
        &self.tokens
    }
}

/// Tokenize procedural SQL text into a token stream.
///
/// The tokenizer is keyword-aware: it recognizes procedural keywords and
/// captures everything else as `SqlFragment` tokens. String literals are
/// preserved (not split on keywords inside strings). Each token keeps its
/// byte span in `input`.
pub fn tokenize(input: &str) -> Result<TokenStream<'_>, ProceduralError> {
    let mut tokens = Vec::new();
    let mut spans: Vec<std::ops::Range<usize>> = Vec::new();
    let bytes = input.as_bytes();
    let len = bytes.len();
    let mut i = 0;
    let mut token_start = 0;

    while i < len {
        // Each branch below pushes at most one token and moves `i` past it,
        // so the token an iteration pushed spans `token_start..i` at the top
        // of the next iteration.
        if spans.len() < tokens.len() {
            spans.push(token_start..i);
        }

        // Skip whitespace.
        if bytes[i].is_ascii_whitespace() {
            i += 1;
            continue;
        }
        token_start = i;

        // Opaque SQL regions must not surface procedural keywords.
        if bytes[i] == b'"' {
            let end = consume_quoted(input, i, b'"');
            tokens.push(Token::SqlFragment(input[i..end].to_string()));
            i = end;
            continue;
        }
        if bytes[i] == b'$'
            && let Some(end) = consume_dollar_quote(input, i)?
        {
            tokens.push(Token::SqlFragment(input[i..end].to_string()));
            i = end;
            continue;
        }
        if i + 1 < len && bytes[i] == b'-' && bytes[i + 1] == b'-' {
            let end = input[i..].find('\n').map_or(len, |offset| i + offset + 1);
            tokens.push(Token::SqlFragment(input[i..end].to_string()));
            i = end;
            continue;
        }
        if i + 1 < len && bytes[i] == b'/' && bytes[i + 1] == b'*' {
            let end = consume_block_comment(input, i);
            tokens.push(Token::SqlFragment(input[i..end].to_string()));
            i = end;
            continue;
        }

        // Semicolon.
        if bytes[i] == b';' {
            tokens.push(Token::Semicolon);
            i += 1;
            continue;
        }

        // `:=` assignment.
        if i + 1 < len && bytes[i] == b':' && bytes[i + 1] == b'=' {
            tokens.push(Token::Assign);
            i += 2;
            continue;
        }

        // `..` range operator.
        if i + 1 < len && bytes[i] == b'.' && bytes[i + 1] == b'.' {
            tokens.push(Token::DotDot);
            i += 2;
            continue;
        }

        // String literal.
        if bytes[i] == b'\'' {
            let (lit, end) = read_string_literal(input, i)?;
            tokens.push(Token::StringLit(lit));
            i = end;
            continue;
        }

        // Number literal.
        if bytes[i].is_ascii_digit() {
            let start = i;
            while i < len {
                if bytes[i].is_ascii_digit() {
                    i += 1;
                } else if bytes[i] == b'.' {
                    // Check for `..` (range operator) — don't consume the dot.
                    if i + 1 < len && bytes[i + 1] == b'.' {
                        break;
                    }
                    i += 1;
                } else {
                    break;
                }
            }
            tokens.push(Token::NumberLit(input[start..i].to_string()));
            continue;
        }

        // Identifier or keyword. Bare identifiers follow the shared SQL
        // grammar: Unicode alphabetic/underscore start, then Unicode
        // alphanumeric/underscore/dollar continuation.
        if input[i..].chars().next().is_some_and(is_identifier_start) {
            let start = i;
            i = consume_identifier(input, i);
            let word = &input[start..i];
            let upper = word.to_uppercase();

            // Check for two-word keywords by peeking ahead.
            if let Some(two_word) = peek_two_word_keyword(&upper, input, i) {
                match two_word.0 {
                    "END IF" => {
                        tokens.push(Token::EndIf);
                        i = two_word.1;
                        continue;
                    }
                    "END LOOP" => {
                        tokens.push(Token::EndLoop);
                        i = two_word.1;
                        continue;
                    }
                    "RETURN QUERY" => {
                        tokens.push(Token::ReturnQuery);
                        i = two_word.1;
                        continue;
                    }
                    _ => {}
                }
            }

            match upper.as_str() {
                "BEGIN" => tokens.push(Token::Begin),
                "END" => tokens.push(Token::End),
                "IF" => tokens.push(Token::If),
                "THEN" => tokens.push(Token::Then),
                "ELSIF" | "ELSEIF" => tokens.push(Token::Elsif),
                "ELSE" => tokens.push(Token::Else),
                "LOOP" => tokens.push(Token::Loop),
                "WHILE" => tokens.push(Token::While),
                "FOR" => tokens.push(Token::For),
                "IN" => tokens.push(Token::In),
                "REVERSE" => tokens.push(Token::Reverse),
                "BREAK" | "EXIT" => tokens.push(Token::Break),
                "CONTINUE" => tokens.push(Token::Continue),
                "DECLARE" => tokens.push(Token::Declare),
                "RETURN" => tokens.push(Token::Return),
                "RAISE" => tokens.push(Token::Raise),
                "NOTICE" => tokens.push(Token::Notice),
                "WARNING" => tokens.push(Token::Warning),
                "EXCEPTION" => tokens.push(Token::Exception),
                "INSERT" => tokens.push(Token::Insert),
                "UPDATE" => tokens.push(Token::Update),
                "DELETE" => tokens.push(Token::Delete),
                "COMMIT" => tokens.push(Token::Commit),
                "ROLLBACK" => tokens.push(Token::Rollback),
                "SAVEPOINT" => tokens.push(Token::Savepoint),
                "RELEASE" => tokens.push(Token::Release),
                "TO" => tokens.push(Token::To),
                _ => tokens.push(Token::Ident(word.to_string())),
            }
            continue;
        }

        // Any other character — collect as part of a SQL fragment.
        // This handles operators, parens, etc.
        let Some(ch) = input[i..].chars().next() else {
            break;
        };
        tokens.push(Token::Ident(ch.to_string()));
        i += ch.len_utf8();
    }
    if spans.len() < tokens.len() {
        spans.push(token_start..i);
    }

    Ok(TokenStream {
        source: input,
        tokens,
        spans,
    })
}

/// Read a single-quoted string literal, handling escaped quotes ('').
fn consume_quoted(input: &str, start: usize, quote: u8) -> usize {
    let bytes = input.as_bytes();
    let mut cursor = start + 1;
    while cursor < bytes.len() {
        if bytes[cursor] == quote {
            cursor += 1;
            if bytes.get(cursor) != Some(&quote) {
                return cursor;
            }
            cursor += 1;
        } else {
            cursor += input[cursor..].chars().next().map_or(1, char::len_utf8);
        }
    }
    input.len()
}

fn consume_block_comment(input: &str, start: usize) -> usize {
    let bytes = input.as_bytes();
    let mut cursor = start + 2;
    let mut depth = 1usize;
    while cursor + 1 < bytes.len() {
        match (bytes[cursor], bytes[cursor + 1]) {
            (b'/', b'*') => {
                depth += 1;
                cursor += 2;
            }
            (b'*', b'/') => {
                depth -= 1;
                cursor += 2;
                if depth == 0 {
                    return cursor;
                }
            }
            _ => cursor += input[cursor..].chars().next().map_or(1, char::len_utf8),
        }
    }
    input.len()
}

fn consume_dollar_quote(input: &str, start: usize) -> Result<Option<usize>, ProceduralError> {
    let rest = &input[start..];
    let Some(close) = rest[1..].find('$').map(|offset| offset + 1) else {
        return Ok(None);
    };
    let tag = &rest[..=close];
    let tag_body = &tag[1..tag.len() - 1];
    if !tag_body.is_empty()
        && (!tag_body
            .chars()
            .next()
            .is_some_and(|ch| ch == '_' || ch.is_alphabetic())
            || !tag_body.chars().all(|ch| ch == '_' || ch.is_alphanumeric()))
    {
        return Ok(None);
    }
    let body_start = start + tag.len();
    input[body_start..]
        .find(tag)
        .map(|offset| Some(body_start + offset + tag.len()))
        .ok_or_else(|| ProceduralError::tokenize("unterminated dollar-quoted string"))
}

fn is_identifier_start(ch: char) -> bool {
    ch == '_' || ch.is_alphabetic()
}

fn is_identifier_continue(ch: char) -> bool {
    ch == '_' || ch == '$' || ch.is_alphanumeric()
}

fn consume_identifier(input: &str, start: usize) -> usize {
    input[start..]
        .char_indices()
        .find_map(|(offset, ch)| {
            (offset > 0 && !is_identifier_continue(ch)).then_some(start + offset)
        })
        .unwrap_or(input.len())
}

fn read_string_literal(input: &str, start: usize) -> Result<(String, usize), ProceduralError> {
    let bytes = input.as_bytes();
    let mut i = start + 1; // skip opening quote
    let mut result = String::new();

    while i < bytes.len() {
        if bytes[i] == b'\'' {
            // Check for escaped quote ('').
            if i + 1 < bytes.len() && bytes[i + 1] == b'\'' {
                result.push('\'');
                i += 2;
            } else {
                // End of string literal.
                return Ok((result, i + 1));
            }
        } else {
            let Some(ch) = input[i..].chars().next() else {
                break;
            };
            result.push(ch);
            i += ch.len_utf8();
        }
    }
    Err(ProceduralError::tokenize("unterminated string literal"))
}

/// Check if the current word + next word form a two-word keyword.
/// Returns (keyword, position_after_second_word) if matched.
fn peek_two_word_keyword(
    first_upper: &str,
    input: &str,
    after_first: usize,
) -> Option<(&'static str, usize)> {
    let bytes = input.as_bytes();
    let mut j = after_first;

    // Skip whitespace between words.
    while j < bytes.len() && bytes[j].is_ascii_whitespace() {
        j += 1;
    }

    // Read next word.
    if j >= bytes.len() || !(bytes[j].is_ascii_alphabetic() || bytes[j] == b'_') {
        return None;
    }
    let start = j;
    while j < bytes.len() && (bytes[j].is_ascii_alphanumeric() || bytes[j] == b'_') {
        j += 1;
    }
    let second_upper = input[start..j].to_uppercase();

    match (first_upper, second_upper.as_str()) {
        ("END", "IF") => Some(("END IF", j)),
        ("END", "LOOP") => Some(("END LOOP", j)),
        ("RETURN", "QUERY") => {
            let rest = skip_ws_and_comments(&input[j..]);
            let starts_query = rest.starts_with('(')
                || read_leading_word(rest).is_some_and(|(word, _)| starts_statement(word));
            starts_query.then_some(("RETURN QUERY", j))
        }
        _ => None,
    }
}

/// Whether `word` opens a statement that `RETURN QUERY` can carry. After any
/// other word, `query` is a variable in the expression `RETURN` answers.
fn starts_statement(word: &str) -> bool {
    [
        "SELECT", "WITH", "VALUES", "TABLE", "MATCH", "GRAPH", "SEARCH", "SHOW", "DESCRIBE",
        "EXPLAIN", "INSERT", "UPSERT", "UPDATE", "DELETE", "MERGE", "CALL", "EXECUTE",
    ]
    .iter()
    .any(|opener| word.eq_ignore_ascii_case(opener))
}

#[cfg(test)]
#[path = "tokenizer_tests.rs"]
mod tests;
