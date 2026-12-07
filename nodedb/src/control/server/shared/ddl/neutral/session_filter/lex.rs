// SPDX-License-Identifier: BUSL-1.1

//! Tokenizer for `SHOW SESSIONS` clauses and expressions.

use nodedb_types::error::sqlstate;

use super::super::super::result::DdlError;
use super::ast::ddl_err;

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum Token {
    Word { text: String, quoted: bool },
    SingleQuoted(String),
    Op(&'static str),
    LParen,
    RParen,
    Semi,
}

impl Token {
    pub(super) fn is_kw(&self, kw: &str) -> bool {
        matches!(self, Self::Word { text, quoted: false } if text.eq_ignore_ascii_case(kw))
    }
}

pub(super) fn tokenize(input: &str) -> Result<Vec<Token>, DdlError> {
    let mut tokens = Vec::new();
    let mut chars = input.chars().peekable();
    while let Some(&ch) = chars.peek() {
        if ch.is_whitespace() {
            chars.next();
            continue;
        }
        match ch {
            '(' => {
                chars.next();
                tokens.push(Token::LParen);
            }
            ')' => {
                chars.next();
                tokens.push(Token::RParen);
            }
            ';' => {
                chars.next();
                tokens.push(Token::Semi);
            }
            '\'' => tokens.push(Token::SingleQuoted(read_quoted(&mut chars, '\'')?)),
            '"' => tokens.push(Token::Word {
                text: read_quoted(&mut chars, '"')?,
                quoted: true,
            }),
            '=' => {
                chars.next();
                tokens.push(Token::Op("="));
            }
            '!' => {
                chars.next();
                if chars.next_if_eq(&'=').is_none() {
                    return Err(ddl_err(
                        sqlstate::SYNTAX_ERROR,
                        "unexpected '!' in SHOW SESSIONS",
                    ));
                }
                tokens.push(Token::Op("!="));
            }
            '<' => {
                chars.next();
                if chars.next_if_eq(&'=').is_some() {
                    tokens.push(Token::Op("<="));
                } else if chars.next_if_eq(&'>').is_some() {
                    tokens.push(Token::Op("<>"));
                } else {
                    tokens.push(Token::Op("<"));
                }
            }
            '>' => {
                chars.next();
                if chars.next_if_eq(&'=').is_some() {
                    tokens.push(Token::Op(">="));
                } else {
                    tokens.push(Token::Op(">"));
                }
            }
            _ => {
                let mut text = String::new();
                while let Some(&c) = chars.peek() {
                    if c.is_whitespace()
                        || matches!(c, '(' | ')' | ';' | '\'' | '"' | '=' | '!' | '<' | '>')
                    {
                        break;
                    }
                    text.push(c);
                    chars.next();
                }
                tokens.push(Token::Word {
                    text,
                    quoted: false,
                });
            }
        }
    }
    Ok(tokens)
}

fn read_quoted(
    chars: &mut std::iter::Peekable<std::str::Chars<'_>>,
    quote: char,
) -> Result<String, DdlError> {
    chars.next();
    let mut out = String::new();
    while let Some(c) = chars.next() {
        if c == quote {
            if chars.next_if_eq(&quote).is_some() {
                out.push(quote);
            } else {
                return Ok(out);
            }
        } else {
            out.push(c);
        }
    }
    Err(ddl_err(
        sqlstate::SYNTAX_ERROR,
        "unterminated quoted string in SHOW SESSIONS",
    ))
}
