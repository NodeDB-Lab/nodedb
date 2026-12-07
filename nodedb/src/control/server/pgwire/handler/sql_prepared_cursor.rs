// SPDX-License-Identifier: BUSL-1.1

//! Character-boundary SQL scanner primitives for `PREPARE` / `EXECUTE` / `DEALLOCATE`.

use pgwire::error::PgWireResult;

use crate::control::server::pgwire::types::sqlstate_error;

/// A parsed SQL identifier with quoting metadata.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct ParsedIdent {
    pub value: String,
    pub quoted: bool,
}

pub(super) fn syntax_error(message: &str) -> pgwire::error::PgWireError {
    sqlstate_error("42601", message)
}

pub(super) fn is_ident_start(ch: char) -> bool {
    ch == '_' || ch.is_alphabetic()
}

pub(super) fn is_ident_cont(ch: char) -> bool {
    ch == '_' || ch == '$' || ch.is_alphanumeric()
}

/// Cursor over a SQL string that advances strictly on UTF-8 character boundaries.
pub(super) struct SqlCursor<'a> {
    pub src: &'a str,
    pub pos: usize,
}

impl<'a> SqlCursor<'a> {
    pub(super) fn new(src: &'a str) -> Self {
        Self { src, pos: 0 }
    }

    pub(super) fn rest(&self) -> &'a str {
        &self.src[self.pos..]
    }

    pub(super) fn peek_char(&self) -> Option<char> {
        self.rest().chars().next()
    }

    pub(super) fn skip_ws_and_comments(&mut self) -> PgWireResult<()> {
        loop {
            while let Some(ch) = self.peek_char() {
                if ch.is_whitespace() {
                    self.pos += ch.len_utf8();
                } else {
                    break;
                }
            }
            if self.rest().starts_with("--") {
                self.pos += 2;
                while let Some(ch) = self.peek_char() {
                    self.pos += ch.len_utf8();
                    if ch == '\n' {
                        break;
                    }
                }
                continue;
            }
            if self.rest().starts_with("/*") {
                self.pos += 2;
                let mut depth = 1usize;
                while depth > 0 {
                    if self.rest().starts_with("/*") {
                        self.pos += 2;
                        depth += 1;
                    } else if self.rest().starts_with("*/") {
                        self.pos += 2;
                        depth -= 1;
                    } else if let Some(ch) = self.peek_char() {
                        self.pos += ch.len_utf8();
                    } else {
                        return Err(syntax_error("unterminated block comment"));
                    }
                }
                continue;
            }
            break;
        }
        Ok(())
    }

    pub(super) fn parse_ident(&mut self, context: &str) -> PgWireResult<ParsedIdent> {
        self.skip_ws_and_comments()?;
        if self.rest().starts_with('"') {
            self.pos += 1;
            let mut value = String::new();
            loop {
                let Some(ch) = self.peek_char() else {
                    return Err(syntax_error("unterminated quoted identifier"));
                };
                self.pos += ch.len_utf8();
                if ch == '"' {
                    if self.rest().starts_with('"') {
                        self.pos += 1;
                        value.push('"');
                    } else {
                        break;
                    }
                } else {
                    value.push(ch);
                }
            }
            if value.is_empty() {
                return Err(syntax_error(
                    "zero-length delimited identifier at or near \"\"\"\"",
                ));
            }
            return Ok(ParsedIdent {
                value,
                quoted: true,
            });
        }

        let start = self.pos;
        let Some(first) = self.peek_char() else {
            return Err(syntax_error(context));
        };
        if !is_ident_start(first) {
            return Err(syntax_error(context));
        }
        self.pos += first.len_utf8();
        while let Some(ch) = self.peek_char() {
            if is_ident_cont(ch) {
                self.pos += ch.len_utf8();
            } else {
                break;
            }
        }
        let raw = &self.src[start..self.pos];
        Ok(ParsedIdent {
            value: raw.to_lowercase(),
            quoted: false,
        })
    }

    pub(super) fn expect_keyword(&mut self, kw_lower: &str, err_msg: &str) -> PgWireResult<()> {
        let ident = self.parse_ident(err_msg)?;
        if ident.quoted || ident.value != kw_lower {
            return Err(syntax_error(err_msg));
        }
        Ok(())
    }

    pub(super) fn expect_end_after_optional_semicolon(
        &mut self,
        err_msg: &str,
    ) -> PgWireResult<()> {
        self.skip_ws_and_comments()?;
        if self.peek_char() == Some(';') {
            self.pos += 1;
            self.skip_ws_and_comments()?;
        }
        if !self.rest().is_empty() {
            return Err(syntax_error(err_msg));
        }
        Ok(())
    }

    pub(super) fn skip_single_quoted(&mut self, escape_backslash: bool) -> PgWireResult<()> {
        // Opening `'` already at `self.pos`.
        self.pos += 1;
        while let Some(ch) = self.peek_char() {
            self.pos += ch.len_utf8();
            if escape_backslash && ch == '\\' {
                if let Some(next) = self.peek_char() {
                    self.pos += next.len_utf8();
                } else {
                    return Err(syntax_error("unterminated quoted string"));
                }
            } else if ch == '\'' {
                if self.rest().starts_with('\'') {
                    self.pos += 1;
                } else {
                    return Ok(());
                }
            }
        }
        Err(syntax_error("unterminated quoted string"))
    }

    pub(super) fn skip_double_quoted(&mut self) -> PgWireResult<()> {
        self.pos += 1;
        while let Some(ch) = self.peek_char() {
            self.pos += ch.len_utf8();
            if ch == '"' {
                if self.rest().starts_with('"') {
                    self.pos += 1;
                } else {
                    return Ok(());
                }
            }
        }
        Err(syntax_error("unterminated quoted identifier"))
    }

    pub(super) fn try_skip_dollar_quoted(&mut self) -> PgWireResult<bool> {
        let rest = self.rest();
        if !rest.starts_with('$') {
            return Ok(false);
        }
        let mut chars = rest.char_indices();
        chars.next(); // `$`
        let mut end_tag = None;
        let mut first = true;
        for (idx, ch) in chars {
            if ch == '$' {
                end_tag = Some(idx + 1);
                break;
            }
            let valid = if first {
                ch.is_alphabetic() || ch == '_'
            } else {
                ch.is_alphanumeric() || ch == '_'
            };
            if !valid {
                return Ok(false);
            }
            first = false;
        }
        let Some(tag_len) = end_tag else {
            return Ok(false);
        };
        let tag = &rest[..tag_len];
        let body_start = self.pos + tag_len;
        let Some(close_rel) = self.src[body_start..].find(tag) else {
            return Err(syntax_error("unterminated dollar-quoted string"));
        };
        self.pos = body_start + close_rel + tag_len;
        Ok(true)
    }
}
