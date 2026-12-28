// SPDX-License-Identifier: Apache-2.0

//! Left-to-right clause reader for the graph DSL.
//!
//! A statement parser reads its clauses in source order. A clause keyword is
//! matched only at a clause position, and its value is read from the tokens
//! right after it. A token at a clause position that names no clause of the
//! statement is a parse error, so a misspelled keyword never falls back to
//! the clause default. A clause given twice is a parse error.

use super::super::graph_types::{GraphDirection, GraphEdgeId, GraphProperties};
use super::tokenizer::Tok;
use crate::error::SqlError;
use crate::types_expr::SqlValue;
use crate::valid_time::ClauseValue;

pub(super) struct Cursor<'t, 'a> {
    toks: &'t [Tok<'a>],
    pos: usize,
    statement: &'static str,
}

impl<'t, 'a> Cursor<'t, 'a> {
    /// A cursor over `toks` after its `command_words` (2 for `GRAPH TRAVERSE`).
    pub(super) fn new(toks: &'t [Tok<'a>], statement: &'static str, command_words: usize) -> Self {
        Self {
            toks,
            pos: command_words.min(toks.len()),
            statement,
        }
    }

    /// The statement name error messages use, such as `GRAPH TRAVERSE`.
    pub(super) fn statement(&self) -> &'static str {
        self.statement
    }

    /// The index of the next token that is not a `,`. A comma outside a
    /// list carries no meaning, so every read but a list item skips it.
    fn head(&self) -> usize {
        let mut index = self.pos;
        while matches!(self.toks.get(index), Some(Tok::Comma)) {
            index += 1;
        }
        index
    }

    fn peek(&self) -> Option<&'t Tok<'a>> {
        let toks: &'t [Tok<'a>] = self.toks;
        toks.get(self.head())
    }

    /// Step past the token `peek` returned.
    fn advance(&mut self) {
        self.pos = self.head() + 1;
    }

    /// The next clause keyword, upper-cased. `None` at the end of the
    /// statement. A string, identifier, object or list at a clause position
    /// is refused.
    pub(super) fn next_clause(&mut self) -> Result<Option<String>, SqlError> {
        match self.peek() {
            None => Ok(None),
            Some(Tok::Word(word)) => {
                self.advance();
                Ok(Some(word.to_ascii_uppercase()))
            }
            Some(other) => Err(self.unexpected(other)),
        }
    }

    /// The error for the keyword `next_clause` returned last, when the
    /// statement has no such clause.
    pub(super) fn unknown_clause(&self) -> SqlError {
        match self
            .pos
            .checked_sub(1)
            .and_then(|index| self.toks.get(index))
        {
            Some(tok) => self.unexpected(tok),
            None => parse_error(format!("unexpected end of {}", self.statement)),
        }
    }

    /// Consume the next token when it is the bare word `keyword`.
    pub(super) fn eat_keyword(&mut self, keyword: &str) -> bool {
        let hit =
            matches!(self.peek(), Some(Tok::Word(word)) if word.eq_ignore_ascii_case(keyword));
        if hit {
            self.advance();
        }
        hit
    }

    /// Consume the next token when it is a single-quoted string literal.
    pub(super) fn eat_quoted(&mut self) -> Option<String> {
        let text = match self.peek() {
            Some(Tok::Quoted(text)) => text.clone().into_owned(),
            _ => return None,
        };
        self.advance();
        Some(text)
    }

    /// A node, collection or label: a quoted string, a quoted identifier, or
    /// a bare word.
    pub(super) fn value(&mut self, clause: &str) -> Result<String, SqlError> {
        let value = match self.peek() {
            Some(Tok::Quoted(text) | Tok::Ident(text)) => text.clone().into_owned(),
            Some(Tok::Word(word)) if word.eq_ignore_ascii_case("NULL") => {
                return Err(parse_error(format!(
                    "{clause} must not be NULL — quote 'NULL' if you mean the literal text"
                )));
            }
            Some(Tok::Word(word)) => (*word).to_string(),
            other => {
                return Err(parse_error(format!(
                    "{clause} needs a value — found {}",
                    describe_opt(other)
                )));
            }
        };
        self.advance();
        Ok(value)
    }

    /// A bare word.
    pub(super) fn word(&mut self, clause: &str) -> Result<&'a str, SqlError> {
        match self.peek() {
            Some(Tok::Word(word)) => {
                self.advance();
                Ok(*word)
            }
            other => Err(parse_error(format!(
                "{clause} needs a word — found {}",
                describe_opt(other)
            ))),
        }
    }

    pub(super) fn usize(&mut self, clause: &str) -> Result<usize, SqlError> {
        let text = self.number_text(clause, "a non-negative integer")?;
        text.parse().map_err(|_| {
            parse_error(format!(
                "{clause} must be a non-negative integer — found '{text}'"
            ))
        })
    }

    pub(super) fn f64(&mut self, clause: &str) -> Result<f64, SqlError> {
        let text = self.number_text(clause, "a number")?;
        let value: f64 = text
            .parse()
            .map_err(|_| parse_error(format!("{clause} must be a number — found '{text}'")))?;
        if !value.is_finite() {
            return Err(parse_error(format!(
                "{clause} must be a finite number — found '{text}'"
            )));
        }
        Ok(value)
    }

    /// An `ID` clause value on `GRAPH INSERT EDGE`: bare `AUTO` (unique
    /// generated ID) or an explicit key (`'...'`, `"..."`, or a bare word).
    pub(super) fn edge_id_spec(&mut self) -> Result<GraphEdgeId, SqlError> {
        let spec = match self.peek() {
            Some(Tok::Word(word)) if word.eq_ignore_ascii_case("AUTO") => GraphEdgeId::Auto,
            Some(Tok::Word(word)) if word.eq_ignore_ascii_case("NULL") => {
                return Err(parse_error(
                    "ID must not be NULL — quote 'NULL' if you mean the literal text".to_owned(),
                ));
            }
            Some(Tok::Quoted(text) | Tok::Ident(text)) => {
                GraphEdgeId::Explicit(text.clone().into_owned())
            }
            Some(Tok::Word(word)) => GraphEdgeId::Explicit((*word).to_string()),
            other => {
                return Err(parse_error(format!(
                    "ID needs AUTO or a string value — found {}",
                    describe_opt(other)
                )));
            }
        };
        self.advance();
        Ok(spec)
    }

    /// The value of a `VALID_TIME` or `UNTIL` clause: a quoted string, a
    /// `TIMESTAMP '...'` literal, or a bare word such as an integer.
    /// `crate::valid_time` coerces it and refuses a value that is no time.
    pub(super) fn valid_time_value(&mut self, clause: &str) -> Result<ClauseValue, SqlError> {
        let value = match self.peek() {
            Some(Tok::Quoted(text)) => ClauseValue::Literal(SqlValue::String(text.to_string())),
            Some(Tok::Word(word)) if ClauseValue::is_time_type(word) => {
                self.advance();
                return match self.peek() {
                    Some(Tok::Quoted(text)) => {
                        let value = ClauseValue::Literal(SqlValue::String(text.to_string()));
                        self.advance();
                        Ok(value)
                    }
                    other => Err(parse_error(format!(
                        "{clause} {word} needs a quoted time — found {}",
                        describe_opt(other)
                    ))),
                };
            }
            Some(Tok::Word(word)) => ClauseValue::of_word(word),
            other => {
                return Err(parse_error(format!(
                    "{clause} needs a time — found {}",
                    describe_opt(other)
                )));
            }
        };
        self.advance();
        Ok(value)
    }

    /// One or more numbers separated by commas: `60.0, 35.0` or
    /// `(60.0, 35.0)`. Empty when the next token is no number.
    pub(super) fn number_list(&mut self, clause: &str) -> Result<Vec<f64>, SqlError> {
        self.comma_list(clause, |tok| match tok {
            Tok::Word(word) => word.parse().ok().map(|number| (number, (*word).to_owned())),
            _ => None,
        })
    }

    fn number_text(&mut self, clause: &str, expected: &str) -> Result<&'a str, SqlError> {
        match self.peek() {
            Some(Tok::Word(word)) => {
                self.advance();
                Ok(*word)
            }
            other => Err(parse_error(format!(
                "{clause} must be {expected} — found {}",
                describe_opt(other)
            ))),
        }
    }

    /// One or more quoted strings separated by commas: `'a', 'b'` or
    /// `('a', 'b')`.
    pub(super) fn quoted_list(&mut self, clause: &str) -> Result<Vec<String>, SqlError> {
        let out = self.comma_list(clause, |tok| match tok {
            Tok::Quoted(text) => Some((text.clone().into_owned(), format!("'{text}'"))),
            _ => None,
        })?;
        if out.is_empty() {
            return Err(parse_error(format!(
                "{} {clause} needs one or more quoted labels, as {clause} 'a', 'b'",
                self.statement
            )));
        }
        Ok(out)
    }

    /// The items `item` reads, separated by commas. `item` returns the value
    /// and its source text for an error message. Empty when the next token
    /// is no item. Two items with no comma between them are refused, and so
    /// is a comma with no item after it.
    fn comma_list<T>(
        &mut self,
        clause: &str,
        item: impl Fn(&Tok<'a>) -> Option<(T, String)>,
    ) -> Result<Vec<T>, SqlError> {
        let toks: &'t [Tok<'a>] = self.toks;
        let mut out = Vec::new();
        let Some((first, mut shown)) = self.peek().and_then(&item) else {
            return Ok(out);
        };
        self.advance();
        out.push(first);
        loop {
            match toks.get(self.pos) {
                Some(Tok::Comma) => {
                    self.pos += 1;
                    let next = toks.get(self.pos);
                    let Some((value, text)) = next.and_then(&item) else {
                        return Err(parse_error(format!(
                            "{} {clause} list ends with a comma — found {}",
                            self.statement,
                            describe_opt(next)
                        )));
                    };
                    self.pos += 1;
                    out.push(value);
                    shown = text;
                }
                Some(tok) => {
                    if let Some((_, text)) = item(tok) {
                        return Err(parse_error(format!(
                            "{} {clause} list items must be separated by commas: {shown} {text} \
                             — write {shown}, {text}",
                            self.statement
                        )));
                    }
                    return Ok(out);
                }
                None => return Ok(out),
            }
        }
    }

    /// A `{...}` object literal, braces included.
    pub(super) fn object(&mut self, clause: &str) -> Result<String, SqlError> {
        match self.peek() {
            Some(Tok::Object(text)) => {
                self.advance();
                Ok((*text).to_string())
            }
            other => Err(parse_error(format!(
                "{clause} needs an object literal {{...}} — found {}",
                describe_opt(other)
            ))),
        }
    }

    /// The content of a `[...]` list.
    pub(super) fn list(&mut self, clause: &str) -> Result<&'a str, SqlError> {
        match self.peek() {
            Some(Tok::List(text)) => {
                self.advance();
                Ok(*text)
            }
            other => Err(parse_error(format!(
                "{clause} needs ARRAY[...] — found {}",
                describe_opt(other)
            ))),
        }
    }

    /// A `PROPERTIES` value: an object literal or a quoted JSON document.
    pub(super) fn properties(&mut self) -> Result<GraphProperties, SqlError> {
        let properties = match self.peek() {
            Some(Tok::Object(text)) => GraphProperties::Object((*text).to_string()),
            Some(Tok::Quoted(text)) => GraphProperties::Quoted(text.clone().into_owned()),
            other => {
                return Err(parse_error(format!(
                    "PROPERTIES needs an object literal {{...}} or a quoted JSON document — found {}",
                    describe_opt(other)
                )));
            }
        };
        self.advance();
        Ok(properties)
    }

    /// A `DIRECTION` value. A word outside `in`, `out`, `both` is refused by
    /// name.
    pub(super) fn direction(&mut self) -> Result<GraphDirection, SqlError> {
        let word = match self.peek() {
            Some(Tok::Word(word)) => {
                self.advance();
                *word
            }
            other => {
                return Err(parse_error(format!(
                    "DIRECTION must be one of in, out, both — found {}",
                    describe_opt(other)
                )));
            }
        };
        match word.to_ascii_uppercase().as_str() {
            "IN" => Ok(GraphDirection::In),
            "OUT" => Ok(GraphDirection::Out),
            "BOTH" => Ok(GraphDirection::Both),
            _ => Err(parse_error(format!(
                "DIRECTION must be one of in, out, both — found '{word}'"
            ))),
        }
    }

    fn unexpected(&self, tok: &Tok<'_>) -> SqlError {
        parse_error(format!(
            "unexpected {} in {}",
            describe(tok),
            self.statement
        ))
    }
}

/// Store a clause value. A clause the statement already has is refused.
pub(super) fn set_once<T>(
    slot: &mut Option<T>,
    value: T,
    clause: &str,
    statement: &str,
) -> Result<(), SqlError> {
    if slot.is_some() {
        return Err(parse_error(format!(
            "{clause} given more than once in {statement}"
        )));
    }
    *slot = Some(value);
    Ok(())
}

/// A required clause was absent.
pub(super) fn missing_clause(statement: &str, clause: &str) -> SqlError {
    parse_error(format!("{statement} requires {clause}"))
}

fn describe(tok: &Tok<'_>) -> String {
    match tok {
        Tok::Word(word) => format!("token '{word}'"),
        Tok::Quoted(text) => format!("string '{text}'"),
        Tok::Ident(text) => format!("identifier \"{text}\""),
        Tok::Object(_) => "an object literal".to_owned(),
        Tok::List(_) => "a [...] list".to_owned(),
        Tok::Comma => "','".to_owned(),
    }
}

fn describe_opt(tok: Option<&Tok<'_>>) -> String {
    tok.map_or_else(|| "end of statement".to_owned(), describe)
}

fn parse_error(detail: String) -> SqlError {
    SqlError::Parse { detail }
}

#[cfg(test)]
mod tests {
    use super::super::try_parse;

    fn refused(sql: &str) -> String {
        try_parse(sql)
            .expect("input is graph DSL")
            .expect_err("statement must be refused")
            .to_string()
    }

    /// Two labels with no comma between them are refused on every statement
    /// that takes a label list. The error names the input and the fix.
    #[test]
    fn label_list_without_a_comma_is_refused() {
        for (sql, statement, clause) in [
            (
                "GRAPH TRAVERSE IN 'c' FROM 'x' DEPTH 2 LABEL 'a' 'b'",
                "GRAPH TRAVERSE",
                "LABEL",
            ),
            (
                "GRAPH NEIGHBORS IN 'c' OF 'x' LABEL 'a' 'b' DIRECTION out",
                "GRAPH NEIGHBORS",
                "LABEL",
            ),
            (
                "GRAPH PATH IN 'c' FROM 'x' TO 'y' MAX_DEPTH 3 LABEL 'a' 'b'",
                "GRAPH PATH",
                "LABEL",
            ),
            (
                "GRAPH NEIGHBORS IN 'c' OF 'x' LABEL ('a' 'b')",
                "GRAPH NEIGHBORS",
                "LABEL",
            ),
            ("GRAPH LABEL 'alice' AS 'a' 'b'", "GRAPH LABEL", "AS"),
            ("GRAPH UNLABEL 'alice' AS 'a' 'b'", "GRAPH UNLABEL", "AS"),
        ] {
            let error = refused(sql);
            assert!(
                error.contains(&format!(
                    "{statement} {clause} list items must be separated by commas: 'a' 'b'"
                )),
                "{sql}: {error}"
            );
            assert!(error.contains("write 'a', 'b'"), "{sql}: {error}");
        }
    }

    /// A missing comma later in the list is refused too, and names the pair.
    #[test]
    fn a_missing_comma_after_the_first_item_is_refused() {
        let error = refused("GRAPH NEIGHBORS IN 'c' OF 'x' LABEL 'a', 'b' 'c'");
        assert!(
            error.contains("LABEL list items must be separated by commas: 'b' 'c'"),
            "{error}"
        );
    }

    /// A comma with no label after it is refused.
    #[test]
    fn label_list_ending_with_a_comma_is_refused() {
        for sql in [
            "GRAPH NEIGHBORS IN 'c' OF 'x' LABEL 'a', DIRECTION out",
            "GRAPH TRAVERSE IN 'c' FROM 'x' LABEL 'a',",
            "GRAPH LABEL 'alice' AS 'a', , 'b'",
        ] {
            let error = refused(sql);
            assert!(error.contains("list ends with a comma"), "{sql}: {error}");
        }
    }

    /// A comma outside a list carries no meaning, as before.
    #[test]
    fn a_comma_between_clauses_is_skipped() {
        for sql in [
            "GRAPH NEIGHBORS IN 'c', OF 'x', LABEL 'a', 'b' DIRECTION out",
            "GRAPH TRAVERSE IN 'c' FROM 'x', DEPTH 2, LABEL ('a', 'b')",
        ] {
            assert!(
                try_parse(sql).expect("graph DSL").is_ok(),
                "{sql} must parse"
            );
        }
    }

    #[test]
    fn bare_null_is_refused_while_quoted_null_is_allowed() {
        for sql in [
            "GRAPH INSERT EDGE IN 'g' FROM NULL TO 'b' TYPE 'knows'",
            "GRAPH INSERT EDGE IN 'g' FROM 'a' TO NULL TYPE 'knows'",
            "GRAPH INSERT EDGE IN 'g' FROM 'a' TO 'b' TYPE NULL",
            "GRAPH INSERT EDGE IN NULL FROM 'a' TO 'b' TYPE 'knows'",
            "GRAPH INSERT EDGE IN 'g' FROM 'a' TO 'b' TYPE 'knows' ID null",
            "GRAPH DELETE EDGE IN 'g' FROM NULL TO 'b' TYPE 'knows'",
        ] {
            let error = refused(sql);
            assert!(error.contains("must not be NULL"), "{sql}: {error}");
        }
        for sql in [
            "GRAPH INSERT EDGE IN 'g' FROM 'NULL' TO 'b' TYPE 'NULL' ID 'NULL'",
            "GRAPH INSERT EDGE IN 'g' FROM \"NULL\" TO 'b' TYPE 'knows'",
        ] {
            assert!(
                try_parse(sql).expect("graph DSL").is_ok(),
                "{sql} must parse"
            );
        }
    }
}
