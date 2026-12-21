// SPDX-License-Identifier: BUSL-1.1

//! Grammar for the shared head of every `CREATE <kind> INDEX` statement:
//!
//! ```text
//! CREATE <kind> INDEX [IF NOT EXISTS] [<name>] ON <collection>
//!     [ ( <column> [, <column>]* ) | FIELDS <column> [, <column>]* ]
//! ```
//!
//! Both column spellings are accepted on every surface. They appear
//! interchangeably across the reference documentation, and a handler that
//! understands only one of them reads a documented statement as something
//! else rather than rejecting it.

use super::super::super::super::result::DdlError;
use super::super::support::ddl_err;
use super::lex::Tok;
use crate::control::server::shared::ddl::sql_parse::parse_ident_token;

/// Whether the statement may name the index it creates.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NameMode {
    /// `<name>` must appear before `ON`.
    Required,
    /// `<name>` may be omitted, in which case `fallback` is used.
    Optional { fallback: &'static str },
}

/// How many columns the statement must name.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ColumnMode {
    /// Zero or one column; absence means the collection's default field.
    AtMostOne,
    /// Exactly one column.
    ExactlyOne,
    /// One or more columns.
    OneOrMore,
}

/// The shape one surface expects, and the syntax line quoted back on error.
pub struct HeaderSpec {
    pub name: NameMode,
    pub columns: ColumnMode,
    pub syntax: &'static str,
}

/// The parsed head of a `CREATE <kind> INDEX` statement.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IndexHeader {
    pub if_not_exists: bool,
    pub name: String,
    pub collection: String,
    /// Empty when an [`ColumnMode::AtMostOne`] clause was omitted.
    pub columns: Vec<String>,
}

impl IndexHeader {
    /// The single column, or the empty string when none was named.
    pub fn column(&self) -> &str {
        self.columns.first().map(String::as_str).unwrap_or("")
    }
}

/// Parse the header out of `toks`, which must already have the leading
/// `CREATE <kind> INDEX` keywords removed. Returns the header and the index
/// of the first token past it, where option keywords begin.
pub fn parse_index_header(
    toks: &[Tok],
    spec: &HeaderSpec,
) -> Result<(IndexHeader, usize), DdlError> {
    let syntax = spec.syntax;
    let mut i = 0usize;

    let if_not_exists = match (toks.get(i), toks.get(i + 1), toks.get(i + 2)) {
        (Some(a), Some(b), Some(c))
            if a.is_keyword("IF") && b.is_keyword("NOT") && c.is_keyword("EXISTS") =>
        {
            i += 3;
            true
        }
        _ => false,
    };

    let name = match spec.name {
        NameMode::Required => {
            let tok = toks
                .get(i)
                .ok_or_else(|| ddl_err("42601", format!("syntax: {syntax}")))?;
            if tok.is_keyword("ON") {
                return Err(ddl_err("42601", format!("syntax: {syntax}")));
            }
            let name = ident(tok, "an index name")?;
            i += 1;
            name
        }
        NameMode::Optional { fallback } => match toks.get(i) {
            Some(tok) if tok.is_keyword("ON") => fallback.to_string(),
            Some(tok) => {
                let name = ident(tok, "an index name or ON")?;
                i += 1;
                name
            }
            None => return Err(ddl_err("42601", format!("syntax: {syntax}"))),
        },
    };

    match toks.get(i) {
        Some(tok) if tok.is_keyword("ON") => i += 1,
        Some(tok) => {
            return Err(ddl_err(
                "42601",
                format!("expected ON, found '{}'", tok.describe()),
            ));
        }
        None => return Err(ddl_err("42601", format!("syntax: {syntax}"))),
    }

    let collection_tok = toks
        .get(i)
        .ok_or_else(|| ddl_err("42601", "expected a collection name after ON"))?;
    let collection = ident(collection_tok, "a collection name after ON")?;
    i += 1;

    let (columns, next) = parse_columns(toks, i, syntax)?;
    i = next;

    check_column_count(&columns, spec.columns, syntax)?;

    Ok((
        IndexHeader {
            if_not_exists,
            name,
            collection,
            columns,
        },
        i,
    ))
}

/// Parse `( a [, b]* )` or `FIELDS a [, b]*` starting at `start`, or nothing.
fn parse_columns(
    toks: &[Tok],
    start: usize,
    syntax: &str,
) -> Result<(Vec<String>, usize), DdlError> {
    match toks.get(start) {
        Some(Tok::LParen) => {
            let (columns, i) = parse_column_list(toks, start + 1, syntax)?;
            match toks.get(i) {
                Some(Tok::RParen) => Ok((columns, i + 1)),
                Some(tok) => Err(ddl_err(
                    "42601",
                    format!(
                        "expected ')' to close the column list, found '{}'",
                        tok.describe()
                    ),
                )),
                None => Err(ddl_err("42601", "unterminated column list: missing ')'")),
            }
        }
        Some(tok) if tok.is_keyword("FIELDS") => {
            let (columns, i) = parse_column_list(toks, start + 1, syntax)?;
            Ok((columns, i))
        }
        _ => Ok((Vec::new(), start)),
    }
}

/// Parse a non-empty comma-separated identifier list starting at `start`.
fn parse_column_list(
    toks: &[Tok],
    start: usize,
    syntax: &str,
) -> Result<(Vec<String>, usize), DdlError> {
    let mut columns = Vec::new();
    let mut i = start;
    loop {
        let tok = toks
            .get(i)
            .ok_or_else(|| ddl_err("42601", format!("syntax: {syntax}")))?;
        if tok.is_keyword("FIELDS") {
            return Err(ddl_err("42601", format!("syntax: {syntax}")));
        }
        columns.push(ident(tok, "a column name")?);
        i += 1;
        match toks.get(i) {
            Some(Tok::Comma) => i += 1,
            _ => return Ok((columns, i)),
        }
    }
}

fn check_column_count(columns: &[String], mode: ColumnMode, syntax: &str) -> Result<(), DdlError> {
    let ok = match mode {
        ColumnMode::AtMostOne => columns.len() <= 1,
        ColumnMode::ExactlyOne => columns.len() == 1,
        ColumnMode::OneOrMore => !columns.is_empty(),
    };
    if ok {
        return Ok(());
    }
    let detail = match mode {
        ColumnMode::AtMostOne => "at most one column may be named",
        ColumnMode::ExactlyOne => "exactly one column must be named",
        ColumnMode::OneOrMore => "at least one column must be named",
    };
    Err(ddl_err("42601", format!("{detail}; syntax: {syntax}")))
}

/// The identifier `tok` names, by the SQL identifier rule.
///
/// A bare word lowercases and is checked against the reserved words. A
/// double-quoted identifier keeps its case. The SQL planner resolves names by
/// the same rule, so a field this header stores matches the field a query and
/// an `INSERT` name. A single-quoted literal is a string, not an identifier.
/// `expected` names the slot in the error.
fn ident(tok: &Tok, expected: &str) -> Result<String, DdlError> {
    let raw = match tok {
        Tok::Word(w) => w.clone(),
        Tok::QuotedIdent(s) => format!("\"{s}\""),
        Tok::Quoted(s) => {
            return Err(ddl_err(
                "42601",
                format!(
                    "expected {expected}, found the string literal '{s}'; \
                     write a case-sensitive name in double quotes: \"{s}\""
                ),
            ));
        }
        Tok::LParen | Tok::RParen | Tok::Comma | Tok::Eq => {
            return Err(ddl_err(
                "42601",
                format!("expected {expected}, found '{}'", tok.describe()),
            ));
        }
    };
    parse_ident_token(&raw)
}

#[cfg(test)]
#[path = "header_tests.rs"]
mod tests;
