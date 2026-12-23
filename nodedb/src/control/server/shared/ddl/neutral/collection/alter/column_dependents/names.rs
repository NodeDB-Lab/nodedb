// SPDX-License-Identifier: BUSL-1.1

//! Whether a stored definition names a column.
//!
//! Definition text comes in several grammars: SQL expressions, row-level
//! security predicates, trigger bodies and view queries. The rule reads tokens,
//! so it holds for all of them. String literals and comments name nothing. Text
//! that does not tokenize names every column.

use nodedb_query::expr::SqlExpr;
use sqlparser::dialect::GenericDialect;
use sqlparser::tokenizer::{Token, Tokenizer};

use crate::control::planner::redaction_refusal::collect_columns;

/// The tokens of `text` without whitespace and comments. `None` when the text
/// does not tokenize.
fn tokens(text: &str) -> Option<Vec<Token>> {
    let dialect = GenericDialect {};
    let tokens = Tokenizer::new(&dialect, text).tokenize().ok()?;
    Some(
        tokens
            .into_iter()
            .filter(|token| !matches!(token, Token::Whitespace(_)))
            .collect(),
    )
}

/// Whether `token` is the identifier `name`, quoted or not.
fn is_word(token: Option<&Token>, name: &str) -> bool {
    matches!(token, Some(Token::Word(word)) if word.value.eq_ignore_ascii_case(name))
}

/// Whether the word at `at` is a `$auth.<field>` session reference.
fn is_session_field(tokens: &[Token], at: usize) -> bool {
    at >= 2
        && tokens[at - 1] == Token::Period
        && matches!(&tokens[at - 2], Token::Placeholder(name) if name.eq_ignore_ascii_case("$auth"))
}

/// Whether expression or statement text names the column `column`.
///
/// A function name and a `$auth.` session field are not column names. A JSON
/// path literal (`'$.column'`) names the column it starts at.
pub(super) fn text_names_column(text: &str, column: &str) -> bool {
    let Some(tokens) = tokens(text) else {
        return true;
    };
    // A name with punctuation splits into several tokens in unquoted text.
    let plain = column.chars().all(|c| c.is_alphanumeric() || c == '_');
    if !plain && text.to_lowercase().contains(&column.to_lowercase()) {
        return true;
    }
    tokens.iter().enumerate().any(|(at, token)| match token {
        Token::Word(word) => {
            let called = word.quote_style.is_none() && tokens.get(at + 1) == Some(&Token::LParen);
            word.value.eq_ignore_ascii_case(column) && !called && !is_session_field(&tokens, at)
        }
        Token::SingleQuotedString(literal) => {
            literal.starts_with("$.") && path_names_column(literal, column)
        }
        Token::DollarQuotedString(quoted) => text_names_column(&quoted.value, column),
        _ => false,
    })
}

/// Whether `text` names the identifier `name` in any role, such as a
/// collection name. Text that does not tokenize names every identifier.
pub(super) fn text_names_identifier(text: &str, name: &str) -> bool {
    let Some(tokens) = tokens(text) else {
        return true;
    };
    tokens.iter().any(|token| match token {
        Token::Word(word) => word.value.eq_ignore_ascii_case(name),
        Token::DollarQuotedString(quoted) => text_names_identifier(&quoted.value, name),
        _ => false,
    })
}

/// Whether a trigger body reads `NEW.<column>` or `OLD.<column>`.
pub(super) fn text_names_row_field(text: &str, column: &str) -> bool {
    let Some(tokens) = tokens(text) else {
        return true;
    };
    tokens.iter().enumerate().any(|(at, token)| match token {
        Token::Word(_) => {
            (is_word(Some(token), "new") || is_word(Some(token), "old"))
                && tokens.get(at + 1) == Some(&Token::Period)
                && is_word(tokens.get(at + 2), column)
        }
        Token::DollarQuotedString(quoted) => text_names_row_field(&quoted.value, column),
        _ => false,
    })
}

/// Whether text bound to another row source reads `column` of `collection`:
/// it names both.
pub(super) fn text_names_column_of(text: &str, collection: &str, column: &str) -> bool {
    text_names_identifier(text, collection) && text_names_column(text, column)
}

/// Whether a query projects `*` or `<alias>.*`, which reads every column.
pub(super) fn text_has_wildcard(text: &str) -> bool {
    let Some(tokens) = tokens(text) else {
        return true;
    };
    tokens.iter().enumerate().any(|(at, token)| {
        *token == Token::Mul
            && at.checked_sub(1).is_some_and(|before| {
                matches!(tokens[before], Token::Comma | Token::Period)
                    || is_word(tokens.get(before), "select")
                    || is_word(tokens.get(before), "distinct")
            })
    })
}

/// Whether the field path `path` starts at `column`: `column`, `$.column`,
/// `column.nested` or `column[]`.
pub(super) fn path_names_column(path: &str, column: &str) -> bool {
    let path = path
        .strip_prefix("$.")
        .or_else(|| path.strip_prefix('$'))
        .unwrap_or(path);
    path.split(['.', '['])
        .next()
        .is_some_and(|root| root.eq_ignore_ascii_case(column))
}

/// Whether a stored expression tree reads `column`, bare or qualified.
pub(super) fn expr_names_column(expr: &SqlExpr, column: &str) -> bool {
    let mut read = Vec::new();
    collect_columns(expr, &mut read);
    read.iter().any(|name| {
        name.split('.')
            .any(|segment| segment.eq_ignore_ascii_case(column))
    })
}

/// Whether a serialized expression tree reads `column`. A value that does not
/// decode as a tree is read as text.
pub(super) fn stored_tree_names_column(stored: &str, column: &str) -> bool {
    match sonic_rs::from_str::<SqlExpr>(stored) {
        Ok(tree) => expr_names_column(&tree, column),
        Err(_) => text_names_column(stored, column),
    }
}

#[cfg(test)]
#[path = "names_tests.rs"]
mod tests;
