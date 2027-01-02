// SPDX-License-Identifier: Apache-2.0

//! SQL expression text → SqlExpr AST parser.
//!
//! Parses the subset of SQL expressions used in `GENERATED ALWAYS AS (expr)`
//! column definitions. Supports:
//! - Column references: `price`, `tax_rate`
//! - Numeric literals: `42`, `3.14`, `-1`
//! - String literals: `'hello'`, `''escaped''`
//! - Binary operators: `+`, `-`, `*`, `/`, `%`
//! - Comparison: `=`, `!=`, `<>`, `<`, `>`, `<=`, `>=`
//! - Logical: `AND`, `OR`, `NOT`
//! - Predicates: `IS [NOT] NULL`, `[NOT] LIKE` / `ILIKE` (with `ESCAPE`),
//!   `[NOT] IN (...)`, `[NOT] BETWEEN ... AND ...`
//! - Parenthesized sub-expressions: `(a + b) * c`
//! - Function calls: `ROUND(price * 1.08, 2)`, `CONCAT(a, ' ', b)`
//! - COALESCE: `COALESCE(a, b, '')`
//! - CASE WHEN: `CASE WHEN x > 0 THEN 'positive' ELSE 'non-positive' END`
//! - NULL literal
//!
//! Determinism validation: rejects `NOW()`, `RANDOM()`, `NEXTVAL()`, `UUID()`.

use super::error::ExprParseError;
use super::predicate::parse_postfix_predicate;
use super::tokenizer::{Token, TokenKind, parse_number_literal, tokenize};
use super::validate::{collect_columns, validate_deterministic};
use crate::expr::{BinaryOp, SqlExpr};
use nodedb_types::Value;

/// Shared mutable cursor state for the recursive-descent expression parser.
pub(super) struct ParseState {
    pub(super) pos: usize,
    pub(super) depth: usize,
    pub(super) allow_row_qualifiers: bool,
}

/// Parse a SQL expression string into an SqlExpr AST.
///
/// Returns the parsed expression and a list of column names it references
/// (the `depends_on` set for generated columns).
pub fn parse_generated_expr(text: &str) -> Result<(SqlExpr, Vec<String>), ExprParseError> {
    let tokens = tokenize(text)?;
    let mut state = ParseState {
        pos: 0,
        depth: 0,
        allow_row_qualifiers: false,
    };
    let expr = parse_expr(&tokens, &mut state)?;
    if state.pos < tokens.len() {
        return Err(ExprParseError::UnexpectedToken {
            found: tokens[state.pos].text.clone(),
            pos: state.pos,
        });
    }

    // Validate determinism.
    validate_deterministic(&expr)?;

    // Collect column references.
    let mut deps = Vec::new();
    collect_columns(&expr, &mut deps);
    deps.sort();
    deps.dedup();

    Ok((expr, deps))
}

/// Parse a transition check predicate string into an SqlExpr AST.
///
/// Shares the SQL expression grammar with [`parse_generated_expr`] and
/// additionally permits `OLD.<col>` (`SqlExpr::OldColumn`) and `NEW.<col>`
/// (`SqlExpr::Column`) row qualifiers.
pub fn parse_transition_expr(text: &str) -> Result<SqlExpr, ExprParseError> {
    let tokens = tokenize(text)?;
    let mut state = ParseState {
        pos: 0,
        depth: 0,
        allow_row_qualifiers: true,
    };
    let expr = parse_expr(&tokens, &mut state)?;
    if state.pos < tokens.len() {
        return Err(ExprParseError::UnexpectedToken {
            found: tokens[state.pos].text.clone(),
            pos: state.pos,
        });
    }
    validate_deterministic(&expr)?;
    Ok(expr)
}

// ── Recursive descent parser ──────────────────────────────────────────

/// Maximum recursion depth for nested parentheses / sub-expressions.
const MAX_EXPR_DEPTH: usize = 128;

fn with_depth<T>(
    state: &mut ParseState,
    f: impl FnOnce(&mut ParseState) -> Result<T, ExprParseError>,
) -> Result<T, ExprParseError> {
    state.depth += 1;
    if state.depth > MAX_EXPR_DEPTH {
        state.depth -= 1;
        return Err(ExprParseError::DepthLimitExceeded {
            max: MAX_EXPR_DEPTH,
        });
    }
    let res = f(state);
    state.depth -= 1;
    res
}

fn parse_expr(tokens: &[Token], state: &mut ParseState) -> Result<SqlExpr, ExprParseError> {
    parse_or(tokens, state)
}

fn parse_or(tokens: &[Token], state: &mut ParseState) -> Result<SqlExpr, ExprParseError> {
    let mut left = parse_and(tokens, state)?;
    while peek_keyword(tokens, state.pos, "OR") {
        state.pos += 1;
        let right = parse_and(tokens, state)?;
        left = SqlExpr::BinaryOp {
            left: Box::new(left),
            op: BinaryOp::Or,
            right: Box::new(right),
        };
    }
    Ok(left)
}

fn parse_and(tokens: &[Token], state: &mut ParseState) -> Result<SqlExpr, ExprParseError> {
    let mut left = parse_not(tokens, state)?;
    while peek_keyword(tokens, state.pos, "AND") {
        state.pos += 1;
        let right = parse_not(tokens, state)?;
        left = SqlExpr::BinaryOp {
            left: Box::new(left),
            op: BinaryOp::And,
            right: Box::new(right),
        };
    }
    Ok(left)
}

/// `NOT` binds looser than a comparison: `NOT a = b` is `NOT (a = b)`.
fn parse_not(tokens: &[Token], state: &mut ParseState) -> Result<SqlExpr, ExprParseError> {
    if peek_keyword(tokens, state.pos, "NOT") {
        state.pos += 1;
        let inner = with_depth(state, |s| parse_not(tokens, s))?;
        return Ok(SqlExpr::logical_not(inner));
    }
    parse_comparison(tokens, state)
}

fn parse_comparison(tokens: &[Token], state: &mut ParseState) -> Result<SqlExpr, ExprParseError> {
    let operand = parse_additive(tokens, state)?;
    let left = parse_postfix_predicate(operand, tokens, state)?;
    if state.pos < tokens.len() && tokens[state.pos].kind == TokenKind::Op {
        let op = match tokens[state.pos].text.as_str() {
            "=" => BinaryOp::Eq,
            "!=" | "<>" => BinaryOp::NotEq,
            "<" => BinaryOp::Lt,
            "<=" => BinaryOp::LtEq,
            ">" => BinaryOp::Gt,
            ">=" => BinaryOp::GtEq,
            _ => return Ok(left),
        };
        state.pos += 1;
        let right = parse_additive(tokens, state)?;
        return Ok(SqlExpr::BinaryOp {
            left: Box::new(left),
            op,
            right: Box::new(right),
        });
    }
    Ok(left)
}

pub(super) fn parse_additive(
    tokens: &[Token],
    state: &mut ParseState,
) -> Result<SqlExpr, ExprParseError> {
    let mut left = parse_multiplicative(tokens, state)?;
    while state.pos < tokens.len() && tokens[state.pos].kind == TokenKind::Op {
        let op = match tokens[state.pos].text.as_str() {
            "+" => BinaryOp::Add,
            "-" => BinaryOp::Sub,
            "||" => BinaryOp::Concat,
            _ => break,
        };
        state.pos += 1;
        let right = parse_multiplicative(tokens, state)?;
        left = SqlExpr::BinaryOp {
            left: Box::new(left),
            op,
            right: Box::new(right),
        };
    }
    Ok(left)
}

fn parse_multiplicative(
    tokens: &[Token],
    state: &mut ParseState,
) -> Result<SqlExpr, ExprParseError> {
    let mut left = parse_unary(tokens, state)?;
    while state.pos < tokens.len() && tokens[state.pos].kind == TokenKind::Op {
        let op = match tokens[state.pos].text.as_str() {
            "*" => BinaryOp::Mul,
            "/" => BinaryOp::Div,
            "%" => BinaryOp::Mod,
            _ => break,
        };
        state.pos += 1;
        let right = parse_unary(tokens, state)?;
        left = SqlExpr::BinaryOp {
            left: Box::new(left),
            op,
            right: Box::new(right),
        };
    }
    Ok(left)
}

fn parse_unary(tokens: &[Token], state: &mut ParseState) -> Result<SqlExpr, ExprParseError> {
    if state.pos < tokens.len()
        && tokens[state.pos].kind == TokenKind::Op
        && tokens[state.pos].text == "+"
    {
        state.pos += 1;
        return parse_primary(tokens, state);
    }
    if state.pos < tokens.len()
        && tokens[state.pos].kind == TokenKind::Op
        && tokens[state.pos].text == "-"
    {
        state.pos += 1;
        let expr = parse_primary(tokens, state)?;
        return Ok(SqlExpr::Negate(Box::new(expr)));
    }
    if peek_keyword(tokens, state.pos, "NOT") {
        state.pos += 1;
        let expr = parse_primary(tokens, state)?;
        return Ok(SqlExpr::logical_not(expr));
    }
    parse_primary(tokens, state)
}

fn parse_primary(tokens: &[Token], state: &mut ParseState) -> Result<SqlExpr, ExprParseError> {
    if state.pos >= tokens.len() {
        return Err(ExprParseError::UnexpectedEof);
    }

    let token = &tokens[state.pos];

    match token.kind {
        TokenKind::LParen => {
            state.pos += 1;
            let expr = with_depth(state, |s| parse_expr(tokens, s))?;
            expect_token(tokens, &mut state.pos, TokenKind::RParen, ")")?;
            Ok(expr)
        }

        TokenKind::Number => {
            state.pos += 1;
            parse_number_literal(&token.text).map(SqlExpr::Literal)
        }

        TokenKind::StringLit => {
            state.pos += 1;
            Ok(SqlExpr::Literal(Value::String(token.text.clone())))
        }

        TokenKind::DoubleQuoted if state.allow_row_qualifiers => {
            state.pos += 1;
            Ok(SqlExpr::Literal(Value::String(token.text.clone())))
        }

        TokenKind::Ident => {
            let text = token.text.as_str();
            state.pos += 1;

            if state.allow_row_qualifiers
                && state.pos < tokens.len()
                && tokens[state.pos].kind == TokenKind::Dot
            {
                let is_old = if text.eq_ignore_ascii_case("OLD") {
                    true
                } else if text.eq_ignore_ascii_case("NEW") {
                    false
                } else {
                    return Err(ExprParseError::UnexpectedToken {
                        found: format!("{text}."),
                        pos: state.pos - 1,
                    });
                };
                state.pos += 1;
                let Some(col_tok) = tokens.get(state.pos) else {
                    return Err(ExprParseError::UnexpectedEof);
                };
                let col = match col_tok.kind {
                    TokenKind::Ident => col_tok.text.to_lowercase(),
                    TokenKind::DoubleQuoted if !col_tok.text.is_empty() => col_tok.text.clone(),
                    _ => {
                        return Err(ExprParseError::UnexpectedToken {
                            found: col_tok.text.clone(),
                            pos: state.pos,
                        });
                    }
                };
                state.pos += 1;
                return Ok(if is_old {
                    SqlExpr::OldColumn(col)
                } else {
                    SqlExpr::Column(col)
                });
            }

            if text.eq_ignore_ascii_case("NULL") {
                Ok(SqlExpr::Literal(Value::Null))
            } else if text.eq_ignore_ascii_case("TRUE") {
                Ok(SqlExpr::Literal(Value::Bool(true)))
            } else if text.eq_ignore_ascii_case("FALSE") {
                Ok(SqlExpr::Literal(Value::Bool(false)))
            } else if text.eq_ignore_ascii_case("CASE") {
                parse_case(tokens, state)
            } else if text.eq_ignore_ascii_case("COALESCE") {
                let args = parse_arg_list(tokens, state)?;
                Ok(SqlExpr::Coalesce(args))
            } else if state.pos < tokens.len() && tokens[state.pos].kind == TokenKind::LParen {
                let args = parse_arg_list(tokens, state)?;
                Ok(SqlExpr::Function {
                    name: text.to_lowercase(),
                    args,
                })
            } else {
                Ok(SqlExpr::Column(text.to_lowercase()))
            }
        }

        _ => Err(ExprParseError::UnexpectedToken {
            found: token.text.clone(),
            pos: state.pos,
        }),
    }
}

fn parse_case(tokens: &[Token], state: &mut ParseState) -> Result<SqlExpr, ExprParseError> {
    with_depth(state, |state| {
        let mut when_thens = Vec::new();
        let mut else_expr = None;

        loop {
            if peek_keyword(tokens, state.pos, "WHEN") {
                state.pos += 1;
                let cond = parse_expr(tokens, state)?;
                expect_keyword(tokens, &mut state.pos, "THEN")?;
                let then = parse_expr(tokens, state)?;
                when_thens.push((cond, then));
            } else if peek_keyword(tokens, state.pos, "ELSE") {
                state.pos += 1;
                else_expr = Some(Box::new(parse_expr(tokens, state)?));
            } else if peek_keyword(tokens, state.pos, "END") {
                state.pos += 1;
                break;
            } else {
                return Err(ExprParseError::UnexpectedToken {
                    found: tokens
                        .get(state.pos)
                        .map_or("EOF".to_string(), |t| t.text.clone()),
                    pos: state.pos,
                });
            }
        }

        if when_thens.is_empty() {
            return Err(ExprParseError::InvalidLiteral {
                detail: "CASE requires at least one WHEN clause".to_string(),
            });
        }

        Ok(SqlExpr::Case {
            operand: None,
            when_thens,
            else_expr,
        })
    })
}

pub(super) fn parse_arg_list(
    tokens: &[Token],
    state: &mut ParseState,
) -> Result<Vec<SqlExpr>, ExprParseError> {
    with_depth(state, |state| {
        expect_token(tokens, &mut state.pos, TokenKind::LParen, "(")?;
        let mut args = Vec::new();
        if state.pos < tokens.len() && tokens[state.pos].kind == TokenKind::RParen {
            state.pos += 1;
            return Ok(args);
        }
        loop {
            args.push(parse_expr(tokens, state)?);
            if state.pos < tokens.len() && tokens[state.pos].kind == TokenKind::Comma {
                state.pos += 1;
            } else {
                break;
            }
        }
        expect_token(tokens, &mut state.pos, TokenKind::RParen, ")")?;
        Ok(args)
    })
}

// ── Helpers ───────────────────────────────────────────────────────────

pub(super) fn peek_keyword(tokens: &[Token], pos: usize, keyword: &str) -> bool {
    pos < tokens.len()
        && tokens[pos].kind == TokenKind::Ident
        && tokens[pos].text.eq_ignore_ascii_case(keyword)
}

pub(super) fn expect_keyword(
    tokens: &[Token],
    pos: &mut usize,
    keyword: &str,
) -> Result<(), ExprParseError> {
    if peek_keyword(tokens, *pos, keyword) {
        *pos += 1;
        Ok(())
    } else {
        let got = tokens
            .get(*pos)
            .map_or_else(|| "EOF".to_string(), |t| t.text.clone());
        Err(ExprParseError::UnexpectedToken {
            found: got,
            pos: *pos,
        })
    }
}

fn expect_token(
    tokens: &[Token],
    pos: &mut usize,
    kind: TokenKind,
    _expected: &str,
) -> Result<(), ExprParseError> {
    if *pos < tokens.len() && tokens[*pos].kind == kind {
        *pos += 1;
        Ok(())
    } else {
        let got = tokens
            .get(*pos)
            .map_or_else(|| "EOF".to_string(), |t| t.text.clone());
        Err(ExprParseError::UnexpectedToken {
            found: got,
            pos: *pos,
        })
    }
}

#[cfg(test)]
#[path = "parser_tests.rs"]
mod tests;
