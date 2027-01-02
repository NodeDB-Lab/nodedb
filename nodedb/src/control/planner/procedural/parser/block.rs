// SPDX-License-Identifier: BUSL-1.1

//! Top-level procedural block parsing: `BEGIN ... [EXCEPTION ...] END`.

use super::super::ast::*;
use super::super::error::ProceduralError;
use super::super::tokenizer::{Token, TokenStream};
use super::exception;
use super::statements;
use super::utils::*;

/// Parse a procedural SQL body into a `ProceduralBlock`.
///
/// Input: raw SQL text starting with `BEGIN` and ending with `END`.
pub fn parse_block(input: &str) -> Result<ProceduralBlock, ProceduralError> {
    // Every reader of the block meets one spelling of a string constant.
    let input = nodedb_types::escape_string::plain_escape_strings(input);
    let tokens = super::super::tokenizer::tokenize(&input)?;
    let mut pos = 0;

    skip_token(&tokens, &mut pos, &Token::Begin)?;

    let statements = parse_statements(&tokens, &mut pos)?;

    let exception_handlers = if pos < tokens.len() && tokens[pos] == Token::Exception {
        exception::parse_exception_handlers(&tokens, &mut pos)?
    } else {
        Vec::new()
    };

    expect_token(&tokens, &mut pos, &Token::End)?;
    skip_if(&tokens, &mut pos, &Token::Semicolon);

    Ok(ProceduralBlock {
        statements,
        exception_handlers,
    })
}

/// Parse a sequence of statements until we hit END, ELSE, ELSIF, EXCEPTION, or end of tokens.
pub(crate) fn parse_statements(
    tokens: &TokenStream<'_>,
    pos: &mut usize,
) -> Result<Vec<Statement>, ProceduralError> {
    let mut stmts = Vec::new();

    while *pos < tokens.len() {
        // A comment between statements belongs to none of them.
        if tokens[*pos].is_comment() {
            *pos += 1;
            continue;
        }
        match tokens.get(*pos) {
            Some(
                Token::End
                | Token::EndIf
                | Token::EndLoop
                | Token::Else
                | Token::Elsif
                | Token::Exception,
            ) => {
                break;
            }
            None => break,
            _ => {}
        }

        stmts.push(statements::parse_statement(tokens, pos)?);
    }

    Ok(stmts)
}

#[cfg(test)]
#[path = "block_tests.rs"]
mod tests;
