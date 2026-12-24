// SPDX-License-Identifier: BUSL-1.1

//! FETCH and MOVE command handlers for server-side cursors.

use pgwire::api::portal::Format;
use pgwire::api::results::{Response, Tag};
use pgwire::error::{ErrorInfo, PgWireError, PgWireResult};

use crate::control::server::shared::session::SessionId;

use super::core::NodeDbPgHandler;
use super::shape_encode;

impl NodeDbPgHandler {
    /// Handle one FETCH statement. See `parse_fetch` for the forms.
    pub(super) fn handle_fetch(
        &self,
        session_id: SessionId,
        sql: &str,
    ) -> PgWireResult<Vec<Response>> {
        let parts: Vec<&str> = sql.trim_end_matches(';').split_whitespace().collect();

        // Parse fetch direction and count.
        let (direction, count, cursor_name) = parse_fetch(&parts)?;

        let rows = match direction {
            FetchDirection::Forward => {
                let (rows, _) = self
                    .sessions
                    .fetch_cursor(session_id, &cursor_name, count)
                    .map_err(|e| cursor_error(&e.to_string()))?;
                rows
            }
            FetchDirection::All => self
                .sessions
                .fetch_cursor_all(session_id, &cursor_name)
                .map_err(|e| cursor_error(&e.to_string()))?,
            FetchDirection::Backward => self
                .sessions
                .fetch_cursor_backward(session_id, &cursor_name, count)
                .map_err(|e| cursor_error(&e.to_string()))?,
        };

        // The rows carry the declaring SELECT's columns, so FETCH encodes them
        // through the encoder a plain SELECT's rows take.
        let (mut response, _notice) =
            shape_encode::shaped_query_response(rows, &Format::UnifiedText);
        // `QueryResponse::new` defaults to the `SELECT` command tag; a cursor
        // FETCH gets the Postgres `FETCH <rows>` tag instead.
        if let Response::Query(query) = &mut response {
            query.set_command_tag("FETCH");
        }
        Ok(vec![response])
    }

    /// Handle one MOVE statement. It takes the forms of `parse_fetch`.
    pub(super) fn handle_move(
        &self,
        session_id: SessionId,
        upper: &str,
    ) -> PgWireResult<Vec<Response>> {
        let parts: Vec<&str> = upper.trim_end_matches(';').split_whitespace().collect();

        let (forward, count, cursor_name) = parse_move(&parts)?;

        let moved = self
            .sessions
            .move_cursor(session_id, &cursor_name, forward, count)
            .map_err(|e| cursor_error(&e.to_string()))?;

        Ok(vec![Response::Execution(Tag::new("MOVE").with_rows(moved))])
    }
}

enum FetchDirection {
    Forward,
    Backward,
    All,
}

/// Parse FETCH or MOVE
/// [NEXT | PRIOR | ALL | FORWARD [n | ALL] | BACKWARD [n | ALL] | n]
/// [FROM | IN] cursor_name.
fn parse_fetch(parts: &[&str]) -> PgWireResult<(FetchDirection, usize, String)> {
    let verb = parts
        .first()
        .map_or_else(String::new, |word| word.to_ascii_uppercase());
    let mut words = parts.get(1..).unwrap_or(&[]);
    let is =
        |word: Option<&&str>, keyword: &str| word.is_some_and(|w| w.eq_ignore_ascii_case(keyword));

    let mut direction = FetchDirection::Forward;
    // NEXT and PRIOR each name one row, so no count follows them.
    let mut takes_count = true;
    if is(words.first(), "NEXT") {
        takes_count = false;
        words = &words[1..];
    } else if is(words.first(), "PRIOR") {
        takes_count = false;
        direction = FetchDirection::Backward;
        words = &words[1..];
    } else if is(words.first(), "FORWARD") {
        words = &words[1..];
    } else if is(words.first(), "BACKWARD") {
        direction = FetchDirection::Backward;
        words = &words[1..];
    }

    let mut count = 1;
    // A lone word is the cursor name, whatever it spells.
    if takes_count && words.len() > 1 {
        let word = words[0];
        if word.eq_ignore_ascii_case("ALL") {
            match direction {
                FetchDirection::Backward => count = usize::MAX,
                _ => direction = FetchDirection::All,
            }
            words = &words[1..];
        } else if !word.eq_ignore_ascii_case("FROM") && !word.eq_ignore_ascii_case("IN") {
            count = word
                .parse::<usize>()
                .map_err(|_| cursor_syntax_error(&format!("invalid {verb} count '{word}'")))?;
            words = &words[1..];
        }
    }

    if words.len() > 1 && (is(words.first(), "FROM") || is(words.first(), "IN")) {
        words = &words[1..];
    }
    match words {
        [name] => Ok((direction, count, name.to_lowercase())),
        _ => Err(cursor_syntax_error(&format!(
            "syntax: {verb} [NEXT|PRIOR|FORWARD|BACKWARD] [<count>|ALL] [FROM|IN] <cursor_name>"
        ))),
    }
}

/// Parse a MOVE statement into whether it moves forward, the row count and
/// the cursor name.
fn parse_move(parts: &[&str]) -> PgWireResult<(bool, usize, String)> {
    let (direction, count, cursor_name) = parse_fetch(parts)?;
    Ok(match direction {
        FetchDirection::Forward => (true, count, cursor_name),
        FetchDirection::Backward => (false, count, cursor_name),
        FetchDirection::All => (true, usize::MAX, cursor_name),
    })
}

fn cursor_syntax_error(msg: &str) -> PgWireError {
    PgWireError::UserError(Box::new(ErrorInfo::new(
        "ERROR".to_owned(),
        "42601".to_owned(),
        msg.to_owned(),
    )))
}

fn cursor_error(msg: &str) -> PgWireError {
    PgWireError::UserError(Box::new(ErrorInfo::new(
        "ERROR".to_owned(),
        "34000".to_owned(),
        msg.to_owned(),
    )))
}

#[cfg(test)]
#[path = "cursor_cmds_tests.rs"]
mod tests;
