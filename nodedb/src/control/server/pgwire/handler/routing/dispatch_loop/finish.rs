// SPDX-License-Identifier: BUSL-1.1

//! The statement's tail after every task ran: the folded `RETURNING` rows as
//! one result set, then the statement's one command tag.

use pgwire::api::portal::Format;
use pgwire::api::results::Response;
use pgwire::error::PgWireResult;

use crate::control::server::response_shape::schema::OutputSchema;
use crate::control::server::response_shape::types::{ShapedRows, StatementTag};
use crate::control::server::shared::session::SessionId;

use super::super::super::core::NodeDbPgHandler;
use super::super::super::shape_encode::{ReturningTail, push_statement_tail};

/// What the dispatch loop accumulated for the statement's tail.
pub(super) struct StatementTail<'a> {
    /// The statement's `RETURNING` rows, folded across every task.
    pub(super) returning_rows: Option<ShapedRows>,
    /// The DML command verb (`"INSERT"`, `"UPDATE"`, ...) when the statement carries `RETURNING`.
    pub(super) returning_verb: Option<&'static str>,
    /// Announced output columns for the statement when present.
    pub(super) projection: Option<&'a OutputSchema>,
    /// The statement's command tag, folded across every write task.
    pub(super) statement_tag: StatementTag,
    pub(super) result_formats: &'a Format,
    pub(super) session_id: SessionId,
}

impl NodeDbPgHandler {
    /// Emit the statement's tail onto `responses`.
    pub(super) fn finish_statement(
        &self,
        responses: &mut Vec<Response>,
        tail: StatementTail<'_>,
    ) -> PgWireResult<()> {
        let StatementTail {
            returning_rows,
            returning_verb,
            projection,
            statement_tag,
            result_formats,
            session_id,
        } = tail;

        push_statement_tail(
            responses,
            ReturningTail {
                rows: returning_rows,
                verb: returning_verb,
                projection,
                tag: statement_tag.finish(),
                result_formats,
                session_id,
                sessions: &self.sessions,
            },
        );

        Ok(())
    }
}
