// SPDX-License-Identifier: BUSL-1.1

//! Encode a protocol-neutral [`ShapedRows`] (from
//! `response_shape::types`/`response_shape::project`) into a pgwire
//! `Response::Query`.
//!
//! This is the pgwire entrypoint's encoder for the canonical neutral shaping
//! core: the SELECT-read path builds a `ShapedRows` once and every protocol
//! entrypoint (pgwire, native, http) renders it in its own wire format. Here,
//! each typed cell renders per the `DdlColType` the shaper threaded through
//! `ShapedRows`, through the one cell encoder [`encode_cell`].

use std::sync::Arc;

use pgwire::api::portal::Format;
use pgwire::api::results::{DataRowEncoder, FieldFormat, FieldInfo, QueryResponse, Response};
use pgwire::error::PgWireResult;
use pgwire::messages::data::DataRow;

use crate::control::server::pgwire::command_tag::push_folded_tag;
use crate::control::server::pgwire::types::wire_type::result_fields;
use crate::control::server::response_shape::frozen_answer::apply_announced_projection;
use crate::control::server::response_shape::schema::OutputSchema;
use crate::control::server::response_shape::types::{DdlColType, FoldedTag, ShapedRow, ShapedRows};
use crate::control::server::shared::session::{SessionId, SessionStore};

use super::cell::encode_cell;

/// Encode one flat row object into a pgwire `DataRow`, using `cell_keys` (in
/// order) to look up cells in `row` and `column_types` (parallel to
/// `cell_keys`) to pick each cell's rendering.
///
/// `cell_keys` are the per-column unique row-map keys derived from the
/// display names via `response_shape::project::cell_keys` — identical to the
/// display names except where those repeat (`SELECT w.id, b.id`), in which
/// case later duplicates carry a `_n` suffix so both cells survive the map.
///
/// A missing key encodes as SQL NULL. Every present cell renders per its
/// column type via [`encode_cell`], in the format its `schema` field
/// carries; a missing/short `column_types` entry defaults to `Text`.
pub(in crate::control::server::pgwire) fn encode_shaped_row(
    schema: &Arc<Vec<FieldInfo>>,
    cell_keys: &[String],
    column_types: &[DdlColType],
    row: &ShapedRow,
) -> PgWireResult<DataRow> {
    let mut encoder = DataRowEncoder::new(schema.clone());
    for (idx, name) in cell_keys.iter().enumerate() {
        let ct = column_types.get(idx).copied().unwrap_or(DdlColType::Text);
        let format = schema.get(idx).map_or(FieldFormat::Text, FieldInfo::format);
        match row.get(name) {
            None => encoder.encode_field(&None::<&str>)?,
            Some(v) => encode_cell(&mut encoder, name, ct, format, v)?,
        }
    }
    Ok(encoder.take_row())
}

/// Build a `Response::Query` from a protocol-neutral [`ShapedRows`], plus its
/// carried client-facing notice.
///
/// Unlike `ddl_encode::rows_to_response` (which intentionally drops the
/// notice — the pgwire DDL router never attached one to a `Response::Query`),
/// this path preserves `notice`: the caller is expected to surface it via
/// `sessions.push_notice`.
///
/// `requested` is the client's result-format request. Each column travels
/// in the format [`result_fields`] resolves for its type.
pub(in crate::control::server::pgwire) fn shaped_query_response(
    shaped: ShapedRows,
    requested: &Format,
) -> (Response, Option<String>) {
    // Cells live in the row maps under per-column keys that differ from the
    // display names only when two columns share a name; derived here before
    // the struct is destructured.
    let keys = shaped.cell_keys();
    let ShapedRows {
        columns,
        column_types,
        rows,
        notice,
    } = shaped;

    let schema = Arc::new(result_fields(
        columns.iter().enumerate().map(|(i, name)| {
            let ct = column_types.get(i).copied().unwrap_or(DdlColType::Text);
            (name.as_str(), ct)
        }),
        requested,
    ));

    let encoded_rows: Vec<PgWireResult<DataRow>> = rows
        .iter()
        .map(|row| encode_shaped_row(&schema, &keys, &column_types, row))
        .collect();

    let response = Response::Query(QueryResponse::new(
        schema,
        futures::stream::iter(encoded_rows),
    ));
    (response, notice)
}

/// Build a `Response::Query` for a `RETURNING` statement, setting its pgwire
/// `CommandComplete` prefix from the DML verb when present.
pub(in crate::control::server::pgwire) fn shaped_returning_query_response(
    shaped: ShapedRows,
    requested: &Format,
    verb: Option<&str>,
) -> (Response, Option<String>) {
    let (mut response, notice) = shaped_query_response(shaped, requested);
    if let (Some(verb), Response::Query(query)) = (verb, &mut response) {
        query.set_command_tag(
            crate::control::server::pgwire::command_tag::returning_query_tag(verb),
        );
    }
    (response, notice)
}

/// Inputs to [`push_statement_tail`] — the one shared pgwire statement tail
/// rendered by local dispatch, gateway folding, and Calvin dispatch.
pub(in crate::control::server::pgwire) struct ReturningTail<'a> {
    pub rows: Option<ShapedRows>,
    pub verb: Option<&'static str>,
    pub projection: Option<&'a OutputSchema>,
    pub tag: Option<FoldedTag>,
    pub result_formats: &'a Format,
    pub session_id: SessionId,
    pub sessions: &'a SessionStore,
}

/// Emit the statement's folded `RETURNING` result set and command tag onto
/// `responses`. A `RETURNING` statement without an explicit DML tag always
/// answers with a `Response::Query` (even on zero rows with no rows payload)
/// so pgwire emits `CommandComplete` rather than `EmptyQueryResponse`.
pub(in crate::control::server::pgwire) fn push_statement_tail(
    responses: &mut Vec<Response>,
    tail: ReturningTail<'_>,
) {
    let ReturningTail {
        rows,
        verb,
        projection,
        tag,
        result_formats,
        session_id,
        sessions,
    } = tail;
    let has_rows = if let Some(shaped) = rows {
        let (response, notice) = shaped_returning_query_response(shaped, result_formats, verb);
        if let Some(n) = notice {
            sessions.push_notice(session_id, n);
        }
        responses.push(response);
        true
    } else {
        false
    };
    let tag_is_opaque = matches!(tag, Some(FoldedTag::Opaque));
    let tag_is_dml = matches!(tag, Some(FoldedTag::Dml(_)));
    if !has_rows
        && let Some(verb) = verb
        && !tag_is_dml
    {
        let empty = apply_announced_projection(
            ShapedRows::from_rows(Vec::new(), Vec::new(), Vec::new()),
            projection,
        );
        let (response, _) = shaped_returning_query_response(empty, result_formats, Some(verb));
        responses.push(response);
        return;
    }
    if !((has_rows || verb.is_some()) && tag_is_opaque) {
        push_folded_tag(responses, tag);
    }
}

#[cfg(test)]
#[path = "response_tests.rs"]
mod tests;
