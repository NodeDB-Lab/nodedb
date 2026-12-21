// SPDX-License-Identifier: BUSL-1.1

//! Encode a protocol-neutral [`DdlResult`] / [`DdlError`] into pgwire
//! `Response` values.
//!
//! This is the pgwire entrypoint's consumer of the shared, protocol-neutral
//! DDL dispatch result — the mirror of the native and http encoders. Each
//! column's `RowDescription` type and format come from the [`DdlColType`]
//! the neutral result captured and the client's requested result formats,
//! and each typed cell renders through the one pgwire cell encoder
//! (`handler::shape_encode::encode_cell`) in that format.

use std::sync::Arc;

use pgwire::api::portal::Format;
use pgwire::api::results::{DataRowEncoder, QueryResponse, Response, Tag};
use pgwire::error::{ErrorInfo, PgWireError, PgWireResult};

use crate::control::server::response_shape::types::{DdlColType, ShapedRows};
use crate::control::server::shared::ddl::abort_block_on_error;
use crate::control::server::shared::ddl::result::{DdlError, DdlResult};
use crate::control::server::shared::session::DmlTxnCtx;

use super::command_tag::{dml_tag, returning_query_tag};
use super::handler::shape_encode::encode_cell;
use super::types::wire_type::result_fields;

/// Encode a protocol-neutral DDL dispatch result into pgwire responses.
///
/// An `Err(DdlError)` maps to a pgwire `UserError` carrying the SQLSTATE +
/// message; each `DdlResult` maps to exactly one `Response`. Row results
/// honour `requested`, the client's result formats: the simple-query
/// protocol passes `wire_type::TEXT_RESULTS`, an extended-query Execute
/// passes its portal's formats.
///
/// The PostgreSQL wire `ErrorResponse` has no field for a NodeDB numeric
/// code, so it travels in `routine` as `ErrorCode`'s `NDB-XXXX` display
/// form — the same convention a client-side reader can parse regardless of
/// which entrypoint produced the error.
pub fn ddl_results_to_pgwire(
    result: Result<Vec<DdlResult>, DdlError>,
    requested: &Format,
) -> PgWireResult<Vec<Response>> {
    let results = match result {
        Ok(results) => results,
        Err(DdlError {
            sqlstate,
            code,
            message,
            cause,
            ..
        }) => {
            let mut info = ErrorInfo::new("ERROR".to_owned(), sqlstate, message);
            info.routine = Some(code.to_string());
            // The typed cause travels in `detail`: its SQLSTATE, its numeric
            // code, and its message.
            info.detail = cause.map(|cause| {
                format!(
                    "caused by {} ({}): {}",
                    crate::control::server::pgwire::types::error_map::numeric_code_to_sqlstate(
                        cause.code()
                    ),
                    cause.code(),
                    cause.message()
                )
            });
            return Err(PgWireError::UserError(Box::new(info)));
        }
    };

    let mut responses = Vec::with_capacity(results.len());
    for ddl in results {
        responses.push(ddl_result_to_response(ddl, requested)?);
    }
    Ok(responses)
}

/// Encode the result of a DDL router statement, first marking the open
/// transaction block failed when the router answered with an error.
pub fn ddl_router_results_to_pgwire(
    txn_ctx: &DmlTxnCtx<'_>,
    result: Result<Vec<DdlResult>, DdlError>,
    requested: &Format,
) -> PgWireResult<Vec<Response>> {
    abort_block_on_error(txn_ctx, &result);
    ddl_results_to_pgwire(result, requested)
}

/// Map a single [`DdlResult`] to a pgwire [`Response`].
fn ddl_result_to_response(ddl: DdlResult, requested: &Format) -> PgWireResult<Response> {
    match ddl {
        DdlResult::Status {
            command,
            rows_affected,
        } => {
            let tag = match rows_affected {
                Some(n) => dml_tag(&command, n as usize),
                None => Tag::new(&command),
            };
            Ok(Response::Execution(tag))
        }
        DdlResult::Empty => Ok(Response::EmptyQuery),
        DdlResult::Rows(shaped) => rows_to_response(shaped, None, requested),
        DdlResult::Returning { rows, command } => rows_to_response(rows, Some(command), requested),
    }
}

/// Take each row set's notice out of `results`, for the caller to queue on its session.
pub fn take_notices(results: &mut [DdlResult]) -> Vec<String> {
    results
        .iter_mut()
        .filter_map(|ddl| match ddl {
            DdlResult::Rows(shaped) | DdlResult::Returning { rows: shaped, .. } => {
                shaped.notice.take()
            }
            _ => None,
        })
        .collect()
}

/// Build a `Response::Query` from a protocol-neutral shaped row set, in the
/// client's `requested` result formats.
///
/// A notice is a separate protocol message, so [`take_notices`] handles it.
fn rows_to_response(
    shaped: ShapedRows,
    command: Option<&'static str>,
    requested: &Format,
) -> PgWireResult<Response> {
    let ShapedRows {
        columns,
        column_types,
        rows,
        ..
    } = shaped;

    // Each column's type and format come from its captured `DdlColType` and
    // the requested formats; a missing/short `column_types` defaults to text.
    let column_type = |i: usize| column_types.get(i).copied().unwrap_or(DdlColType::Text);
    let schema = Arc::new(result_fields(
        columns
            .iter()
            .enumerate()
            .map(|(i, name)| (name.as_str(), column_type(i))),
        requested,
    ));

    let mut encoded_rows: Vec<PgWireResult<pgwire::messages::data::DataRow>> =
        Vec::with_capacity(rows.len());
    let mut encoder = DataRowEncoder::new(schema.clone());
    for row in &rows {
        for (idx, (name, field)) in columns.iter().zip(schema.iter()).enumerate() {
            match row.get(name) {
                // Absent key → -1 length field.
                None => encoder.encode_field(&None::<&str>)?,
                Some(v) => encode_cell(&mut encoder, name, column_type(idx), field.format(), v)?,
            }
        }
        encoded_rows.push(Ok(encoder.take_row()));
    }

    let mut query = QueryResponse::new(schema, futures::stream::iter(encoded_rows));
    if let Some(verb) = command {
        query.set_command_tag(returning_query_tag(verb));
    }
    Ok(Response::Query(query))
}

#[cfg(test)]
#[path = "ddl_encode_tests.rs"]
mod tests;
