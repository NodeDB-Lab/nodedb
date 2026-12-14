// SPDX-License-Identifier: BUSL-1.1

//! Multi-frame emission for a lazy native SQL row stream.
//!
//! Drives a [`SqlStream`] to the wire as a sequence of `NativeResponse` frames
//! using the exact shape `chunk_large_response` produces, so existing native
//! clients reassemble a streamed result identically to a chunked one.

use futures::StreamExt;

use nodedb_types::Value;
use nodedb_types::protocol::{NativeResponse, ResponseStatus};

use crate::control::server::conn_stream::ConnStream;
use crate::control::server::response_shape::compose::shape_decoded_rows;
use crate::control::server::response_shape::redaction::RedactionCtx;
use crate::control::server::response_shape::schema::OutputSchema;
use crate::data::executor::response_codec::{
    RowContext, decode_payload_value, decode_row_payload_value,
};

use super::codec::{self, FrameFormat};
use super::dispatch::{self, SqlStream, to_native_columns_rows};

/// Decode one streamed row-batch payload into columns/rows.
///
/// Streamable plans are always plain unordered scans (`streamable_gather_child`
/// only matches `Query(Exchange(Gather{as_aggregate:false}))` over a
/// streamable scan) — never a KV point-get or vector search — so a batch
/// here only needs decode + scan-envelope unwrap + the statement's
/// SELECT-list projection, exactly the pure [`shape_decoded_rows`] core the
/// materialized dispatch loop also uses (via
/// `response_shape::compose::shape_response_materialized`). `apply_kv_wrap`
/// / `translate_search_response` do not apply to a streamed batch and are
/// deliberately not called here, matching pgwire's own streamed responses,
/// which likewise only ever get column projection, never kv_wrap/vector.
///
/// Rows decode in row context, so a native object row keeps its field types.
/// A native row that does not decode fails the batch. A payload that decodes
/// as neither msgpack nor JSON falls back to a single "result" text column
/// holding its lossy UTF-8 text, the shape this decoder produces for an
/// undecodable batch.
fn decode_batch_to_columns_rows(
    payload: &[u8],
    row_context: RowContext,
    projection: Option<&OutputSchema>,
    redaction: Option<RedactionCtx<'_>>,
    crs_set: &nodedb_crs::CustomCrsSet,
) -> crate::Result<(Vec<String>, Vec<Vec<Value>>)> {
    match decode_row_payload_value(payload, row_context) {
        Ok(decoded) => {
            // A streamed plan never carries Control-Plane computed columns:
            // `try_open_sql_stream` declines those, so no session access
            // is needed per batch.
            let shaped =
                shape_decoded_rows(decoded, row_context, projection, redaction, None, crs_set)?;
            Ok(to_native_columns_rows(&shaped))
        }
        // Readable msgpack or JSON whose row decode failed holds a corrupt
        // native row: that is an error, never shown as text.
        Err(error) if decode_payload_value(payload).is_ok() => Err(error),
        Err(_) => Ok((
            vec!["result".into()],
            vec![vec![Value::String(
                String::from_utf8_lossy(payload).into_owned(),
            )]],
        )),
    }
}

/// Record a stream error against `database_id` and emit a terminal
/// `ResponseStatus::Error` frame on `stream`.
async fn write_terminal_error_frame(
    stream: &mut ConnStream,
    seq: u64,
    format: FrameFormat,
    state: &crate::control::state::SharedState,
    database_id: crate::types::DatabaseId,
    error: &crate::Error,
) -> crate::Result<()> {
    state.database_metrics.record_error(database_id);
    let err = dispatch::error_to_native(seq, error);
    let bytes = codec::encode_response(&err, format)?;
    codec::write_frame(stream, &bytes).await
}

/// Drive a lazy SQL row stream to `stream` as multiple frames.
///
/// Frame shape mirrors `chunk_large_response`: columns ride the first
/// row-bearing frame only, every frame but the last has `Partial` status, and a
/// terminal `Ok` frame carries `rows_affected` (the total emitted) plus the
/// maximum watermark LSN seen. Each `RowBatch` decodes to one frame's
/// `(columns, rows)`.
///
/// A mid-stream error is written as a terminal `Error` frame (typed via
/// `error_to_native`) — never a silent truncation. An empty result still emits
/// one terminal `Ok` frame so the client sees a well-formed end.
pub(super) async fn emit_sql_stream(
    stream: &mut ConnStream,
    sql_stream: SqlStream,
    format: FrameFormat,
    state: &crate::control::state::SharedState,
    database_id: crate::types::DatabaseId,
    binding: Option<&crate::control::security::sessions::SessionBinding>,
) -> crate::Result<()> {
    let SqlStream {
        seq,
        limit,
        stream: mut rows_stream,
        projection,
        redaction,
        lease_scope,
        row_context,
    } = sql_stream;

    let mut emitted: usize = 0;
    let mut columns_sent = false;
    let mut pending_columns: Option<Vec<String>> = None;
    let mut last_lsn: u64 = 0;

    while emitted < limit {
        // A killed session gets no more rows. The terminal error frame tells the
        // client the result is incomplete, and the run loop then closes.
        if let Some(Err(e)) = binding.map(|binding| binding.check()) {
            let err = dispatch::error_to_native(seq, &e);
            let bytes = codec::encode_response(&err, format)?;
            codec::write_frame(stream, &bytes).await?;
            return Ok(());
        }

        // A lease this node loses mid-stream ends the stream with a
        // retryable error rather than more rows from a stale descriptor.
        let next = match &lease_scope {
            Some(scope) => scope.guard(rows_stream.next()).await,
            None => Ok(rows_stream.next().await),
        };
        let next = match next {
            Ok(next) => next,
            Err(revoked) => Some(Err(revoked)),
        };
        let batch = match next {
            None => break,
            Some(Ok(b)) => b,
            Some(Err(e)) => {
                // Terminal error frame — surfaced in band, not a silent stop.
                write_terminal_error_frame(stream, seq, format, state, database_id, &e).await?;
                return Ok(());
            }
        };

        last_lsn = batch.watermark_lsn.as_u64();

        // The redaction inputs were resolved once when the stream opened; this
        // only re-borrows them, so every batch — including the first — is
        // shaped under the same policy.
        let (cols, mut batch_rows) = match decode_batch_to_columns_rows(
            &batch.payload,
            row_context,
            projection.as_ref(),
            redaction.as_ref().map(|r| r.ctx(&state.redaction)),
            &crate::control::crs_context::crs_set_for(state),
        ) {
            Ok(decoded) => decoded,
            Err(e) => {
                // Terminal error frame — surfaced in band, not a silent stop.
                write_terminal_error_frame(stream, seq, format, state, database_id, &e).await?;
                return Ok(());
            }
        };
        if batch_rows.is_empty() {
            if !columns_sent
                && !cols.is_empty()
                && pending_columns
                    .as_ref()
                    .is_none_or(|prev| cols.len() > prev.len())
            {
                pending_columns = Some(cols);
            }
            continue;
        }
        if !columns_sent && !cols.is_empty() {
            pending_columns = Some(cols);
        }

        // Enforce the global take-N across the union.
        if emitted + batch_rows.len() > limit {
            batch_rows.truncate(limit - emitted);
        }
        emitted += batch_rows.len();

        let columns = if columns_sent {
            None
        } else {
            columns_sent = true;
            pending_columns.take()
        };

        // Intermediate frame: Partial status; the terminal frame carries
        // rows_affected and finalizes the reassembly.
        let frame = NativeResponse {
            seq,
            status: ResponseStatus::Partial,
            columns,
            rows: Some(batch_rows),
            rows_affected: None,
            command: None,
            watermark_lsn: last_lsn,
            error: None,
            auth: None,
            warnings: Vec::new(),
            version: None,
        };
        let bytes = codec::encode_response(&frame, format)?;
        codec::write_frame(stream, &bytes).await?;
    }

    let terminal_columns = if columns_sent {
        None
    } else {
        pending_columns
            .or_else(|| {
                let empty = crate::control::server::response_shape::types::ShapedRows::from_rows(
                    Vec::new(),
                    Vec::new(),
                    Vec::new(),
                );
                let projected =
                    crate::control::server::response_shape::frozen_answer::apply_announced_projection(
                        empty,
                        projection.as_ref(),
                    );
                (!projected.columns.is_empty()).then_some(projected.columns)
            })
            .filter(|c| !c.is_empty())
    };

    // Terminal frame: Ok status closes the multi-frame reassembly.
    let terminal = NativeResponse {
        seq,
        status: ResponseStatus::Ok,
        columns: terminal_columns,
        rows: Some(Vec::new()),
        rows_affected: Some(emitted as u64),
        command: None,
        watermark_lsn: last_lsn,
        error: None,
        auth: None,
        // Notices raised below the response shaper while the stream ran
        // (`session::statement_notice`).
        warnings: crate::control::server::shared::session::statement_notice::take(),
        version: None,
    };
    let bytes = codec::encode_response(&terminal, format)?;
    codec::write_frame(stream, &bytes).await?;
    Ok(())
}

#[cfg(test)]
#[path = "session_stream_tests.rs"]
mod tests;
