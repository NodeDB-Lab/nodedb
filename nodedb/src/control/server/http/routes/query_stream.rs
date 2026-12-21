// SPDX-License-Identifier: BUSL-1.1

//! Lazy NDJSON streaming body for `POST /v1/query/stream`.
//!
//! When a query is an eligible single-task, autocommit-free (HTTP is
//! stateless), unordered multi-row SELECT — i.e. exactly
//! `Query(Exchange(Gather{as_aggregate:false}))` over a streamable scan — its
//! rows flow to the client one NDJSON line at a time straight off a
//! [`ResultStream`], instead of being materialized into a `String` first.
//!
//! A mid-stream error is surfaced **in band** as a final
//! `{"error": "...", "code": "NDB-<n>"}\n` line and the body then ends
//! cleanly: NDJSON clients parse line-by-line, so an in-band error line is the correct UX and matches
//! the shape the materialized path emits for a dispatch failure. The HTTP body
//! itself never errors, so the response stays `Content-Type:
//! application/x-ndjson` and 200.

use std::sync::Arc;

use bytes::Bytes;
use futures::StreamExt;

use crate::control::gateway::core::QueryContext;
use crate::control::security::identity::AuthenticatedIdentity;
use crate::control::security::sessions::{
    SessionBindRequest, SessionBinding, bind_session, stream_until_ended,
};
use crate::control::server::exchange::streamable::{StreamableScan, open_streamable_scan};
use crate::control::server::response_shape::cell::row_to_wire_json;
use crate::control::server::response_shape::compose::shape_decoded_rows;
use crate::control::server::response_shape::redaction::QueryRedaction;
use crate::control::server::response_shape::schema::OutputSchema;
use crate::control::server::result_stream::ResultStream;
use crate::control::server::shared::metering::DetachedMeterGuard;
use crate::data::executor::response_codec::decode_row_payload_value;
use nodedb_physical::physical_task::{PhysicalTask, PostSetOp};

use super::super::auth::AppState;
use super::ndjson_error::{error_line, error_line_in_context};

/// Decide whether the single-task list is an eligible streamable SELECT and,
/// if so, open the row stream.
///
/// Mirrors the pgwire `maybe_stream_select` predicate via
/// [`open_streamable_scan`] plus the single-task and no-set-op gates. HTTP
/// is stateless, so there is no autocommit / transaction-block check. A
/// projection with Control-Plane computed columns (`cp_computed`) is not
/// eligible either: those columns need per-row sequence access the per-batch
/// shaper does not carry, so the materialized path answers instead.
///
/// Returns `Ok(Some((stream, limit)))` when eligible, `Ok(None)` when the
/// caller must fall back to the materialized path, or `Err` when the
/// stream cannot be opened.
pub(super) async fn try_open_stream(
    state: &AppState,
    tasks: &[PhysicalTask],
    identity: &AuthenticatedIdentity,
    database_id: nodedb_types::DatabaseId,
    output_schema: &OutputSchema,
    trace_id: crate::types::TraceId,
) -> crate::Result<Option<(ResultStream, usize)>> {
    let [task] = tasks else {
        return Ok(None);
    };
    if task.post_set_op != PostSetOp::None || !output_schema.cp_computed.is_empty() {
        return Ok(None);
    }
    let Some(StreamableScan {
        checked: checked_child,
        limit,
        ..
    }) = open_streamable_scan(&state.shared, identity, task).await?
    else {
        return Ok(None);
    };

    let gateway = state.shared.installed_gateway()?;
    let ctx = QueryContext {
        tenant_id: task.tenant_id,
        trace_id,
        database_id,
        txn_id: None,
        linearizable: crate::control::server::shared::session::read_scope::linearizable(),
    };
    let stream = gateway.execute_stream(&ctx, checked_child).await?;

    Ok(Some((stream, limit)))
}

/// Everything [`ndjson_body_stream`] needs to build one response body.
pub(super) struct NdjsonBody {
    pub stream: ResultStream,
    /// Global take-N across the whole union.
    pub limit: usize,
    pub projection: Option<OutputSchema>,
    /// The statement's redaction inputs, resolved ONCE before the first batch
    /// is pulled. Re-resolving per batch will risk the first NDJSON lines
    /// going out unredacted.
    pub redaction: Option<QueryRedaction>,
    /// Owned so the body, which outlives the handler frame, can reach the
    /// redaction policy store for every batch.
    pub state: Arc<crate::control::state::SharedState>,
    pub lease_scope: crate::control::lease::QueryLeaseScope,
    /// The database charged for a mid-stream error.
    pub database_id: nodedb_types::DatabaseId,
    pub meter_guard: Option<DetachedMeterGuard>,
    /// The row shape of the streamed plan's batches.
    pub row_context: crate::data::executor::response_codec::RowContext,
}

/// Register a streamed response in the session registry, ahead of its body.
pub(super) fn stream_binding(
    state: &crate::control::state::SharedState,
    identity: &AuthenticatedIdentity,
    peer_addr: &str,
    database_id: crate::types::DatabaseId,
) -> crate::Result<SessionBinding> {
    bind_session(
        state,
        SessionBindRequest::new(identity, "http_stream", peer_addr).in_database(database_id),
    )
}

/// [`ndjson_body_stream`] that ends at its next batch when `binding` is killed.
/// This is the path a client disconnect takes, and the binding lives with the body.
pub(super) fn bound_ndjson_body(
    body: NdjsonBody,
    binding: SessionBinding,
) -> impl futures::Stream<Item = Result<Bytes, std::io::Error>> {
    stream_until_ended(ndjson_body_stream(body), binding)
}

/// Build a lazy NDJSON byte stream from a [`ResultStream`].
///
/// Each [`RowBatch`] payload is a standalone msgpack array; it is decoded to a
/// JSON array and each element is emitted as its own `<json>\n` line, with a
/// global take-N enforced at `limit`. A mid-stream `Err` is emitted as a final
/// `{"error": "...", "code": "NDB-<n>"}\n` line and the stream then ends —
/// see the module docs for why the HTTP body never errors.
///
/// [`RowBatch`]: crate::control::server::result_stream::RowBatch
pub(super) fn ndjson_body_stream(
    body: NdjsonBody,
) -> impl futures::Stream<Item = Result<Bytes, std::io::Error>> {
    let NdjsonBody {
        stream,
        limit,
        projection,
        redaction,
        state,
        lease_scope,
        database_id,
        meter_guard,
        row_context,
    } = body;
    async_stream::stream! {
        // The body owns this scope for its complete polling lifetime. Dropping
        // the body on completion or client disconnect releases descriptors only
        // after the ResultStream is no longer reachable.
        let lease_scope = lease_scope;
        // Owned by this generator for its whole polling lifetime, exactly
        // like `lease_scope` above — whether the stream runs to completion,
        // ends on a mid-stream error, or is dropped early by a disconnected
        // client, this guard's `Drop` fires and bills exactly the rows
        // accumulated into it via `add_rows` below, never more.
        let mut meter_guard = meter_guard;
        let mut emitted: usize = 0;
        let mut batches = stream;
        while emitted < limit {
            // A lease this node loses mid-stream ends the body with a
            // retryable error line rather than rows from a stale descriptor.
            let next = lease_scope
                .guard(batches.next())
                .await
                .unwrap_or_else(|revoked| Some(Err(revoked)));
            let batch = match next {
                None => break,
                Some(Ok(b)) => b,
                Some(Err(e)) => {
                    state.database_metrics.record_error(database_id);
                    yield Ok(Bytes::from(error_line(&e)));
                    return;
                }
            };

            let value = match decode_row_payload_value(&batch.payload, row_context) {
                Ok(v) => v,
                Err(e) => {
                    // A malformed batch payload is surfaced as an in-band error
                    // line (matching the mid-stream dispatch-error path above)
                    // rather than silently dropping the batch.
                    state.database_metrics.record_error(database_id);
                    yield Ok(Bytes::from(error_line_in_context("malformed response batch", &e)));
                    return;
                }
            };
            // Row maps are keyed by `ShapedRows::cell_keys`, so each NDJSON
            // line serializes key for key, each typed cell converted at this
            // edge; two output columns sharing a name emit `{"id": …,
            // "id_1": …}` rather than collapsing to one cell.
            // Only re-borrows the once-resolved inputs, so the very first
            // batch is redacted under the same policy as the last.
            let shaped = match shape_decoded_rows(
                value,
                row_context,
                projection.as_ref(),
                redaction.as_ref().map(|r| r.ctx(&state.redaction)),
                None,
                &crate::control::crs_context::crs_set_for(&state),
            ) {
                Ok(s) => s,
                Err(e) => {
                    // In-band error line, matching the malformed-batch path
                    // above: the HTTP body itself never errors.
                    state.database_metrics.record_error(database_id);
                    yield Ok(Bytes::from(error_line(&e)));
                    return;
                }
            };
            for row in &shaped.rows {
                if emitted >= limit {
                    break;
                }
                let line = format!("{}\n", serde_json::Value::Object(row_to_wire_json(row)));
                emitted += 1;
                // Incremented for the row this line actually carries, right
                // before it is handed to the body sink below — a client that
                // disconnects after this `yield` still received the line (it
                // is queued to write), so counting here rather than after
                // the `yield` cannot undercount a delivered row.
                if let Some(guard) = meter_guard.as_mut() {
                    guard.add_rows(1);
                }
                yield Ok(Bytes::from(line));
            }
        }
    }
}

#[cfg(test)]
#[path = "query_stream_tests.rs"]
mod tests;
