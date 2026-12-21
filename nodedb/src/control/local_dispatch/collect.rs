// SPDX-License-Identifier: BUSL-1.1

//! Bounded response collection for dispatched requests: draining a streamed
//! response channel with a total-payload byte ceiling.

use std::time::Instant;

use crate::bridge::envelope::{Payload, Response, Status};
use crate::types::RequestId;

#[derive(Debug)]
pub(crate) enum DispatchCollectError {
    OverBudget {
        bytes: usize,
    },
    ChannelClosed,
    /// The final frame arrived, but a streamed chunk is not a msgpack row
    /// array, so the chunks do not merge into one payload. `response` is the
    /// final frame with an empty payload. Its status and write set stay as
    /// the core sent them.
    Unmergeable {
        response: Box<Response>,
        error: crate::Error,
    },
}

/// Drain a dispatched request's bounded response channel, enforcing a
/// total-payload byte ceiling across streamed partials.
///
/// Returns the final Response (non-streaming: pass-through; streaming:
/// merged payload) or an error if the channel closed without a final chunk,
/// if the accumulated payload would exceed the ceiling, or if a streamed
/// chunk is not a msgpack row array.
pub(crate) async fn collect_bounded_response(
    rx: &mut crate::control::ResponseReceiver,
    max_result_bytes: usize,
) -> Result<Response, DispatchCollectError> {
    // Each streamed chunk is its OWN msgpack array (`encode_raw_document_rows`
    // per chunk), so the chunks are accumulated separately and merged into a
    // single msgpack array at the end. Raw byte concatenation would leave every
    // chunk after the first as a trailing array that downstream single-array
    // decoders silently drop — truncating a streamed scan to `stream_chunk_size`
    // rows. The byte budget is enforced on the running total of raw chunk bytes
    // (the memory actually held), which is `>=` the merged-array size.
    let mut chunks: Vec<Vec<u8>> = Vec::new();
    let mut total_bytes: usize = 0;
    let mut final_response_meta: Option<Response> = None;

    loop {
        let Some(resp) = rx.recv().await else { break };
        if resp.partial {
            total_bytes = total_bytes.saturating_add(resp.payload.len());
            if total_bytes > max_result_bytes {
                return Err(DispatchCollectError::OverBudget { bytes: total_bytes });
            }
            chunks.push(resp.payload.to_vec());
        } else if chunks.is_empty() {
            // Non-streaming fast path: a single terminal frame is returned
            // unmodified (writes, point reads, DDL, counts, single-chunk scans).
            return Ok(resp);
        } else if resp.status == Status::Error {
            // The producer ended the stream by failing — a deadline, a budget,
            // a decode error. The chunks already collected are an arbitrary
            // prefix of the answer, so they are dropped: an error response
            // that carried rows would let a caller render a truncated result
            // set as if the statement had completed.
            return Ok(Response {
                payload: Payload::empty(),
                ..resp
            });
        } else {
            total_bytes = total_bytes.saturating_add(resp.payload.len());
            if total_bytes > max_result_bytes {
                return Err(DispatchCollectError::OverBudget { bytes: total_bytes });
            }
            chunks.push(resp.payload.to_vec());
            final_response_meta = Some(resp);
            break;
        }
    }

    let Some(meta) = final_response_meta else {
        return Err(DispatchCollectError::ChannelClosed);
    };
    match crate::control::server::payload_merge::merge_msgpack_arrays(&chunks) {
        Ok(merged) => Ok(Response {
            payload: Payload::from_vec(merged),
            ..meta
        }),
        Err(error) => Err(DispatchCollectError::Unmergeable {
            response: Box::new(Response {
                payload: Payload::empty(),
                ..meta
            }),
            error,
        }),
    }
}

/// What one deadline-bounded collect needs to name its outcome.
pub(crate) struct DeadlineCollect<'a> {
    /// The dispatched request this channel answers. Rides on the deadline
    /// error so a client can correlate the cancelled statement.
    pub request_id: RequestId,
    /// The statement's deadline — the same instant stamped on the envelope,
    /// so the Control-Plane wait and the Data-Plane execution expire together.
    pub deadline: Instant,
    /// Total payload ceiling across streamed partials.
    pub max_result_bytes: usize,
    /// Names the collecting site in an over-budget message, e.g.
    /// `"gather on core 3"`.
    pub context: &'a str,
}

/// Collect one dispatched request's bounded response, stopping at the
/// statement's deadline.
///
/// EVERY exit that ends because the deadline elapsed reports
/// [`crate::Error::DeadlineExceeded`]. One condition produces one error
/// variant, so a client sees SQLSTATE `57014` for its own timeout whichever
/// half of the race won — the Data Plane refusing an expired task, or this
/// timer firing while a core is still inside a stage with no safe point.
///
/// A producer that stopped after the deadline passed stopped BECAUSE the
/// statement ran out of time. Reporting the closed channel there would report
/// the symptom and hand the client a generic internal error for its own
/// timeout.
pub(crate) async fn collect_under_deadline(
    rx: &mut crate::control::ResponseReceiver,
    params: DeadlineCollect<'_>,
) -> crate::Result<Response> {
    let DeadlineCollect {
        request_id,
        deadline,
        max_result_bytes,
        context,
    } = params;
    let deadline_error = || crate::Error::DeadlineExceeded { request_id };

    match tokio::time::timeout_at(
        tokio::time::Instant::from_std(deadline),
        collect_bounded_response(rx, max_result_bytes),
    )
    .await
    {
        Err(_) => Err(deadline_error()),
        Ok(Ok(response)) => Ok(response),
        Ok(Err(DispatchCollectError::OverBudget { bytes })) => {
            Err(crate::Error::ExecutionLimitExceeded {
                detail: format!(
                    "{context} exceeded max_query_result_bytes \
                     ({bytes} > {max_result_bytes} bytes)"
                ),
            })
        }
        Ok(Err(DispatchCollectError::ChannelClosed)) if Instant::now() >= deadline => {
            Err(deadline_error())
        }
        Ok(Err(DispatchCollectError::ChannelClosed)) => Err(crate::Error::Dispatch {
            detail: format!("{context} channel closed"),
        }),
        Ok(Err(DispatchCollectError::Unmergeable { error, .. })) => Err(error),
    }
}

#[cfg(test)]
#[path = "collect_tests.rs"]
mod collect_budget_tests;
