// SPDX-License-Identifier: BUSL-1.1

//! Response emission helpers for document scans.
//!
//! Rows go out as msgpack passthrough via `encode_raw_document_rows`, in
//! chunks when the row count exceeds `stream_chunk_size`. An inline plan
//! answers its caller, so its rows go out in one response.
//!
//! A chunk boundary is a deadline safe point. A statement that goes over
//! mid-stream returns a terminal `DeadlineExceeded` frame instead of its last
//! chunk. The Control Plane's collect keeps the frame's error status and drops
//! the accumulated rows, so a timed-out stream reaches the client as SQLSTATE
//! `57014` and never as a short result set. A chunk the response ring refuses
//! ends the stream the same way, with a terminal `ResourcesExhausted` frame.
//!
//! Every stream ends in a terminal frame. The collect drains `Partial` frames
//! until a terminal one arrives.

use tracing::warn;

use crate::bridge::dispatch::BridgeResponse;
use crate::bridge::envelope::{ErrorCode, Response};
use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::response_codec;
use crate::data::executor::task::ExecutionTask;

impl CoreLoop {
    /// Send raw document rows with msgpack passthrough (no decode+re-encode).
    pub(in crate::data::executor) fn send_document_rows_raw(
        &mut self,
        task: &ExecutionTask,
        rows: &[(String, Vec<u8>)],
        chunk_size: usize,
    ) -> Response {
        // An inline plan's caller reads one response.
        if self.run_mode.inline || rows.len() <= chunk_size {
            match response_codec::encode_raw_document_rows(rows) {
                Ok(payload) => self.response_with_payload(task, payload),
                Err(e) => self.response_error(task, ErrorCode::from(e)),
            }
        } else {
            self.stream_chunks_raw(task, rows, chunk_size)
        }
    }

    /// Stream raw document rows in chunks with msgpack passthrough.
    fn stream_chunks_raw(
        &mut self,
        task: &ExecutionTask,
        rows: &[(String, Vec<u8>)],
        chunk_size: usize,
    ) -> Response {
        let deadline = crate::data::executor::deadline::DeadlineCheck::for_task(task);
        let chunks: Vec<_> = rows.chunks(chunk_size).collect();
        let last_idx = chunks.len().saturating_sub(1);
        for (i, chunk) in chunks.iter().enumerate() {
            // Safe point: a chunk boundary. Every partial already pushed stays
            // on the ring, but the terminal frame this returns carries
            // `DeadlineExceeded`, and the Control Plane surfaces the error
            // rather than the rows it collected. See the module docs.
            if deadline.expired_now() {
                return self.response_error(task, ErrorCode::DeadlineExceeded);
            }
            let is_last = i == last_idx;
            match response_codec::encode_raw_document_rows(chunk) {
                Ok(payload) => {
                    if is_last {
                        return self.response_with_payload(task, payload);
                    }
                    let partial = self.response_partial(task, payload);
                    // A refused partial is rows the collector never sees. The
                    // terminal frame reports it, so the collector drops the
                    // rows it holds rather than render a short result.
                    if let Err(e) = self.response_tx.try_push(BridgeResponse { inner: partial }) {
                        warn!(
                            core = self.core_id,
                            error = %e,
                            "streamed scan chunk refused by the response ring"
                        );
                        return self.response_error(task, ErrorCode::ResourcesExhausted);
                    }
                }
                Err(e) => {
                    return self.response_error(task, ErrorCode::from(e));
                }
            }
        }
        self.response_error(
            task,
            ErrorCode::Internal {
                detail: "streaming response incomplete".into(),
            },
        )
    }
}

#[cfg(test)]
#[path = "emit_tests.rs"]
mod tests;
