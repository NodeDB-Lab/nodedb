// SPDX-License-Identifier: BUSL-1.1

//! Durable streaming result abstraction.
//!
//! A dispatched scan returns its rows as a sequence of `Response` frames over a
//! `ResponseReceiver` (see `RequestTracker::register`):
//! several `partial: true` frames followed by one terminal (`partial: false`)
//! frame, each carrying a standalone msgpack-array payload of rows
//! (`encode_raw_document_rows`).
//!
//! This module turns that per-request channel into a [`ResultStream`] — a
//! `futures::Stream` of [`RowBatch`]es, one batch per frame — so consumers can
//! pull rows incrementally instead of materializing the whole result. The
//! [`materialize`] helper is the dual: it drains a `ResultStream` back into one
//! merged msgpack array for byte-demanding consumers that still need the
//! fully-collected result.

use crate::bridge::envelope::Status;
use crate::control::local_dispatch::reject_data_plane_error;
use crate::control::server::payload_merge::merge_msgpack_arrays;
use crate::types::Lsn;

/// One streamed frame of rows.
///
/// `payload` is a standalone msgpack array (the exact bytes produced by a single
/// Data-Plane scan chunk); `watermark_lsn` is that frame's read watermark and
/// `read_vshards` the vShards it read.
pub struct RowBatch {
    /// Standalone msgpack array of row elements for this frame.
    pub payload: Vec<u8>,
    /// Watermark LSN reported by the Data Plane for this frame.
    pub watermark_lsn: Lsn,
    /// The vShards this frame read. The transaction read-set homes an entry
    /// on each. Distinct from the core-global `watermark_lsn`.
    pub read_vshards: crate::types::ReadShards,
}

/// A pinned, boxed stream of [`RowBatch`]es, fallible per item.
pub type ResultStream =
    std::pin::Pin<Box<dyn futures::Stream<Item = crate::Result<RowBatch>> + Send>>;

/// Adapt a per-request response channel into a [`ResultStream`].
///
/// Each `Response` frame becomes one [`RowBatch`]. A running byte total over all
/// frames is enforced against `max_result_bytes`; exceeding it ends the stream
/// with `ExecutionLimitExceeded`. A terminal `Status::Error` frame ends the
/// stream with the typed error its code maps to — except when
/// `tolerate_not_found` is set and the error code is `NotFound`, in which case
/// the stream simply ends cleanly (the shard had no matching rows). The stream
/// ends after the terminal (`!partial`) frame is yielded, or when the channel
/// closes.
pub(crate) fn stream_response_channel(
    mut rx: crate::control::ResponseReceiver,
    max_result_bytes: usize,
    tolerate_not_found: bool,
) -> ResultStream {
    Box::pin(async_stream::try_stream! {
        let mut total: usize = 0;
        while let Some(resp) = rx.recv().await {
            if resp.status == Status::Error {
                if tolerate_not_found
                    && matches!(
                        resp.error_code.as_deref(),
                        Some(crate::bridge::envelope::ErrorCode::NotFound)
                    )
                {
                    // No rows on this source — end the stream cleanly.
                    return;
                }
                // Every other code becomes the typed error the one
                // Data-Plane-code conversion the crate owns produces, so a
                // deadline crosses this boundary as the statement's own
                // timeout (`57014`) and a division by zero as `22012`. A
                // `{ec:?}` dump into a generic dispatch failure made every
                // condition reach the client as `XX000`.
                let error = match reject_data_plane_error(&resp) {
                    Err(error) => error,
                    // `NotFound` is the one code that conversion reads as an
                    // empty observation rather than an error. This stream
                    // declined to tolerate it, so it stops here with the
                    // code's own class.
                    Ok(()) => crate::Error::DataPlane(
                        crate::bridge::envelope::ErrorCode::NotFound,
                    ),
                };
                Err(error)?;
                return;
            }

            total = total.saturating_add(resp.payload.len());
            if total > max_result_bytes {
                Err(crate::Error::ExecutionLimitExceeded {
                    detail: format!(
                        "query result exceeded max_query_result_bytes \
                         ({total} > {max_result_bytes} bytes)"
                    ),
                })?;
                return;
            }

            let is_terminal = !resp.partial;
            yield RowBatch {
                payload: resp.payload.to_vec(),
                watermark_lsn: resp.watermark_lsn,
                read_vshards: resp.read_vshards,
            };
            if is_terminal {
                return;
            }
        }
    })
}

/// Drain a [`ResultStream`] into a single merged msgpack array and the maximum
/// watermark LSN seen.
///
/// The dual of [`stream_response_channel`] for consumers that need the full
/// collected result as bytes (native, gateway, internal funnel paths).
pub(crate) async fn materialize(mut stream: ResultStream) -> crate::Result<(Vec<u8>, Lsn)> {
    use futures::StreamExt;

    let mut payloads: Vec<Vec<u8>> = Vec::new();
    let mut max_lsn = Lsn::ZERO;
    while let Some(batch) = stream.next().await {
        let batch = batch?;
        if batch.watermark_lsn > max_lsn {
            max_lsn = batch.watermark_lsn;
        }
        payloads.push(batch.payload);
    }
    Ok((merge_msgpack_arrays(&payloads)?, max_lsn))
}

#[cfg(test)]
#[path = "result_stream_tests.rs"]
mod tests;
