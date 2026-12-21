// SPDX-License-Identifier: BUSL-1.1

//! The request stream a received leg runs on.
//!
//! The sender puts its client's stream on the wire. The leg runs inside that
//! stream's scope, so every request it fans out to this node's cores lands on
//! the client's stream. A leg with no stream is internal work.

use std::future::Future;

use nodedb_cluster::rpc_codec::{ForwardedStream, TypedClusterError};

use crate::control::server::shared::session::{connection_stream, forwarded_stream};

/// Run `leg` on the stream the request's `stream` field names. A zero
/// connection id is refused.
pub(super) async fn on_request_stream<F: Future>(
    wire: Option<ForwardedStream>,
    leg: F,
) -> Result<F::Output, TypedClusterError> {
    let stream = forwarded_stream::received(wire)?;
    Ok(connection_stream::scoped(stream, leg).await)
}

#[cfg(test)]
#[path = "stream_scope_tests.rs"]
mod tests;
