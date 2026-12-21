// SPDX-License-Identifier: BUSL-1.1

//! Server-side native protocol handshake.
//!
//! Called immediately after TCP (or TLS) accept, before any regular
//! request/response frames are exchanged.
//!
//! # Protocol
//!
//! 1. Server reads exactly 16 bytes (`HelloFrame`) with a 5-second timeout.
//! 2. Server validates magic, checks version overlap, picks `proto_ver`.
//! 3. On success: sends `HelloAckFrame`, returns negotiated `proto_ver`.
//!    On failure: sends `HelloErrorFrame`, closes the write side, returns `Err`.

use std::time::Duration;

use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tracing::debug;

use nodedb_types::protocol::handshake::{
    HelloAckFrame, HelloErrorCode, HelloErrorFrame, HelloFrame, Limits, PROTO_VERSION_MAX,
    PROTO_VERSION_MIN,
};

/// Timeout for reading the `HelloFrame` from a newly-connected client.
const HELLO_READ_TIMEOUT: Duration = Duration::from_secs(5);

/// Negotiate the native protocol version with a newly-connected client.
///
/// Reads a `HelloFrame`, validates it, picks a `proto_ver` in the overlap of
/// `[client_proto_min, client_proto_max]` and `[PROTO_VERSION_MIN, PROTO_VERSION_MAX]`,
/// then sends a `HelloAckFrame` with `limits` embedded.
///
/// On any error, a `HelloErrorFrame` is written, the write side is shut down,
/// and `Err` is returned so the caller can close the connection.
pub async fn perform_server_handshake<S>(stream: &mut S, limits: &Limits) -> crate::Result<u16>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    // ── 1. Read HelloFrame with timeout ─────────────────────────────────
    let mut buf = [0u8; HelloFrame::WIRE_SIZE];
    let read_result = tokio::time::timeout(HELLO_READ_TIMEOUT, stream.read_exact(&mut buf)).await;

    let hello = match read_result {
        Err(_timeout) => {
            send_error(stream, HelloErrorCode::Malformed, "hello read timeout").await;
            return Err(crate::Error::BadRequest {
                detail: "hello frame read timed out".into(),
            });
        }
        Ok(Err(io)) => {
            // Don't bother sending an error frame on a connection-reset/EOF —
            // the peer is already gone.
            return Err(crate::Error::Io(io));
        }
        Ok(Ok(_)) => match HelloFrame::decode(&buf) {
            Some(f) => f,
            None => {
                let msg = "bad hello frame: BadMagic";
                send_error(stream, HelloErrorCode::BadMagic, msg).await;
                return Err(crate::Error::BadRequest { detail: msg.into() });
            }
        },
    };

    debug!(
        proto_min = hello.proto_min,
        proto_max = hello.proto_max,
        capabilities = hello.capabilities,
        "hello received"
    );

    // ── 2. Negotiate version ─────────────────────────────────────────────
    let proto_ver = match negotiate_version(hello.proto_min, hello.proto_max) {
        Some(v) => v,
        None => {
            let msg = format!(
                "client speaks [{}, {}], server speaks [{}, {}]",
                hello.proto_min, hello.proto_max, PROTO_VERSION_MIN, PROTO_VERSION_MAX
            );
            send_error(stream, HelloErrorCode::VersionMismatch, &msg).await;
            return Err(crate::Error::VersionCompat { detail: msg });
        }
    };

    // ── 3. Send HelloAck ─────────────────────────────────────────────────
    let ack = HelloAckFrame {
        proto_version: proto_ver,
        capabilities: hello.capabilities, // echo back what client offered (server supports all for v1)
        server_version: format!("NodeDB/{}", crate::version::VERSION),
        limits: limits.clone(),
    };
    let ack_bytes = ack.encode();
    stream
        .write_all(&ack_bytes)
        .await
        .map_err(crate::Error::Io)?;
    stream.flush().await.map_err(crate::Error::Io)?;

    debug!(proto_version = proto_ver, "handshake complete");
    Ok(proto_ver)
}

/// Pick the highest version in the overlap of client's and server's ranges.
///
/// Returns `None` if there is no overlap.
fn negotiate_version(client_min: u16, client_max: u16) -> Option<u16> {
    let lo = client_min.max(PROTO_VERSION_MIN);
    let hi = client_max.min(PROTO_VERSION_MAX);
    if lo <= hi { Some(hi) } else { None }
}

/// Write a `HelloErrorFrame` and shut down the write side of the stream.
///
/// Errors here are swallowed — we're already on the error path.
async fn send_error<S: AsyncWrite + Unpin>(stream: &mut S, code: HelloErrorCode, msg: &str) {
    let frame = HelloErrorFrame {
        code,
        message: msg.to_string(),
    }
    .encode();
    let _ = stream.write_all(&frame).await;
    let _ = stream.flush().await;
    let _ = stream.shutdown().await;
}

#[cfg(test)]
#[path = "handshake_tests.rs"]
mod tests;
