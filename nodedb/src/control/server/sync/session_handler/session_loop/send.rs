// SPDX-License-Identifier: BUSL-1.1

//! The one way a sync session writes to its WebSocket.
//!
//! A write to a client that stops reading blocks once the socket buffers
//! fill. Every send therefore races the session's kill and a send timeout.
//! A send that loses either race counts as failed, and the session closes.
//! A stalled client never holds a killed session open.

use std::future::Future;
use std::time::Duration;

use futures::{Sink, SinkExt};
use tokio::sync::watch;
use tokio_tungstenite::WebSocketStream;
use tokio_tungstenite::tungstenite::Message;

use crate::control::security::sessions::{KillReason, kill_signal_ended};
use crate::control::server::sync::session::SyncSession;
use crate::control::server::sync::wire::SyncFrame;

type Ws = WebSocketStream<tokio::net::TcpStream>;

/// The longest one WebSocket send waits for the client to take the bytes.
///
/// A client that takes no bytes for this long is not reading. Its pushes
/// pile up behind it, so the session closes and the client reconnects.
const SEND_TIMEOUT: Duration = Duration::from_secs(10);

/// Send `msg` on `sink`, racing `killed` and [`SEND_TIMEOUT`]. Returns
/// whether the send completed. A kill wins over a send that is ready at the
/// same time.
async fn send_racing<S, K>(sink: &mut S, killed: K, msg: Message) -> bool
where
    S: Sink<Message> + Unpin,
    K: Future,
{
    tokio::select! {
        biased;
        _ = killed => false,
        sent = tokio::time::timeout(SEND_TIMEOUT, sink.send(msg)) => matches!(sent, Ok(Ok(()))),
    }
}

/// The kill receiver of `session`. `None` when the session has no binding,
/// and then the kill never fires.
pub(super) fn kill_of(session: &SyncSession) -> Option<watch::Receiver<KillReason>> {
    session
        .binding
        .as_ref()
        .map(|binding| binding.kill_signal())
}

/// Send `msg` to the session's client. Returns whether it went out.
pub(in super::super) async fn send_message(
    ws: &mut Ws,
    session: &SyncSession,
    msg: Message,
) -> bool {
    let mut kill = kill_of(session);
    send_racing(ws, kill_signal_ended(&mut kill), msg).await
}

/// Send encoded frame bytes to the session's client.
pub(in super::super) async fn send_bytes(
    ws: &mut Ws,
    session: &SyncSession,
    bytes: Vec<u8>,
) -> bool {
    send_message(ws, session, Message::Binary(bytes.into())).await
}

/// Send `frame` to the session's client.
pub(in super::super) async fn send_frame(
    ws: &mut Ws,
    session: &SyncSession,
    frame: &SyncFrame,
) -> bool {
    send_bytes(ws, session, frame.to_bytes()).await
}

#[cfg(test)]
#[path = "send_tests.rs"]
mod tests;
