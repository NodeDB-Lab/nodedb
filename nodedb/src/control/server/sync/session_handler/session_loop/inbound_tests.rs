// SPDX-License-Identifier: BUSL-1.1

use super::*;
use tokio::net::{TcpListener, TcpStream};
use tokio_tungstenite::tungstenite::protocol::Role;

async fn server_socket() -> (Ws, TcpStream) {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let address = listener.local_addr().expect("local address");
    let (client, server) = tokio::join!(TcpStream::connect(address), listener.accept());
    let (server, _) = server.expect("accept");
    let ws = WebSocketStream::from_raw_socket(server, Role::Server, None).await;
    (ws, client.expect("connect"))
}

#[tokio::test]
async fn undecodable_delta_push_closes_the_session() {
    let (mut ws, _client) = server_socket().await;
    let mut session = SyncSession::new("garbage-delta".to_owned());
    session.authenticated = true;
    let mut channels = SessionChannels::default();
    let shared = None;
    // A MessagePack string body decodes as no DeltaPushMsg.
    let frame = SyncFrame::try_encode(SyncMessageType::DeltaPush, &"not a message".to_string())
        .expect("encode");

    let flow = handle_frame(
        &mut ws,
        InboundCtx {
            session: &mut session,
            channels: &mut channels,
            shared: &shared,
            session_id: "garbage-delta",
        },
        &frame,
    )
    .await;

    assert_eq!(flow, Flow::Break);
    assert_eq!(session.mutations_processed, 0);
}

#[tokio::test]
async fn oversized_vector_clock_sync_closes_session_with_policy_frame() {
    use futures::StreamExt;
    use std::collections::HashMap;

    use crate::control::server::sync::session::clock_ping::MAX_VECTOR_CLOCK_COLLECTIONS;
    use crate::control::server::sync::wire::VectorClockSyncMsg;

    let (mut ws, client) = server_socket().await;
    let mut client_ws = WebSocketStream::from_raw_socket(client, Role::Client, None).await;
    let mut session = SyncSession::new("oversized-clock".to_owned());
    session.authenticated = true;
    let mut channels = SessionChannels::default();
    let shared = None;

    let mut clocks = HashMap::with_capacity(MAX_VECTOR_CLOCK_COLLECTIONS + 1);
    for i in 0..=MAX_VECTOR_CLOCK_COLLECTIONS {
        clocks.insert(format!("c_{i}"), i as u64);
    }
    let frame = SyncFrame::try_encode(
        SyncMessageType::VectorClockSync,
        &VectorClockSyncMsg {
            clocks,
            sender_id: 1,
        },
    )
    .expect("encode");

    let flow = handle_frame(
        &mut ws,
        InboundCtx {
            session: &mut session,
            channels: &mut channels,
            shared: &shared,
            session_id: "oversized-clock",
        },
        &frame,
    )
    .await;

    assert_eq!(flow, Flow::Break);
    assert!(session.server_clock.is_empty());

    let msg = client_ws
        .next()
        .await
        .expect("close frame delivered")
        .expect("valid ws message");
    match msg {
        Message::Close(Some(close)) => {
            assert_eq!(close.code, CloseCode::Policy);
            assert!(close.reason.contains("vector_clock_collections"));
        }
        other => panic!("expected CloseFrame(Policy), got {other:?}"),
    }
}
