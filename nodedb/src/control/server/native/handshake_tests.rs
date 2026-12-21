use super::*;
use nodedb_types::protocol::handshake::{CAP_MSGPACK, CAP_STREAMING, HELLO_MAGIC};
use tokio::io::duplex;

/// Run a server handshake concurrently with a simulated client that sends
/// `client_bytes` then shuts down its write side.
///
/// Returns `(server_result, bytes_sent_to_client)`.
async fn server_shake(client_bytes: Vec<u8>) -> (crate::Result<u16>, Vec<u8>) {
    server_shake_with_limits(client_bytes, Limits::default()).await
}

async fn server_shake_with_limits(
    client_bytes: Vec<u8>,
    limits: Limits,
) -> (crate::Result<u16>, Vec<u8>) {
    // client_end ↔ server_end: writes on one side are reads on the other.
    let (mut client_end, mut server_end) = duplex(4096);

    // Simulate the client: write its bytes, then half-close.
    let client_task = tokio::spawn(async move {
        tokio::io::AsyncWriteExt::write_all(&mut client_end, &client_bytes)
            .await
            .unwrap();
        tokio::io::AsyncWriteExt::shutdown(&mut client_end)
            .await
            .unwrap();
        // Read whatever the server replied (becomes the response buffer).
        let mut response = Vec::new();
        tokio::io::AsyncReadExt::read_to_end(&mut client_end, &mut response)
            .await
            .unwrap();
        response
    });

    let result = perform_server_handshake(&mut server_end, &limits).await;
    // Close server's write side so the client task can finish read_to_end.
    drop(server_end);

    let response = client_task.await.unwrap();
    (result, response)
}

#[tokio::test]
async fn happy_path() {
    let hello = HelloFrame::current().encode();
    let (result, response) = server_shake(hello.to_vec()).await;
    assert!(result.is_ok(), "expected Ok, got {result:?}");
    assert_eq!(result.unwrap(), 1);

    // Parse the ack.
    let ack = HelloAckFrame::decode(&response).expect("should be valid ack");
    assert_eq!(ack.proto_version, 1);
    assert!(ack.server_version.contains("NodeDB"));
}

#[tokio::test]
async fn bad_magic_rejected() {
    let mut buf = HelloFrame::current().encode();
    buf[0] = 0xFF; // corrupt magic
    let (result, response) = server_shake(buf.to_vec()).await;
    assert!(result.is_err());

    let err = HelloErrorFrame::decode(&response).expect("should be a HelloErrorFrame");
    assert_eq!(err.code, HelloErrorCode::BadMagic);
}

#[tokio::test]
async fn version_mismatch_rejected() {
    // Build a hello where client speaks versions 99..100 (no overlap with server's 1..1).
    let frame = HelloFrame {
        proto_min: 99,
        proto_max: 100,
        capabilities: CAP_MSGPACK | CAP_STREAMING,
    }
    .encode();
    let (result, response) = server_shake(frame.to_vec()).await;
    assert!(result.is_err());

    let err = HelloErrorFrame::decode(&response).expect("should be a HelloErrorFrame");
    assert_eq!(err.code, HelloErrorCode::VersionMismatch);
}

#[tokio::test]
async fn short_read_returns_error() {
    // Only 4 bytes — way too short for a HelloFrame.
    let (result, _) = server_shake(vec![b'N', b'D', b'B', 0x01]).await;
    assert!(result.is_err());
}

#[tokio::test]
async fn malformed_frame_rejected() {
    // 16 bytes but wrong magic.
    let mut bad = [0u8; 16];
    bad[..4].copy_from_slice(b"XXXX");
    let (result, response) = server_shake(bad.to_vec()).await;
    assert!(result.is_err());

    let err = HelloErrorFrame::decode(&response).expect("should be a HelloErrorFrame");
    assert_eq!(err.code, HelloErrorCode::BadMagic);
}

#[test]
fn negotiate_version_overlap() {
    assert_eq!(negotiate_version(1, 3), Some(1)); // only server version 1 available
    assert_eq!(negotiate_version(1, 1), Some(1));
}

#[test]
fn negotiate_version_no_overlap() {
    assert_eq!(negotiate_version(2, 5), None);
    assert_eq!(negotiate_version(0, 0), None);
}

#[test]
fn negotiate_version_below_minimum() {
    // Client range entirely below server minimum — no overlap.
    if PROTO_VERSION_MIN == 0 {
        return; // no version below 0; skip
    }
    let below = PROTO_VERSION_MIN - 1;
    assert_eq!(negotiate_version(0, below), None);
}

#[test]
fn negotiate_version_above_maximum() {
    // Client range entirely above server maximum — no overlap.
    let above_min = PROTO_VERSION_MAX.saturating_add(1);
    let above_max = PROTO_VERSION_MAX.saturating_add(5);
    assert_eq!(negotiate_version(above_min, above_max), None);
}

#[tokio::test]
async fn handshake_rejects_lower_wire_version() {
    // Client speaks versions 0..(MIN-1) — no overlap with server range.
    if PROTO_VERSION_MIN == 0 {
        return; // no version below 0; skip
    }
    let frame = HelloFrame {
        proto_min: 0,
        proto_max: PROTO_VERSION_MIN - 1,
        capabilities: CAP_MSGPACK | CAP_STREAMING,
    }
    .encode();
    let (result, response) = server_shake(frame.to_vec()).await;
    assert!(result.is_err());

    let err = HelloErrorFrame::decode(&response).expect("should be a HelloErrorFrame");
    assert_eq!(err.code, HelloErrorCode::VersionMismatch);
}

#[tokio::test]
async fn handshake_rejects_higher_wire_version() {
    // Client speaks versions above server maximum — no overlap.
    let frame = HelloFrame {
        proto_min: PROTO_VERSION_MAX + 1,
        proto_max: PROTO_VERSION_MAX + 5,
        capabilities: CAP_MSGPACK | CAP_STREAMING,
    }
    .encode();
    let (result, response) = server_shake(frame.to_vec()).await;
    assert!(result.is_err());

    let err = HelloErrorFrame::decode(&response).expect("should be a HelloErrorFrame");
    assert_eq!(err.code, HelloErrorCode::VersionMismatch);
}

#[test]
fn hello_magic_correct() {
    // b"NDBH" = 0x4E44_4248 in big-endian
    assert_eq!(HELLO_MAGIC.to_be_bytes(), *b"NDBH");
}

#[tokio::test]
async fn limits_propagated_in_ack() {
    let limits = Limits {
        max_vector_dim: Some(768),
        max_top_k: Some(500),
        max_scan_limit: None,
        max_batch_size: Some(100),
        max_crdt_delta_bytes: None,
        max_query_text_bytes: Some(1024),
        max_graph_depth: Some(6),
    };
    let hello = HelloFrame::current().encode();
    let (result, response) = server_shake_with_limits(hello.to_vec(), limits.clone()).await;
    assert!(result.is_ok());
    let ack = HelloAckFrame::decode(&response).expect("valid ack");
    assert_eq!(ack.limits.max_vector_dim, Some(768));
    assert_eq!(ack.limits.max_top_k, Some(500));
    assert_eq!(ack.limits.max_scan_limit, None);
    assert_eq!(ack.limits.max_batch_size, Some(100));
    assert_eq!(ack.limits.max_crdt_delta_bytes, None);
    assert_eq!(ack.limits.max_query_text_bytes, Some(1024));
    assert_eq!(ack.limits.max_graph_depth, Some(6));
}
