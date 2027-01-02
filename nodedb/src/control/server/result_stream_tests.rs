use super::*;
use crate::bridge::envelope::{ErrorCode, Payload, Response};
use crate::control::server::payload_merge::{encode_msgpack_array, extract_msgpack_elements};
use crate::types::RequestId;
use tokio::sync::mpsc;

/// A standalone msgpack array of `n` one-byte elements — the shape of a
/// streamed scan chunk.
fn array_payload(n: usize) -> Vec<u8> {
    let rows: Vec<Vec<u8>> = (0..n).map(|i| vec![(i % 128) as u8]).collect();
    encode_msgpack_array(&rows)
}

fn partial(n: usize) -> Response {
    Response {
        request_id: RequestId::new(1),
        status: Status::Partial,
        attempt: 1,
        partial: true,
        payload: Payload::from_vec(array_payload(n)),
        watermark_lsn: Lsn::ZERO,
        error_code: None,
        stage_vote: None,
        read_vshards: crate::types::ReadShards::new(),
        write_set: Vec::new(),
        read_surrogates: None,
    }
}

fn final_frame(n: usize) -> Response {
    Response {
        request_id: RequestId::new(1),
        status: Status::Ok,
        attempt: 1,
        partial: false,
        payload: Payload::from_vec(array_payload(n)),
        watermark_lsn: Lsn::ZERO,
        error_code: None,
        stage_vote: None,
        read_vshards: crate::types::ReadShards::new(),
        write_set: Vec::new(),
        read_surrogates: None,
    }
}

fn raw_partial(bytes: usize) -> Response {
    Response {
        request_id: RequestId::new(1),
        status: Status::Partial,
        attempt: 1,
        partial: true,
        payload: Payload::from_vec(vec![0u8; bytes]),
        watermark_lsn: Lsn::ZERO,
        error_code: None,
        stage_vote: None,
        read_vshards: crate::types::ReadShards::new(),
        write_set: Vec::new(),
        read_surrogates: None,
    }
}

fn error_frame(code: ErrorCode) -> Response {
    Response {
        request_id: RequestId::new(1),
        status: Status::Error,
        attempt: 1,
        partial: false,
        payload: Payload::empty(),
        watermark_lsn: Lsn::ZERO,
        error_code: Some(Box::new(code)),
        stage_vote: None,
        read_vshards: crate::types::ReadShards::new(),
        write_set: Vec::new(),
        read_surrogates: None,
    }
}

#[tokio::test]
async fn materialize_merges_all_batches() {
    let (tx, rx) = mpsc::channel(8);
    tx.send(partial(1000)).await.unwrap();
    tx.send(partial(1000)).await.unwrap();
    tx.send(final_frame(500)).await.unwrap();
    drop(tx);
    let stream = stream_response_channel(
        crate::control::ResponseReceiver::from_channel(rx),
        1 << 20,
        false,
    );
    let (merged, _lsn) = materialize(stream).await.unwrap();
    assert_eq!(
        extract_msgpack_elements(&merged).unwrap().len(),
        2500,
        "three array batches must materialize into one array of all rows"
    );
}

#[tokio::test]
async fn over_budget_errors() {
    let (tx, rx) = mpsc::channel(8);
    tx.send(raw_partial(600)).await.unwrap();
    tx.send(raw_partial(600)).await.unwrap();
    drop(tx);
    let stream = stream_response_channel(
        crate::control::ResponseReceiver::from_channel(rx),
        1000,
        false,
    );
    let err = materialize(stream).await.unwrap_err();
    assert!(matches!(err, crate::Error::ExecutionLimitExceeded { .. }));
}

/// A batch that is not a msgpack array fails the materialize instead of
/// reading as one row.
#[tokio::test]
async fn a_non_array_batch_is_refused() {
    let (tx, rx) = mpsc::channel(8);
    tx.send(partial(2)).await.unwrap();
    let mut last = final_frame(0);
    // fixmap of 1: "k" => 1.
    last.payload = Payload::from_vec(vec![0x81, 0xa1, b'k', 1]);
    tx.send(last).await.unwrap();
    drop(tx);
    let stream = stream_response_channel(
        crate::control::ResponseReceiver::from_channel(rx),
        1 << 20,
        false,
    );
    match materialize(stream).await {
        Err(crate::Error::Codec { .. }) => {}
        other => panic!("expected a codec error, got {other:?}"),
    }
}

/// A terminal error frame ends the stream with the typed error its code
/// maps to. Collapsing every code into one generic variant is what made a
/// client's own timeout arrive as an internal failure.
#[tokio::test]
async fn terminal_error_frame_keeps_its_typed_error() {
    let (tx, rx) = mpsc::channel(8);
    tx.send(partial(10)).await.unwrap();
    tx.send(error_frame(ErrorCode::ResourcesExhausted))
        .await
        .unwrap();
    drop(tx);
    let stream = stream_response_channel(
        crate::control::ResponseReceiver::from_channel(rx),
        1 << 20,
        false,
    );
    match materialize(stream).await {
        Err(crate::Error::DataPlane(ErrorCode::ResourcesExhausted)) => {}
        other => panic!("expected the shard's own code, got {other:?}"),
    }
}

/// A shard that stopped because the statement ran out of time reports the
/// deadline through this adapter too, so a streamed SELECT answers the same
/// SQLSTATE a materialized one does.
#[tokio::test]
async fn terminal_deadline_frame_reports_the_deadline() {
    let (tx, rx) = mpsc::channel(8);
    tx.send(partial(10)).await.unwrap();
    tx.send(error_frame(ErrorCode::DeadlineExceeded))
        .await
        .unwrap();
    drop(tx);
    let stream = stream_response_channel(
        crate::control::ResponseReceiver::from_channel(rx),
        1 << 20,
        false,
    );
    match materialize(stream).await {
        Err(crate::Error::DeadlineExceeded { request_id }) => {
            assert_eq!(request_id, RequestId::new(1));
        }
        other => panic!("expected the deadline variant, got {other:?}"),
    }
}

/// An untolerated `NotFound` still stops the stream rather than reading as
/// an empty success, and keeps its typed code.
#[tokio::test]
async fn untolerated_not_found_errors() {
    let (tx, rx) = mpsc::channel(8);
    tx.send(error_frame(ErrorCode::NotFound)).await.unwrap();
    drop(tx);
    let stream = stream_response_channel(
        crate::control::ResponseReceiver::from_channel(rx),
        1 << 20,
        false,
    );
    match materialize(stream).await {
        Err(crate::Error::DataPlane(ErrorCode::NotFound)) => {}
        other => panic!("expected the typed NotFound refusal, got {other:?}"),
    }
}

#[tokio::test]
async fn not_found_tolerated_ends_cleanly() {
    let (tx, rx) = mpsc::channel(8);
    tx.send(error_frame(ErrorCode::NotFound)).await.unwrap();
    drop(tx);
    let stream = stream_response_channel(
        crate::control::ResponseReceiver::from_channel(rx),
        1 << 20,
        true,
    );
    let (merged, _lsn) = materialize(stream).await.unwrap();
    assert_eq!(
        extract_msgpack_elements(&merged).unwrap().len(),
        0,
        "tolerated NotFound yields an empty result, not an error"
    );
}
