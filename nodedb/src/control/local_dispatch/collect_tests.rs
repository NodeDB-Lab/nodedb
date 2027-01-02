use super::*;
use crate::bridge::envelope::{Payload, Status};
use crate::types::{Lsn, RequestId};
use tokio::sync::mpsc;

use crate::control::server::payload_merge::{encode_msgpack_array, extract_msgpack_elements};

/// A standalone msgpack array of `n` one-byte elements — the shape a streamed
/// scan chunk has (`encode_raw_document_rows` per chunk).
fn array_payload(n: usize) -> Vec<u8> {
    let rows: Vec<Vec<u8>> = (0..n).map(|i| vec![(i % 128) as u8]).collect();
    encode_msgpack_array(&rows)
}

fn partial_rows(n: usize) -> Response {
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

fn final_rows(n: usize) -> Response {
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

/// Raw (non-array) payload, sized in bytes, for the budget-ceiling tests.
fn partial_bytes(bytes: usize) -> Response {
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

fn final_bytes(bytes: usize) -> Response {
    Response {
        request_id: RequestId::new(1),
        status: Status::Ok,
        attempt: 1,
        partial: false,
        payload: Payload::from_vec(vec![0u8; bytes]),
        watermark_lsn: Lsn::ZERO,
        error_code: None,
        stage_vote: None,
        read_vshards: crate::types::ReadShards::new(),
        write_set: Vec::new(),
        read_surrogates: None,
    }
}

#[tokio::test]
async fn non_streaming_single_response_passes_through() {
    let (tx, rx) = mpsc::channel(4);
    let mut rx = crate::control::ResponseReceiver::from_channel(rx);
    tx.send(final_bytes(100)).await.unwrap();
    drop(tx);
    // Single terminal frame returns unmodified — no merge, exact bytes.
    let resp = collect_bounded_response(&mut rx, 1024).await.unwrap();
    assert_eq!(resp.payload.len(), 100);
}

#[tokio::test]
async fn streaming_merges_all_chunk_arrays() {
    // Three standalone array chunks must merge into ONE array with every
    // element — the regression: raw concatenation kept only the first array.
    let (tx, rx) = mpsc::channel(4);
    let mut rx = crate::control::ResponseReceiver::from_channel(rx);
    tx.send(partial_rows(1000)).await.unwrap();
    tx.send(partial_rows(1000)).await.unwrap();
    tx.send(final_rows(500)).await.unwrap();
    drop(tx);
    let resp = collect_bounded_response(&mut rx, 1 << 20).await.unwrap();
    let elements = extract_msgpack_elements(resp.payload.as_ref()).unwrap();
    assert_eq!(
        elements.len(),
        2500,
        "streamed chunks must merge into one array of all rows, not just the first chunk"
    );
}

/// A streamed chunk that is not a row array does not merge: the collect
/// reports the codec error and keeps the final frame's metadata.
#[tokio::test]
async fn streaming_a_non_array_chunk_is_unmergeable() {
    let (tx, rx) = mpsc::channel(4);
    let mut rx = crate::control::ResponseReceiver::from_channel(rx);
    tx.send(partial_bytes(4)).await.unwrap();
    tx.send(final_rows(2)).await.unwrap();
    drop(tx);
    match collect_bounded_response(&mut rx, 1024).await {
        Err(DispatchCollectError::Unmergeable { response, error }) => {
            assert!(matches!(error, crate::Error::Codec { .. }), "{error:?}");
            assert_eq!(response.status, Status::Ok);
            assert!(response.payload.is_empty());
        }
        other => panic!("expected an unmergeable collect, got {other:?}"),
    }
}

#[tokio::test]
async fn a_deadline_collect_reports_an_unmergeable_chunk_as_its_error() {
    let (tx, rx) = mpsc::channel(4);
    let mut rx = crate::control::ResponseReceiver::from_channel(rx);
    tx.send(partial_bytes(4)).await.unwrap();
    tx.send(final_rows(2)).await.unwrap();
    drop(tx);
    let result = collect_under_deadline(
        &mut rx,
        DeadlineCollect {
            request_id: RequestId::new(7),
            deadline: Instant::now() + std::time::Duration::from_secs(30),
            max_result_bytes: 1024,
            context: "gather on core 0",
        },
    )
    .await;
    assert!(
        matches!(result, Err(crate::Error::Codec { .. })),
        "got {result:?}"
    );
}

#[tokio::test]
async fn streaming_over_budget_on_partial_aborts() {
    let (tx, rx) = mpsc::channel(4);
    let mut rx = crate::control::ResponseReceiver::from_channel(rx);
    tx.send(partial_bytes(600)).await.unwrap();
    tx.send(partial_bytes(600)).await.unwrap();
    drop(tx);
    let err = collect_bounded_response(&mut rx, 1000).await.unwrap_err();
    match err {
        DispatchCollectError::OverBudget { bytes } => assert!(bytes > 1000),
        other => panic!("expected OverBudget, got {other:?}"),
    }
}

#[tokio::test]
async fn streaming_over_budget_on_final_chunk_aborts() {
    let (tx, rx) = mpsc::channel(4);
    let mut rx = crate::control::ResponseReceiver::from_channel(rx);
    tx.send(partial_bytes(500)).await.unwrap();
    tx.send(final_bytes(600)).await.unwrap();
    drop(tx);
    let err = collect_bounded_response(&mut rx, 1000).await.unwrap_err();
    assert!(matches!(err, DispatchCollectError::OverBudget { .. }));
}

#[tokio::test]
async fn a_collect_past_the_deadline_reports_the_deadline() {
    let (_tx, rx) = mpsc::channel(4);
    let mut rx = crate::control::ResponseReceiver::from_channel(rx);
    let result = collect_under_deadline(
        &mut rx,
        DeadlineCollect {
            request_id: RequestId::new(4),
            deadline: Instant::now(),
            max_result_bytes: 1024,
            context: "gather on core 0",
        },
    )
    .await;
    match result {
        Err(crate::Error::DeadlineExceeded { request_id }) => {
            assert_eq!(request_id, RequestId::new(4));
        }
        other => panic!("expected the deadline variant, got {other:?}"),
    }
}

#[tokio::test]
async fn a_producer_that_stopped_after_the_deadline_reports_the_deadline() {
    // The channel closes rather than answering, and the deadline has
    // already passed: the closure follows from the statement running out
    // of time, so reporting it would report the symptom.
    let (tx, rx) = mpsc::channel(4);
    let mut rx = crate::control::ResponseReceiver::from_channel(rx);
    tx.send(partial_bytes(10)).await.unwrap();
    drop(tx);
    let result = collect_under_deadline(
        &mut rx,
        DeadlineCollect {
            request_id: RequestId::new(5),
            deadline: Instant::now(),
            max_result_bytes: 1024,
            context: "gather on core 0",
        },
    )
    .await;
    assert!(
        matches!(result, Err(crate::Error::DeadlineExceeded { .. })),
        "got {result:?}"
    );
}

#[tokio::test]
async fn a_producer_that_stopped_inside_the_budget_reports_the_closure() {
    let (tx, rx) = mpsc::channel(4);
    let mut rx = crate::control::ResponseReceiver::from_channel(rx);
    tx.send(partial_bytes(10)).await.unwrap();
    drop(tx);
    let result = collect_under_deadline(
        &mut rx,
        DeadlineCollect {
            request_id: RequestId::new(6),
            deadline: Instant::now() + std::time::Duration::from_secs(30),
            max_result_bytes: 1024,
            context: "gather on core 0",
        },
    )
    .await;
    assert!(
        matches!(result, Err(crate::Error::Dispatch { .. })),
        "got {result:?}"
    );
}

#[tokio::test]
async fn channel_closed_without_final_is_explicit_error() {
    let (tx, rx) = mpsc::channel(4);
    let mut rx = crate::control::ResponseReceiver::from_channel(rx);
    tx.send(partial_bytes(10)).await.unwrap();
    drop(tx);
    let err = collect_bounded_response(&mut rx, 1024).await.unwrap_err();
    assert!(matches!(err, DispatchCollectError::ChannelClosed));
}
