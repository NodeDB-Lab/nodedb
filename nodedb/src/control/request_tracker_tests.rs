use super::*;
use crate::bridge::envelope::{Payload, Status};
use crate::types::Lsn;

fn make_response(id: u64) -> Response {
    Response {
        request_id: RequestId::new(id),
        status: Status::Ok,
        attempt: 1,
        partial: false,
        payload: Payload::empty(),
        watermark_lsn: Lsn::ZERO,
        error_code: None,
        stage_vote: None,
        read_vshards: crate::types::ReadShards::new(),
        write_set: Vec::new(),
        read_surrogates: None,
    }
}

fn make_partial(id: u64, data: &str) -> Response {
    Response {
        request_id: RequestId::new(id),
        status: Status::Partial,
        attempt: 1,
        partial: true,
        payload: Payload::from_vec(data.as_bytes().to_vec()),
        watermark_lsn: Lsn::ZERO,
        error_code: None,
        stage_vote: None,
        read_vshards: crate::types::ReadShards::new(),
        write_set: Vec::new(),
        read_surrogates: None,
    }
}

#[tokio::test]
async fn register_and_complete() {
    let tracker = RequestTracker::new();
    let mut rx = tracker.register(RequestId::new(1));
    assert_eq!(tracker.in_flight(), 1);

    assert!(tracker.complete(make_response(1)));
    assert_eq!(tracker.in_flight(), 0);

    let resp = rx.recv().await.unwrap();
    assert_eq!(resp.request_id, RequestId::new(1));
}

#[test]
fn complete_unknown_returns_false() {
    let tracker = RequestTracker::new();
    assert!(!tracker.complete(make_response(999)));
}

#[test]
fn cancel_removes_pending() {
    let tracker = RequestTracker::new();
    let _rx = tracker.register(RequestId::new(5));
    assert_eq!(tracker.in_flight(), 1);
    tracker.cancel(&RequestId::new(5));
    assert_eq!(tracker.in_flight(), 0);
}

#[tokio::test]
async fn streaming_partial_then_final() {
    let tracker = RequestTracker::new();
    let mut rx = tracker.register(RequestId::new(10));

    assert!(tracker.complete(make_partial(10, "chunk1")));
    assert_eq!(tracker.in_flight(), 1);
    assert!(tracker.complete(make_partial(10, "chunk2")));
    assert_eq!(tracker.in_flight(), 1);

    assert!(tracker.complete(make_response(10)));
    assert_eq!(tracker.in_flight(), 0);

    let r1 = rx.recv().await.unwrap();
    assert!(r1.partial);
    let r2 = rx.recv().await.unwrap();
    assert!(r2.partial);
    let r3 = rx.recv().await.unwrap();
    assert!(!r3.partial);
}

#[test]
fn full_channel_signals_backpressure() {
    let tracker = RequestTracker::new();
    let _rx = tracker.register(RequestId::new(7));
    let mut rejected = 0usize;
    for i in 0u32..(REQUEST_CHANNEL_CAPACITY as u32 * 2) {
        if !tracker.complete(make_partial(7, &format!("chunk-{i}"))) {
            rejected += 1;
        }
    }
    assert!(rejected > 0);
    // Entry was evicted on first full-channel hit.
    assert_eq!(tracker.in_flight(), 0);
}

/// A session that stalls with its partial buffer full still receives
/// the final response, after every buffered partial.
#[tokio::test]
async fn a_full_partial_buffer_never_drops_the_final_response() {
    let tracker = RequestTracker::new();
    let mut rx = tracker.register(RequestId::new(11));
    for i in 0..REQUEST_CHANNEL_CAPACITY {
        assert!(tracker.complete(make_partial(11, &format!("chunk-{i}"))));
    }

    assert!(tracker.complete(make_response(11)));

    for _ in 0..REQUEST_CHANNEL_CAPACITY {
        let partial = rx.recv().await.expect("buffered partial");
        assert!(partial.partial);
    }
    let last = rx.recv().await.expect("final response");
    assert!(!last.partial);
    assert!(rx.recv().await.is_none());
}

/// A `recv` dropped while it waits keeps the final response for the
/// next `recv`.
#[tokio::test]
async fn a_cancelled_recv_keeps_the_final_response() {
    let tracker = RequestTracker::new();
    let mut rx = tracker.register(RequestId::new(12));
    let waited = tokio::time::timeout(std::time::Duration::from_millis(10), rx.recv()).await;
    assert!(waited.is_err(), "nothing has arrived yet");

    assert!(tracker.complete(make_response(12)));

    let last = rx.recv().await.expect("final response");
    assert_eq!(last.request_id, RequestId::new(12));
}

/// A receiver dropped before its final response removes its entry, so
/// no entry outlives its reader.
#[test]
fn a_receiver_dropped_before_its_final_removes_its_entry() {
    let tracker = RequestTracker::new();
    let rx = tracker.register(RequestId::new(13));
    assert!(tracker.complete(Response {
        partial: true,
        ..make_response(13)
    }));
    assert_eq!(tracker.in_flight(), 1);

    drop(rx);

    assert_eq!(tracker.in_flight(), 0);
    assert!(!tracker.complete(make_response(13)));
}

/// A receiver dropped after its final response leaves other entries in
/// place.
#[tokio::test]
async fn a_receiver_dropped_after_its_final_touches_no_other_entry() {
    let tracker = RequestTracker::new();
    let mut done = tracker.register(RequestId::new(14));
    let _other = tracker.register(RequestId::new(15));
    assert!(tracker.complete(make_response(14)));
    assert!(done.recv().await.is_some());

    drop(done);

    assert_eq!(tracker.in_flight(), 1);
}
