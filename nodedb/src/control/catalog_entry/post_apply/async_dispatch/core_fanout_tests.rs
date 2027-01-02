use super::*;
use crate::bridge::envelope::Payload;
use crate::control::RequestTracker;
use crate::types::{Lsn, RequestId};

fn answer(id: u64, status: Status, partial: bool) -> Response {
    Response {
        request_id: RequestId::new(id),
        status,
        attempt: 1,
        partial,
        payload: Payload::empty(),
        watermark_lsn: Lsn::ZERO,
        error_code: None,
        stage_vote: None,
        read_vshards: crate::types::ReadShards::new(),
        write_set: Vec::new(),
        read_surrogates: None,
    }
}

/// A core that outlived the dispatch deadline counts by its final
/// answer. Partial frames before it do not decide anything.
#[tokio::test]
async fn a_pending_core_counts_by_its_final_answer() {
    let tracker = RequestTracker::new();
    let applied = tracker.register(RequestId::new(1));
    let refused = tracker.register(RequestId::new(2));
    let answers = FanoutAnswers {
        refused: vec![3],
        pending: vec![(0, applied), (1, refused)],
    };
    let waiter = tokio::spawn(answers.into_final_refusals());

    assert!(tracker.complete(answer(1, Status::Partial, true)));
    assert!(tracker.complete(answer(1, Status::Ok, false)));
    assert!(tracker.complete(answer(2, Status::Error, false)));

    assert_eq!(waiter.await.expect("waiter"), vec![3, 1]);
}

/// A receiver that closes without a final answer leaves the core's
/// outcome unknown, so it counts as not applied.
#[tokio::test]
async fn a_core_whose_receiver_closes_counts_as_not_applied() {
    let tracker = RequestTracker::new();
    let rx = tracker.register(RequestId::new(4));
    tracker.cancel(&RequestId::new(4));
    let answers = FanoutAnswers {
        refused: Vec::new(),
        pending: vec![(2, rx)],
    };

    assert_eq!(answers.into_final_refusals().await, vec![2]);
}
