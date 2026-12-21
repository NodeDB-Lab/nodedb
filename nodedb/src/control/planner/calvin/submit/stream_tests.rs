use nodedb_cluster::calvin::types::PlanPart;

use super::*;

fn part(index: u32, bytes: usize) -> StreamedPart {
    StreamedPart {
        index,
        targets: vec![1],
        part: PlanPart {
            first_task: index,
            plans: vec![0; bytes],
            chunk: None,
        },
    }
}

#[test]
fn a_batch_stays_under_its_byte_cap_and_holds_at_least_one_part() {
    let parts: Vec<StreamedPart> = (0..40).map(|i| part(i, 1 << 20)).collect();
    let batch = batch_from(&parts, 3);
    assert_eq!(batch.first().map(|p| p.index), Some(3));
    let bytes: usize = batch.iter().map(|p| p.part.plans.len()).sum();
    assert!(bytes <= MAX_PARTS_BATCH_BYTES);
    assert_eq!(batch.len(), MAX_PARTS_BATCH_BYTES >> 20);

    let huge = vec![part(0, MAX_PARTS_BATCH_BYTES + 1)];
    assert_eq!(batch_from(&huge, 0).len(), 1);
}

fn reply(status: PartsOfferStatus, next_index: u32, transport_error: bool) -> PartsOfferReply {
    PartsOfferReply {
        status,
        next_index,
        detail: None,
        transport_error,
    }
}

/// A leader that holds the stream and answers `Full` past the stall
/// window keeps it alive: its queue drains as it proposes. Only no answer
/// runs the stall window down.
#[test]
fn full_answers_keep_a_stream_alive_past_the_stall_window() {
    let stall_window = Duration::from_secs(1);
    // no-determinism: test-only synthetic timeline.
    let start = Instant::now();
    let ends_at = start + Duration::from_secs(3600);
    let mut progress = StreamProgress::new(4, true, stall_window, ends_at, start);
    assert_eq!(
        progress.on_reply(&reply(PartsOfferStatus::Accepted, 1, false), start),
        Step::Offer
    );
    for second in 1..10 {
        let now = start + Duration::from_secs(second);
        assert_eq!(
            progress.on_reply(&reply(PartsOfferStatus::Full, 1, false), now),
            Step::Wait,
            "a full queue is no stall"
        );
    }
    let alive = start + Duration::from_secs(9);
    assert_eq!(
        progress.on_reply(
            &reply(PartsOfferStatus::Unknown, 0, true),
            alive + Duration::from_millis(500)
        ),
        Step::Wait,
        "one missed answer within the stall window waits"
    );
    assert_eq!(
        progress.on_reply(
            &reply(PartsOfferStatus::Unknown, 0, true),
            alive + Duration::from_secs(2)
        ),
        Step::End(StreamEnd::Lost),
        "no answer for the stall window loses the stream"
    );
}

/// A leader that keeps answering `Full` still loses the stream at the
/// statement's deadline: nobody waits for the outcome past it.
#[test]
fn the_statement_deadline_ends_a_live_stream() {
    let stall_window = Duration::from_secs(10);
    // no-determinism: test-only synthetic timeline.
    let start = Instant::now();
    let ends_at = start + Duration::from_secs(2);
    let mut progress = StreamProgress::new(4, true, stall_window, ends_at, start);
    assert_eq!(
        progress.on_reply(
            &reply(PartsOfferStatus::Full, 0, false),
            start + Duration::from_secs(1)
        ),
        Step::Wait
    );
    assert_eq!(
        progress.on_reply(&reply(PartsOfferStatus::Full, 0, false), ends_at),
        Step::End(StreamEnd::Lost)
    );
}
