use super::*;

const LINK: u64 = 9;

fn capture(bytes: Vec<u8>) -> ReadyCapture {
    ReadyCapture {
        source_cluster: "prod".to_string(),
        database: 1700,
        cut: 21,
        crc32c: crc32c::crc32c(&bytes),
        bytes,
    }
}

#[test]
fn the_first_request_starts_a_capture_and_the_next_one_waits() {
    let slots = CaptureSlots::default();
    assert_eq!(slots.answer(LINK, 0), CaptureAnswer::Start);
    assert_eq!(slots.answer(LINK, 0), CaptureAnswer::Wait);
}

#[test]
fn a_later_offset_with_no_capture_restarts() {
    let slots = CaptureSlots::default();
    assert_eq!(slots.answer(LINK, 4), CaptureAnswer::Restart);
}

#[test]
fn a_failure_answers_once_and_the_retry_starts_again() {
    let slots = CaptureSlots::default();
    slots.answer(LINK, 0);
    let error = Error::Dispatch {
        detail: "no quorum".to_string(),
    };
    let expected = error.to_string();
    slots.finish(LINK, Err(error));
    assert_eq!(slots.answer(LINK, 0), CaptureAnswer::Failed(expected));
    assert_eq!(slots.answer(LINK, 0), CaptureAnswer::Start);
}

#[test]
fn the_chunks_cover_the_capture_and_the_last_one_frees_it() {
    let slots = CaptureSlots::default();
    slots.answer(LINK, 0);
    let bytes: Vec<u8> = (0..MAX_BOOTSTRAP_CHUNK + 10).map(|at| at as u8).collect();
    slots.finish(LINK, Ok(capture(bytes.clone())));

    let mut received = Vec::new();
    loop {
        let CaptureAnswer::Chunk(chunk) = slots.answer(LINK, received.len() as u64) else {
            panic!("a ready capture answers with a chunk");
        };
        assert!(chunk.data.len() <= MAX_BOOTSTRAP_CHUNK);
        assert_eq!(chunk.total_bytes, bytes.len() as u64);
        assert_eq!(chunk.snapshot_lsn, 21);
        received.extend_from_slice(&chunk.data);
        if chunk.done {
            break;
        }
    }
    assert_eq!(received, bytes);
    assert_eq!(slots.answer(LINK, 4), CaptureAnswer::Restart);
}

#[test]
fn an_offset_past_the_capture_restarts() {
    let slots = CaptureSlots::default();
    slots.answer(LINK, 0);
    slots.finish(LINK, Ok(capture(vec![1, 2])));
    assert_eq!(slots.answer(LINK, 3), CaptureAnswer::Restart);
}

#[test]
fn an_idle_capture_frees_itself() {
    let slots = CaptureSlots::default();
    slots.answer(LINK, 0);
    slots.finish(LINK, Ok(capture(vec![1, 2])));
    assert!(slots.holds_after_expiry(LINK, Duration::from_secs(60)));
    assert!(!slots.holds_after_expiry(LINK, Duration::ZERO));
    assert_eq!(slots.answer(LINK, 1), CaptureAnswer::Restart);
}

#[test]
fn every_data_group_and_the_metadata_group_get_a_place() {
    let barriers = BTreeMap::from([(1, 40), (2, 50)]);
    assert_eq!(
        image_positions(&barriers, 60),
        vec![
            MirrorGroupPosition {
                group_id: 1,
                log_index: 40,
            },
            MirrorGroupPosition {
                group_id: 2,
                log_index: 50,
            },
            MirrorGroupPosition {
                group_id: METADATA_GROUP_ID,
                log_index: 60,
            },
        ]
    );
}
