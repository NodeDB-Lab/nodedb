use super::*;

fn op(byte: u8, len: usize) -> RedoSubRecord {
    RedoSubRecord {
        record_type: 7,
        payload: vec![byte; len],
    }
}

fn decode_ops(bytes: &[u8]) -> Vec<RedoSubRecord> {
    RedoFrames::new(bytes)
        .map(|frame| {
            let (tag, body) = frame.expect("frame");
            decode_frame(tag, body).expect("decode")
        })
        .collect()
}

#[test]
fn parts_stay_within_the_bound_and_join_to_every_record() {
    let ops: Vec<_> = (0..200u8).map(|b| op(b, 100)).collect();
    let parts = frame_resolved_lists(Vec::new(), ops.clone(), Vec::new(), 1024).expect("frame");
    assert!(parts.parts.len() > 10);
    let mut joined = Vec::new();
    for part in &parts.parts {
        assert!(part.len() <= 1024, "a part of {} bytes", part.len());
        assert!(!part.is_empty());
        // Every part decodes on its own.
        assert!(!decode_ops(part).is_empty());
        joined.extend_from_slice(part);
    }
    assert_eq!(joined.len() as u64, parts.len);
    assert_eq!(decode_ops(&joined), ops);
}

#[test]
fn a_record_past_the_bound_travels_alone() {
    let ops = vec![op(1, 10), op(2, 5000), op(3, 10)];
    let parts = frame_resolved_lists(Vec::new(), ops.clone(), Vec::new(), 1024).expect("frame");
    let sizes: Vec<usize> = parts.parts.iter().map(Vec::len).collect();
    assert_eq!(parts.parts.len(), 3, "sizes {sizes:?}");
    assert_eq!(decode_ops(&parts.parts[1]), vec![op(2, 5000)]);
}

#[test]
fn no_record_frames_no_part() {
    let parts = frame_resolved_lists(Vec::new(), Vec::new(), Vec::new(), 1024).expect("frame");
    assert!(parts.parts.is_empty());
    assert_eq!(parts.len, 0);
}
