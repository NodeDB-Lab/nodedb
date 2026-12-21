use super::*;
use crate::wal::RedoSubRecord;
use crate::wal::redo::frame::{RedoFrameTag, RedoFrames, decode_frame, push_frame};

fn framed(count: u8, len: usize) -> (Vec<u8>, Vec<RedoSubRecord>) {
    let mut out = Vec::new();
    let mut ops = Vec::new();
    for byte in 0..count {
        let op = RedoSubRecord {
            record_type: 7,
            payload: vec![byte; len],
        };
        push_frame(&mut out, RedoFrameTag::Op, &op).expect("frame");
        ops.push(op);
    }
    (out, ops)
}

fn decode(bytes: &[u8]) -> Vec<RedoSubRecord> {
    RedoFrames::new(bytes)
        .map(|frame| {
            let (tag, body) = frame.expect("whole record");
            decode_frame(tag, body).expect("decode")
        })
        .collect()
}

fn chunks(bytes: &[u8], size: usize) -> std::vec::IntoIter<Vec<u8>> {
    bytes
        .chunks(size)
        .map(<[u8]>::to_vec)
        .collect::<Vec<_>>()
        .into_iter()
}

/// Chunks that cut records in two still batch into whole records, and
/// the batches join to every record in order.
#[test]
fn a_record_split_across_chunks_lands_whole_in_one_batch() {
    let (content, ops) = framed(40, 90);
    let mut batcher = FrameBatcher::new(chunks(&content, 37), 400);
    let mut decoded = Vec::new();
    let mut batches = 0;
    while let Some(batch) = batcher.next_batch().expect("batch") {
        assert!(batch.len() <= 400, "a batch of {} bytes", batch.len());
        decoded.extend(decode(&batch));
        batches += 1;
    }
    assert!(batches > 5);
    assert_eq!(decoded, ops);
}

/// A record past the batch bound travels alone.
#[test]
fn a_record_past_the_bound_is_a_batch_of_its_own() {
    let mut content = Vec::new();
    let small = RedoSubRecord {
        record_type: 7,
        payload: vec![1; 10],
    };
    let large = RedoSubRecord {
        record_type: 7,
        payload: vec![2; 1000],
    };
    for op in [&small, &large, &small] {
        push_frame(&mut content, RedoFrameTag::Op, op).expect("frame");
    }
    let mut batcher = FrameBatcher::new(chunks(&content, 64), 100);
    let mut sizes = Vec::new();
    while let Some(batch) = batcher.next_batch().expect("batch") {
        sizes.push(decode(&batch).len());
    }
    assert_eq!(sizes, vec![1, 1, 1]);
}

#[test]
fn content_that_ends_inside_a_record_is_refused() {
    let (mut content, _) = framed(3, 50);
    content.truncate(content.len() - 7);
    let mut batcher = FrameBatcher::new(chunks(&content, 30), 1 << 20);
    assert!(batcher.next_batch().is_err());
}

/// The refusal names the cut record by its place in the content, so
/// every batch bound gives the same detail.
#[test]
fn the_cut_record_is_named_alike_at_every_batch_bound() {
    let (mut content, _) = framed(6, 50);
    content.truncate(content.len() - 7);
    let detail = |bound: usize| {
        let mut batcher = FrameBatcher::new(chunks(&content, 30), bound);
        loop {
            match batcher.next_batch() {
                Ok(Some(_)) => continue,
                Ok(None) => panic!("the cut content ended whole"),
                Err(error) => return error.to_string(),
            }
        }
    };
    let first = detail(1 << 20);
    for bound in [1, 64, 120, 200] {
        assert_eq!(detail(bound), first, "batch bound {bound}");
    }
}

#[test]
fn empty_content_ends_at_once() {
    let mut batcher = FrameBatcher::new(Vec::<Vec<u8>>::new().into_iter(), 64);
    assert!(batcher.next_batch().expect("end").is_none());
}
