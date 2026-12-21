use super::*;
use crate::wal::RedoSubRecord;

fn op(byte: u8) -> RedoSubRecord {
    RedoSubRecord {
        record_type: 7,
        payload: vec![byte; 32],
    }
}

#[test]
fn records_decode_in_order() {
    let mut out = Vec::new();
    for byte in 0..4 {
        push_frame(&mut out, RedoFrameTag::Op, &op(byte)).expect("encode");
    }
    let decoded: Vec<RedoSubRecord> = RedoFrames::new(&out)
        .map(|frame| {
            let (tag, body) = frame.expect("frame");
            assert_eq!(tag, RedoFrameTag::Op);
            decode_frame(tag, body).expect("decode")
        })
        .collect();
    assert_eq!(decoded, (0..4).map(op).collect::<Vec<_>>());
}

#[test]
fn a_truncated_record_is_refused() {
    let mut out = Vec::new();
    push_frame(&mut out, RedoFrameTag::Op, &op(1)).expect("encode");
    out.pop();
    let frames: Vec<_> = RedoFrames::new(&out).collect();
    assert_eq!(frames.len(), 1);
    assert!(frames[0].is_err());
}

#[test]
fn an_unknown_tag_is_refused() {
    let mut out = Vec::new();
    push_frame(&mut out, RedoFrameTag::Op, &op(1)).expect("encode");
    out[0] = 0xff;
    assert!(RedoFrames::new(&out).next().expect("one record").is_err());
}
