use super::*;

/// Split a block of whole frames into frame bodies.
fn frame_bodies<'a>(path: &Path, block: &'a [u8]) -> Result<Vec<&'a [u8]>, SpillError> {
    Frames::new(path, block).collect()
}

#[test]
fn record_round_trips_and_frames_split() {
    let path = Path::new("r");
    let a = RunRecordRef {
        key: &[1, 2],
        seq: 7,
        value: &[0xff; 300],
    }
    .encode(path)
    .unwrap();
    let b = RunRecordRef {
        key: &[3],
        seq: 0,
        value: &[],
    }
    .encode(path)
    .unwrap();
    let mut block = Vec::new();
    for body in [&a, &b] {
        block.extend_from_slice(&(body.len() as u32).to_le_bytes());
        block.extend_from_slice(body);
    }
    let bodies = frame_bodies(path, &block).unwrap();
    assert_eq!(bodies.len(), 2);
    let first = RunRecord::decode(path, bodies[0]).unwrap();
    assert_eq!(first.key, vec![1, 2]);
    assert_eq!(first.seq, 7);
    assert_eq!(first.value, vec![0xff; 300]);
    assert!(frame_bodies(path, &block[..block.len() - 1]).is_err());
}
