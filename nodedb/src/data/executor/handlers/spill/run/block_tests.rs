use super::super::bloom::key_hash;
use super::*;

#[test]
fn a_block_splits_into_records_and_its_bloom() {
    let path = Path::new("b");
    let records = [9u8, 9, 9];
    let bloom = KeyBloom::from_hashes(&[key_hash(b"k")]);
    let body = bloom_body(path, &bloom).unwrap();
    let mut block = records.to_vec();
    block.extend_from_slice(&(body.len() as u32).to_le_bytes());
    block.extend_from_slice(&body);
    let (view, rest) = split_block(path, &block).unwrap();
    assert!(view.may_contain(b"k"));
    assert_eq!(rest, &records);
    assert_eq!(frame_kind(&body), FrameKind::Bloom);
    assert!(split_block(path, &block[1..]).is_ok());
    assert!(split_block(path, &block[..block.len() - 1]).is_err());
    assert!(split_block(path, &[1, 0]).is_err());
}
