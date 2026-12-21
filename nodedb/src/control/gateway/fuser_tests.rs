use super::*;

#[test]
fn fuse_empty_produces_empty_array() {
    let r = fuse_payloads(vec![]).unwrap();
    assert_eq!(r.payload, vec![0x90]);
    assert_eq!(r.shards_merged, 0);
}

#[test]
fn fuse_single_passthrough() {
    let data = vec![0x91, 0x01]; // fixarray of 1 fixint(1)
    let r = fuse_payloads(vec![data.clone()]).unwrap();
    assert_eq!(r.payload, data);
    assert_eq!(r.shards_merged, 1);
}

#[test]
fn fuse_two_arrays() {
    let p1 = encode_row_array(&[1i64]).unwrap();
    let p2 = encode_row_array(&[2i64]).unwrap();
    let r = fuse_payloads(vec![p1, p2]).unwrap();
    let rows = decode_msgpack_array(&r.payload).unwrap();
    assert_eq!(rows.len(), 2);
    assert_eq!(r.shards_merged, 2);
}

#[test]
fn fuse_skips_empty_payloads() {
    let p1 = vec![];
    let p2 = encode_row_array(&[99i64]).unwrap();
    let r = fuse_payloads(vec![p1, p2]).unwrap();
    let rows = decode_msgpack_array(&r.payload).unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(r.shards_merged, 1);
}

#[test]
fn push_up_sum_is_commutative() {
    let p1 = encode_row_array(&[1i64]).unwrap();
    let p2 = encode_row_array(&[2i64]).unwrap();
    let result = push_up_commutative_aggregate(vec![p1, p2], "SUM");
    assert!(result.is_some());
    assert!(result.unwrap().is_ok());
}

#[test]
fn push_up_avg_is_not_commutative() {
    let p1 = encode_row_array(&[1i64]).unwrap();
    let result = push_up_commutative_aggregate(vec![p1], "AVG");
    assert!(result.is_none());
}

fn encode_row_array(values: &[i64]) -> Result<Vec<u8>, rmpv::encode::Error> {
    let rows: Vec<MpValue> = values.iter().map(|&v| MpValue::Integer(v.into())).collect();
    encode_msgpack_array(&rows)
}
