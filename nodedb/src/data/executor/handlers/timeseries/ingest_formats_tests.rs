use super::decode_canonical_ilp_lines;
use crate::bridge::envelope::ErrorCode;

#[test]
fn canonical_ilp_msgpack_roundtrip_preserves_raw_protocol_values() {
    let lines = vec![r"cpu,host=west\,1 u=18446744073709551615u 1234567890123456789".to_owned()];
    let payload = zerompk::to_msgpack_vec(&lines).expect("encode");
    assert_eq!(decode_canonical_ilp_lines(&payload).expect("decode"), lines);
}

#[test]
fn canonical_ilp_msgpack_rejects_trailing_or_multiline_values() {
    let mut payload = zerompk::to_msgpack_vec(&vec!["cpu value=1i".to_owned()]).expect("encode");
    payload.push(0);
    assert!(matches!(
        decode_canonical_ilp_lines(&payload),
        Err(ErrorCode::RejectedPrevalidation { .. })
    ));
    let newline =
        zerompk::to_msgpack_vec(&vec!["cpu value=1i\nmem value=2i".to_owned()]).expect("encode");
    assert!(matches!(
        decode_canonical_ilp_lines(&newline),
        Err(ErrorCode::RejectedPrevalidation { .. })
    ));
}
