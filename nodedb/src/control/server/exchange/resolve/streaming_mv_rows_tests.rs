use crate::event::streaming_mv::group_key::{
    decode_group_key, encode_json_cell, join_encoded_segments,
};

#[test]
fn group_key_roundtrip_into_value_map() {
    let encoded = join_encoded_segments(&[
        encode_json_cell(Some(&serde_json::json!("us-east"))),
        encode_json_cell(None),
    ]);
    let decoded = decode_group_key(&encoded, 2);
    assert_eq!(decoded, vec![Some("us-east".to_string()), None]);
}
