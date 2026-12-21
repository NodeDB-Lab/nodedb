use super::*;

#[test]
fn the_count_is_read_from_its_key() {
    let payload =
        crate::data::executor::response_codec::encode_count("compacted", 1).expect("encode");
    assert_eq!(read_count(&payload, "compacted"), Some(1));
    assert_eq!(read_count(&payload, "flushed"), None);
}
