use super::*;

#[test]
fn both_images_round_trip_as_bin() {
    for old_value in [None, Some(vec![0xff; 300])] {
        let event = DocumentPutEvent {
            new_value: vec![0x80; 300],
            old_value,
            valid_interval: (100, 200),
        };
        let bytes = zerompk::to_msgpack_vec(&event).expect("encode");
        // An array header, two `bin 16` headers or one and a `nil`, one
        // byte per image byte, and two `int 64` bounds.
        let images = 300 + event.old_value.as_ref().map_or(0, Vec::len);
        assert!(
            bytes.len() <= 1 + 2 * 3 + images + 2 * 9,
            "{} bytes",
            bytes.len()
        );
        let decoded: DocumentPutEvent = zerompk::from_msgpack(&bytes).expect("decode");
        assert_eq!(decoded, event);
    }
}
