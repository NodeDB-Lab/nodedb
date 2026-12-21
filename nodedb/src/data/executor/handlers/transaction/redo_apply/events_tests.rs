use super::*;

#[test]
fn a_kv_prior_image_round_trips() {
    for image in [
        KvPriorImage {
            collection: "cache".into(),
            key: b"k".to_vec(),
            new_value: Some(b"v1".to_vec()),
            prior: Some(b"v0".to_vec()),
        },
        KvPriorImage {
            collection: "cache".into(),
            key: b"gone".to_vec(),
            new_value: None,
            prior: None,
        },
    ] {
        assert!(image.spill_weight() > 0);
        let bytes = zerompk::to_msgpack_vec(&image).expect("encode");
        let back: KvPriorImage = zerompk::from_msgpack(&bytes).expect("decode");
        assert_eq!(back, image);
    }
}
