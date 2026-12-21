use super::*;

#[test]
fn an_image_survives_its_encoding() {
    let image = MirrorBootstrapImage {
        database: 7,
        cut_hlc_ns: 11,
        cap_ordinal: 13,
        positions: vec![MirrorGroupPosition {
            group_id: 2,
            log_index: 17,
        }],
        catalog: vec![vec![1, 2]],
        tenants: vec![(1, vec![3])],
    };
    let bytes = image.encode().expect("encode");
    assert_eq!(MirrorBootstrapImage::decode(&bytes).expect("decode"), image);
}

#[test]
fn bytes_that_are_no_image_are_refused() {
    assert!(MirrorBootstrapImage::decode(b"not an image").is_err());
}
