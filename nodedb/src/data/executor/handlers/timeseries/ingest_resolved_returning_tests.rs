use super::*;

fn image(value: &rmpv::Value) -> Vec<u8> {
    let mut bytes = Vec::new();
    rmpv::encode::write_value(&mut bytes, value).expect("encode image");
    bytes
}

#[test]
fn every_image_decodes_in_row_order() {
    let first = rmpv::Value::Map(vec![("v".into(), 1.into())]);
    let second = rmpv::Value::Map(vec![("v".into(), 2.into())]);
    let images = [image(&first), image(&second)];
    let refs: Vec<&[u8]> = images.iter().map(Vec::as_slice).collect();

    let rows = decode_returning_images("ts", &refs).expect("decode");

    assert_eq!(rows, vec![first, second]);
}

#[test]
fn an_undecodable_image_refuses_the_statement() {
    let good = image(&rmpv::Value::Map(vec![("v".into(), 1.into())]));
    // 0xc1 is a reserved MessagePack marker, never a value.
    let bad: &[u8] = &[0xc1];
    let refs: Vec<&[u8]> = vec![good.as_slice(), bad];

    let err = decode_returning_images("ts", &refs).expect_err("row 1 does not decode");

    assert!(
        matches!(&err, crate::Error::SegmentCorrupted { detail } if detail.contains("row 1")),
        "{err:?}"
    );
}

#[test]
fn an_empty_image_is_not_a_row() {
    let refs: Vec<&[u8]> = vec![&[]];

    let err = decode_returning_images("ts", &refs).expect_err("an empty image is no row");

    assert!(
        matches!(err, crate::Error::SegmentCorrupted { .. }),
        "{err:?}"
    );
}
