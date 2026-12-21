use super::*;

fn version(size: u64, etag: Option<&str>) -> ObjectVersion {
    ObjectVersion {
        size,
        etag: etag.map(str::to_string),
    }
}

#[test]
fn the_first_answer_pins_and_later_answers_must_match() {
    let pin = PinnedObject::new();
    assert_eq!(pin.size(), None);
    pin.pin("s", version(20, Some("\"v1\"")))
        .expect("first pins");
    assert_eq!(pin.size(), Some(20));
    assert_eq!(pin.etag(), Some("\"v1\""));
    pin.pin("s", version(20, Some("\"v1\"")))
        .expect("same version");
    pin.pin("s", version(20, None))
        .expect("no ETag matches any");
    let size = pin.pin("s", version(21, Some("\"v1\""))).expect_err("size");
    assert_eq!(size.sqlstate(), "55000");
    assert!(size.to_string().contains("20 to 21"), "{size}");
    let etag = pin.pin("s", version(20, Some("\"v2\""))).expect_err("ETag");
    assert!(etag.to_string().contains("ETag changed"), "{etag}");
}
