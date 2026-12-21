use super::super::keys::is_sentinel;
use super::*;

#[test]
fn payload_msgpack_roundtrip() {
    let p = EdgeValuePayload::new(1_000, 2_000, b"props".to_vec());
    let bytes = p.encode().unwrap();
    // zerompk encodes derived structs as fixarray — 5 fields → 0x95.
    assert_eq!(bytes[0], 0x95);
    // Sentinels (0xFF, 0xFE) stay disjoint from fixarray range (0x90..=0x9f).
    assert!(!is_sentinel(&bytes[..1]));
    let decoded = EdgeValuePayload::decode(&bytes).unwrap();
    assert_eq!(decoded, p);
}

#[test]
fn surrogates_round_trip_and_zero_records_none() {
    let p = EdgeValuePayload::new(0, i64::MAX, Vec::new())
        .with_surrogates(Some(Surrogate::new(7)), None);
    let decoded = EdgeValuePayload::decode(&p.encode().unwrap()).unwrap();
    assert_eq!(decoded.src(), Some(Surrogate::new(7)));
    assert_eq!(decoded.dst(), None);
}
