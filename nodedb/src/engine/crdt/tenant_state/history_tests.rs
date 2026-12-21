use super::*;

fn make_vv_json(v: u8, peers: &[(&str, i64)]) -> String {
    let inner: std::collections::HashMap<String, i64> =
        peers.iter().map(|(k, c)| (k.to_string(), *c)).collect();
    let envelope = VvEnvelope { v, vv: inner };
    sonic_rs::to_string(&envelope).unwrap()
}

#[test]
fn vv_roundtrip_through_json() {
    let json = make_vv_json(LORO_VV_FORMAT_VERSION, &[("000000000000001a", 42)]);
    let vv = json_to_vv(&json).unwrap();
    // Verify the peer 0x1a is present with counter 42.
    let found = vv
        .iter()
        .find(|&(peer, _)| *peer == 0x1a_u64)
        .map(|(_, c)| *c);
    assert_eq!(found, Some(42_i32));
}

#[test]
fn vv_json_rejects_wrong_version() {
    let json = make_vv_json(
        LORO_VV_FORMAT_VERSION.wrapping_add(1),
        &[("000000000000001a", 1)],
    );
    let err = json_to_vv(&json).unwrap_err();
    assert!(
        matches!(err, crate::Error::VersionCompat { .. }),
        "expected VersionCompat, got: {err}"
    );
}

#[test]
fn vv_json_rejects_version_zero() {
    let json = make_vv_json(0, &[]);
    let err = json_to_vv(&json).unwrap_err();
    assert!(
        matches!(err, crate::Error::VersionCompat { .. }),
        "expected VersionCompat, got: {err}"
    );
}

#[test]
fn vv_json_rejects_malformed_input() {
    let err = json_to_vv("not json at all").unwrap_err();
    assert!(
        matches!(err, crate::Error::BadRequest { .. }),
        "expected BadRequest, got: {err}"
    );
}

#[test]
fn vv_json_rejects_invalid_peer_hex() {
    let json = make_vv_json(LORO_VV_FORMAT_VERSION, &[("not-hex-at-all!!", 1)]);
    let err = json_to_vv(&json).unwrap_err();
    assert!(
        matches!(err, crate::Error::BadRequest { .. }),
        "expected BadRequest, got: {err}"
    );
}

#[test]
fn vv_json_accepts_i32_max_counter() {
    let json = make_vv_json(
        LORO_VV_FORMAT_VERSION,
        &[("000000000000001a", i32::MAX as i64)],
    );
    let vv = json_to_vv(&json).unwrap();
    let found = vv
        .iter()
        .find(|&(peer, _)| *peer == 0x1a_u64)
        .map(|(_, c)| *c);
    assert_eq!(found, Some(i32::MAX));
}

#[test]
fn vv_json_rejects_counter_exceeding_i32_max() {
    // A counter past i32::MAX cannot be represented by Loro's 32-bit
    // counter — it must be rejected, not silently truncated.
    let json = make_vv_json(
        LORO_VV_FORMAT_VERSION,
        &[("000000000000001a", i32::MAX as i64 + 1)],
    );
    let err = json_to_vv(&json).unwrap_err();
    assert!(
        matches!(err, crate::Error::BadRequest { .. }),
        "expected BadRequest, got: {err}"
    );
}
