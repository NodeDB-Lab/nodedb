// SPDX-License-Identifier: BUSL-1.1

use super::*;
use crate::event::push::MAX_TOKEN_LEN;

fn valid_req() -> RegisterDeviceRequest {
    RegisterDeviceRequest {
        device_id: "dev-1".into(),
        fcm_token: "token-abc-123".into(),
        platform: "android".into(),
        topics: vec!["alerts".into()],
        app_version: Some("1.2.3".into()),
    }
}

#[test]
fn validate_accepts_valid_request() {
    assert!(validate_register_device(&valid_req()).is_ok());
}

#[test]
fn validate_rejects_empty_or_oversized_device_id() {
    let mut r = valid_req();
    r.device_id = "  ".into();
    assert!(validate_register_device(&r).is_err());
    r.device_id = "a".repeat(MAX_DEVICE_ID_LEN + 1);
    assert!(validate_register_device(&r).is_err());
}

#[test]
fn validate_rejects_empty_or_oversized_token() {
    let mut r = valid_req();
    r.fcm_token = "".into();
    assert!(validate_register_device(&r).is_err());
    r.fcm_token = "t".repeat(MAX_TOKEN_LEN + 1);
    assert!(validate_register_device(&r).is_err());
}

#[test]
fn validate_rejects_invalid_platform() {
    let mut r = valid_req();
    r.platform = "desktop".into();
    assert!(validate_register_device(&r).is_err());
}

#[test]
fn validate_rejects_too_many_topics_or_bad_topic() {
    let mut r = valid_req();
    r.topics = (0..=MAX_TOPICS).map(|i| format!("t{i}")).collect();
    assert!(validate_register_device(&r).is_err());
    r.topics = vec!["bad topic!".into()];
    assert!(validate_register_device(&r).is_err());
}

#[test]
fn validate_rejects_oversized_app_version() {
    let mut r = valid_req();
    r.app_version = Some("v".repeat(MAX_APP_VERSION_LEN + 1));
    assert!(validate_register_device(&r).is_err());
}

#[test]
fn validate_rejects_control_chars_in_device_id_and_trims_token_len() {
    let mut r = valid_req();
    r.device_id = "dev\u{0001}1".into();
    assert!(validate_register_device(&r).is_err());
    r.device_id = "dev\n1".into();
    assert!(validate_register_device(&r).is_err());

    let mut padded = valid_req();
    padded.fcm_token = format!("  {}  ", "t".repeat(MAX_TOKEN_LEN));
    assert!(validate_register_device(&padded).is_ok());
}
