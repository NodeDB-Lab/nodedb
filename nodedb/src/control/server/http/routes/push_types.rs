// SPDX-License-Identifier: BUSL-1.1

//! Request/response types and input validation for FCM push HTTP routes.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

use crate::event::push::{FcmProviderView, MAX_TOKEN_LEN, is_valid_topic};

use crate::control::server::http::auth::ApiError;

/// Maximum request body size for `POST /v1/push/devices`.
pub const REGISTER_DEVICE_MAX_BYTES: usize = 8 * 1024;
/// Maximum request body size for `PUT /v1/admin/push/fcm` (outer JSON envelope + escaping).
pub const PUT_PROVIDER_MAX_BYTES: usize = 128 * 1024;
/// Maximum request body size for `POST /v1/admin/push/test`.
pub const TEST_PUSH_MAX_BYTES: usize = 16 * 1024;

pub(crate) const MAX_DEVICE_ID_LEN: usize = 128;
pub(crate) const MAX_TOPICS: usize = 32;
pub(crate) const MAX_APP_VERSION_LEN: usize = 64;

#[derive(Debug, Clone, Deserialize)]
pub struct RegisterDeviceRequest {
    pub device_id: String,
    pub fcm_token: String,
    pub platform: String,
    #[serde(default)]
    pub topics: Vec<String>,
    #[serde(default)]
    pub app_version: Option<String>,
}

#[derive(Debug, Serialize)]
pub struct RegisterDeviceResponse {
    pub device_id: String,
    pub updated_at_ms: u64,
}

#[derive(Debug, Serialize)]
pub struct DeleteDeviceResponse {
    pub deleted: bool,
}

#[derive(Debug, Deserialize)]
pub struct PutFcmProviderRequest {
    pub service_account_json: String,
}

#[derive(Debug, Serialize)]
pub struct FcmProviderStatusResponse {
    pub configured: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub provider: Option<FcmProviderView>,
}

#[derive(Debug, Serialize)]
pub struct DeleteFcmProviderResponse {
    pub deleted: bool,
}

#[derive(Debug, Deserialize)]
pub struct AdminTestPushRequest {
    #[serde(default)]
    pub user_id: Option<String>,
    #[serde(default)]
    pub token: Option<String>,
    pub title: String,
    pub body: String,
    #[serde(default)]
    pub data: BTreeMap<String, String>,
}

#[derive(Debug, Serialize)]
pub struct AdminTestPushResponse {
    pub status: String,
    pub fcm_message_id: Option<String>,
    pub error_code: Option<String>,
}

#[derive(Debug, Default, Deserialize)]
pub struct ReplayDlqRequest {
    #[serde(default)]
    pub limit: Option<usize>,
}

#[derive(Debug, Serialize)]
pub struct ReplayDlqResponse {
    pub replayed: u64,
}

/// Validate a device registration payload before touching storage.
pub(crate) fn validate_register_device(req: &RegisterDeviceRequest) -> Result<(), ApiError> {
    let device_id = req.device_id.trim();
    if device_id.is_empty() || device_id.len() > MAX_DEVICE_ID_LEN {
        return Err(ApiError::BadRequest(format!(
            "device_id length must be 1..={MAX_DEVICE_ID_LEN}"
        )));
    }
    if device_id.chars().any(char::is_control) {
        return Err(ApiError::BadRequest(
            "device_id must not contain control characters".into(),
        ));
    }
    let fcm_token = req.fcm_token.trim();
    if fcm_token.is_empty() || fcm_token.len() > MAX_TOKEN_LEN {
        return Err(ApiError::BadRequest(format!(
            "fcm_token length must be 1..={MAX_TOKEN_LEN}"
        )));
    }
    match req.platform.as_str() {
        "android" | "ios" | "web" => {}
        _ => {
            return Err(ApiError::BadRequest(
                "platform must be one of 'android', 'ios', 'web'".into(),
            ));
        }
    }
    if req.topics.len() > MAX_TOPICS {
        return Err(ApiError::BadRequest(format!(
            "topics must contain at most {MAX_TOPICS} entries"
        )));
    }
    for topic in &req.topics {
        if !is_valid_topic(topic) {
            return Err(ApiError::BadRequest(
                "topic contains invalid characters or exceeds length limit".into(),
            ));
        }
    }
    if let Some(ver) = req.app_version.as_deref() {
        if ver.len() > MAX_APP_VERSION_LEN {
            return Err(ApiError::BadRequest(format!(
                "app_version length must be at most {MAX_APP_VERSION_LEN}"
            )));
        }
        if ver.chars().any(char::is_control) {
            return Err(ApiError::BadRequest(
                "app_version must not contain control characters".into(),
            ));
        }
    }
    Ok(())
}
