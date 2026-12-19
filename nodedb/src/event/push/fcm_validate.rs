// SPDX-License-Identifier: BUSL-1.1

//! FCM HTTP v1 request types, pre-send validation, and payload builder.

use std::borrow::Cow;
use std::collections::BTreeMap;
use std::fmt;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use serde::Serialize;

use super::error::PushError;

/// Maximum serialized FCM HTTP v1 JSON payload size in bytes.
pub const MAX_FCM_PAYLOAD_BYTES: usize = 4096;
/// Default FCM message time-to-live (24 hours).
pub const DEFAULT_TTL_SECS: u32 = 86_400;
/// Maximum FCM message time-to-live (28 days).
pub const MAX_TTL_SECS: u32 = 2_419_200;
/// Maximum FCM topic name length in bytes.
pub const MAX_TOPIC_LEN: usize = 900;
/// Maximum FCM registration token length in bytes.
pub const MAX_TOKEN_LEN: usize = 4096;

/// Delivery priority mapped to Android and APNs wire values.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize)]
pub enum PushPriority {
    #[serde(rename = "NORMAL")]
    Normal,
    #[default]
    #[serde(rename = "HIGH")]
    High,
}

impl PushPriority {
    /// Android `priority` string (`"NORMAL"` / `"HIGH"`).
    pub const fn as_android_str(self) -> &'static str {
        match self {
            Self::Normal => "NORMAL",
            Self::High => "HIGH",
        }
    }

    /// APNs `apns-priority` header value (`"5"` / `"10"`).
    pub const fn as_apns_str(self) -> &'static str {
        match self {
            Self::Normal => "5",
            Self::High => "10",
        }
    }

    /// Web Push `Urgency` header value (`"normal"` / `"high"`).
    pub const fn as_webpush_urgency(self) -> &'static str {
        match self {
            Self::Normal => "normal",
            Self::High => "high",
        }
    }
}

/// Target for an FCM HTTP v1 message send.
///
/// Redacts raw registration tokens in `Debug` output so tokens never leak to logs.
#[derive(Clone, PartialEq, Eq)]
pub enum FcmTarget {
    Token(String),
    Topic(String),
}

impl FcmTarget {
    pub const fn is_token(&self) -> bool {
        matches!(self, Self::Token(_))
    }
}

impl fmt::Debug for FcmTarget {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Token(tok) => write!(f, "Token(<redacted len={}>)", tok.len()),
            Self::Topic(topic) => f.debug_tuple("Topic").field(topic).finish(),
        }
    }
}

/// Validated input for a single FCM HTTP v1 `messages:send` call.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FcmSendRequest {
    pub target: FcmTarget,
    pub title: String,
    pub body: String,
    pub data: BTreeMap<String, String>,
    pub image_url: Option<String>,
    pub click_action: Option<String>,
    pub ttl_secs: Option<u32>,
    pub priority: PushPriority,
    pub collapse_key: Option<String>,
}

/// Classified outcome of a single FCM HTTP v1 send attempt.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DeliveryOutcome {
    Sent {
        message_id: String,
    },
    InvalidToken {
        error_code: String,
    },
    PermanentPayloadError {
        error_code: String,
        detail: String,
    },
    AuthExpired,
    PermanentConfigError {
        error_code: String,
    },
    Retryable {
        retry_after: Option<Duration>,
        error_code: String,
    },
}

/// Returns true when `topic` matches `^[a-zA-Z0-9-_.~%]{1,900}$`.
pub fn is_valid_topic(topic: &str) -> bool {
    !topic.is_empty()
        && topic.len() <= MAX_TOPIC_LEN
        && topic
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.' | b'~' | b'%'))
}

/// Returns true when `key` is reserved by FCM and cannot appear in `data`.
pub fn is_reserved_data_key(key: &str) -> bool {
    matches!(key, "from" | "notification" | "message_type")
        || key.starts_with("google.")
        || key.starts_with("gcm.")
}

fn is_valid_https_url(url: &str) -> bool {
    url.starts_with("https://")
        && !url.bytes().any(|b| b.is_ascii_control())
        && reqwest::Url::parse(url)
            .is_ok_and(|parsed| parsed.scheme() == "https" && parsed.host_str().is_some())
}

#[derive(Serialize)]
struct FcmEnvelope<'a> {
    message: FcmMessage<'a>,
}

#[derive(Serialize)]
struct FcmMessage<'a> {
    #[serde(skip_serializing_if = "Option::is_none")]
    token: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    topic: Option<&'a str>,
    notification: FcmNotification<'a>,
    #[serde(skip_serializing_if = "Option::is_none")]
    data: Option<&'a BTreeMap<String, String>>,
    android: AndroidConfig<'a>,
    apns: ApnsConfig<'a>,
    webpush: WebpushConfig<'a>,
}

#[derive(Serialize)]
struct FcmNotification<'a> {
    title: &'a str,
    body: &'a str,
    #[serde(skip_serializing_if = "Option::is_none")]
    image: Option<&'a str>,
}

#[derive(Serialize)]
struct AndroidConfig<'a> {
    priority: &'static str,
    ttl: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    collapse_key: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    notification: Option<AndroidNotification<'a>>,
}

#[derive(Serialize)]
struct AndroidNotification<'a> {
    #[serde(skip_serializing_if = "Option::is_none")]
    click_action: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    image: Option<&'a str>,
}

#[derive(Serialize)]
struct ApnsConfig<'a> {
    headers: ApnsHeaders<'a>,
    #[serde(skip_serializing_if = "Option::is_none")]
    payload: Option<ApnsPayload>,
    #[serde(skip_serializing_if = "Option::is_none")]
    fcm_options: Option<ApnsFcmOptions<'a>>,
}

#[derive(Serialize)]
struct ApnsHeaders<'a> {
    #[serde(rename = "apns-priority")]
    priority: &'static str,
    #[serde(rename = "apns-expiration")]
    expiration: String,
    #[serde(rename = "apns-collapse-id", skip_serializing_if = "Option::is_none")]
    collapse_id: Option<&'a str>,
}

#[derive(Serialize)]
struct ApnsPayload {
    aps: ApnsAps,
}

#[derive(Serialize)]
struct ApnsAps {
    #[serde(rename = "mutable-content")]
    mutable_content: u8,
}

#[derive(Serialize)]
struct ApnsFcmOptions<'a> {
    image: &'a str,
}

#[derive(Serialize)]
struct WebpushConfig<'a> {
    headers: WebpushHeaders,
    #[serde(skip_serializing_if = "Option::is_none")]
    notification: Option<WebpushNotification<'a>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    fcm_options: Option<WebpushFcmOptions<'a>>,
}

#[derive(Serialize)]
struct WebpushHeaders {
    #[serde(rename = "TTL")]
    ttl: String,
    #[serde(rename = "Urgency")]
    urgency: &'static str,
}

#[derive(Serialize)]
struct WebpushNotification<'a> {
    image: &'a str,
}

#[derive(Serialize)]
struct WebpushFcmOptions<'a> {
    link: &'a str,
}

/// Validate `req` and serialize it as an FCM HTTP v1 JSON body (`<= 4096` bytes).
pub fn build_fcm_v1_payload_bytes(req: &FcmSendRequest) -> Result<Vec<u8>, PushError> {
    let (token, topic) = match &req.target {
        FcmTarget::Token(tok) => {
            let trimmed = tok.trim();
            if trimmed.is_empty() || trimmed.len() > MAX_TOKEN_LEN {
                return Err(PushError::InvalidPayload {
                    detail: format!(
                        "token length {} must be non-empty and at most {MAX_TOKEN_LEN} bytes",
                        trimmed.len()
                    ),
                });
            }
            (Some(trimmed), None)
        }
        FcmTarget::Topic(name) => {
            if !is_valid_topic(name) {
                return Err(PushError::InvalidPayload {
                    detail: "topic must match ^[a-zA-Z0-9-_.~%]{1,900}$".to_string(),
                });
            }
            (None, Some(name.as_str()))
        }
    };

    let ttl_secs = req.ttl_secs.unwrap_or(DEFAULT_TTL_SECS);
    if ttl_secs > MAX_TTL_SECS {
        return Err(PushError::InvalidPayload {
            detail: format!("ttl_secs {ttl_secs} exceeds maximum {MAX_TTL_SECS}"),
        });
    }

    for key in req.data.keys() {
        if is_reserved_data_key(key) {
            return Err(PushError::InvalidPayload {
                detail: format!("data key `{key}` is reserved by FCM"),
            });
        }
    }

    if let Some(image_url) = req.image_url.as_deref()
        && !is_valid_https_url(image_url)
    {
        return Err(PushError::InvalidPayload {
            detail: "image_url must use the https:// scheme".to_string(),
        });
    }

    let mut click_action_is_https = false;
    if let Some(action) = req.click_action.as_deref() {
        if action.is_empty() {
            return Err(PushError::InvalidPayload {
                detail: "click_action must not be empty".to_string(),
            });
        }
        if action.starts_with("//") {
            return Err(PushError::InvalidPayload {
                detail: "click_action must not be a protocol-relative URL".to_string(),
            });
        }
        if action.contains(':') {
            if !is_valid_https_url(action) {
                return Err(PushError::InvalidPayload {
                    detail: "click_action URLs must use the https:// scheme".to_string(),
                });
            }
            click_action_is_https = true;
        }
    }

    let data: Cow<'_, BTreeMap<String, String>> = match req.click_action.as_deref() {
        Some(action) if !req.data.contains_key("click_action") => {
            let mut merged = req.data.clone();
            merged.insert("click_action".to_string(), action.to_string());
            Cow::Owned(merged)
        }
        _ => Cow::Borrowed(&req.data),
    };

    let image = req.image_url.as_deref();
    let click_action = req.click_action.as_deref();
    let collapse_key = req.collapse_key.as_deref();

    let android_notification = if click_action.is_some() || image.is_some() {
        Some(AndroidNotification {
            click_action,
            image,
        })
    } else {
        None
    };

    let (apns_payload, apns_fcm_options) = match image {
        Some(img) => (
            Some(ApnsPayload {
                aps: ApnsAps { mutable_content: 1 },
            }),
            Some(ApnsFcmOptions { image: img }),
        ),
        None => (None, None),
    };

    let webpush_notification = image.map(|img| WebpushNotification { image: img });
    let webpush_fcm_options = if click_action_is_https {
        click_action.map(|link| WebpushFcmOptions { link })
    } else {
        None
    };

    let apns_expiration = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs()
        .saturating_add(u64::from(ttl_secs))
        .to_string();

    let envelope = FcmEnvelope {
        message: FcmMessage {
            token,
            topic,
            notification: FcmNotification {
                title: &req.title,
                body: &req.body,
                image,
            },
            data: if data.is_empty() {
                None
            } else {
                Some(data.as_ref())
            },
            android: AndroidConfig {
                priority: req.priority.as_android_str(),
                ttl: format!("{ttl_secs}s"),
                collapse_key,
                notification: android_notification,
            },
            apns: ApnsConfig {
                headers: ApnsHeaders {
                    priority: req.priority.as_apns_str(),
                    expiration: apns_expiration,
                    collapse_id: collapse_key,
                },
                payload: apns_payload,
                fcm_options: apns_fcm_options,
            },
            webpush: WebpushConfig {
                headers: WebpushHeaders {
                    ttl: ttl_secs.to_string(),
                    urgency: req.priority.as_webpush_urgency(),
                },
                notification: webpush_notification,
                fcm_options: webpush_fcm_options,
            },
        },
    };

    let bytes = sonic_rs::to_vec(&envelope).map_err(|e| PushError::InvalidPayload {
        detail: format!("failed to serialize FCM payload: {e}"),
    })?;
    if bytes.len() > MAX_FCM_PAYLOAD_BYTES {
        return Err(PushError::InvalidPayload {
            detail: format!(
                "serialized FCM payload is {} bytes, exceeding limit {MAX_FCM_PAYLOAD_BYTES}",
                bytes.len()
            ),
        });
    }
    Ok(bytes)
}
