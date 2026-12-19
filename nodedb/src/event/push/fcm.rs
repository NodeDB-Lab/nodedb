// SPDX-License-Identifier: BUSL-1.1

//! Egress-validated FCM HTTP v1 client and strict error classifier.

use std::sync::Arc;
use std::time::Duration;

use serde::Deserialize;

use super::error::PushError;
use super::fcm_validate::{DeliveryOutcome, FcmSendRequest, build_fcm_v1_payload_bytes};
use crate::control::security::egress::{
    EgressClientOptions, EgressFault, EgressPolicy, SystemLookup, classify as egress_classify,
    egress_client,
};

/// Default Firebase Cloud Messaging HTTP v1 base URL.
pub const FCM_DEFAULT_BASE_URL: &str = "https://fcm.googleapis.com";

/// Bounded timeouts and zero redirects for outbound FCM HTTP v1 calls.
pub const FCM_CLIENT_OPTIONS: EgressClientOptions = EgressClientOptions {
    timeout: Some(Duration::from_secs(10)),
    connect_timeout: Duration::from_secs(5),
    read_timeout: Duration::from_secs(10),
    max_redirects: 0,
};

const FCM_ERROR_TYPE: &str = "type.googleapis.com/google.firebase.fcm.v1.FcmError";
const BAD_REQUEST_TYPE: &str = "type.googleapis.com/google.rpc.BadRequest";

/// Pooled HTTP/2 client for Firebase Cloud Messaging HTTP v1.
#[derive(Clone)]
pub struct FcmClient {
    http: reqwest::Client,
    base_url: String,
    policy: Option<Arc<EgressPolicy>>,
}

impl FcmClient {
    /// Build a production FCM HTTP v1 client enforcing `policy` on every request
    /// and resolved address, with `max_redirects: 0` and bounded timeouts.
    pub fn new(policy: Arc<EgressPolicy>) -> Result<Self, PushError> {
        let http = egress_client(
            Arc::clone(&policy),
            Arc::new(SystemLookup),
            FCM_CLIENT_OPTIONS,
        )
        .map_err(|e| PushError::ClientInit {
            detail: e.to_string(),
        })?;
        Ok(Self {
            http,
            base_url: FCM_DEFAULT_BASE_URL.to_string(),
            policy: Some(policy),
        })
    }

    /// Construct with a custom client and base URL (for local mock HTTP server tests).
    pub fn with_base_url(client: reqwest::Client, base_url: impl Into<String>) -> Self {
        let base_url = base_url.into();
        let trimmed = base_url.trim_end_matches('/').to_string();
        Self {
            http: client,
            base_url: trimmed,
            policy: None,
        }
    }

    /// Validate, encode, and send a single FCM HTTP v1 message, classifying the outcome.
    pub async fn send(
        &self,
        project_id: &str,
        access_token: &str,
        req: &FcmSendRequest,
    ) -> Result<DeliveryOutcome, PushError> {
        validate_project_id(project_id)?;
        let payload = build_fcm_v1_payload_bytes(req)?;
        let url = format!("{}/v1/projects/{project_id}/messages:send", self.base_url);
        if let Some(policy) = &self.policy {
            policy.check_url(&url)?;
        }

        let resp = match self
            .http
            .post(&url)
            .bearer_auth(access_token)
            .header(reqwest::header::CONTENT_TYPE, "application/json")
            .body(payload)
            .send()
            .await
        {
            Ok(resp) => resp,
            Err(err) => {
                return match egress_classify(&err) {
                    EgressFault::Refused(egress_err) => Err(PushError::Egress(egress_err)),
                    EgressFault::TooManyRedirects(max) => {
                        Ok(DeliveryOutcome::PermanentConfigError {
                            error_code: format!("TOO_MANY_REDIRECTS_{max}"),
                        })
                    }
                    EgressFault::Other => Ok(DeliveryOutcome::Retryable {
                        retry_after: None,
                        error_code: if err.is_timeout() {
                            "TIMEOUT"
                        } else {
                            "NETWORK_ERROR"
                        }
                        .to_string(),
                    }),
                };
            }
        };

        let status = resp.status();
        let retry_after = parse_retry_after(resp.headers());
        let body = match resp.bytes().await {
            Ok(bytes) => bytes,
            Err(err) => {
                return Ok(DeliveryOutcome::Retryable {
                    retry_after: None,
                    error_code: if err.is_timeout() {
                        "TIMEOUT"
                    } else {
                        "BODY_READ_ERROR"
                    }
                    .to_string(),
                });
            }
        };

        Ok(classify_response(
            status,
            retry_after,
            &body,
            req.target.is_token(),
        ))
    }
}

fn validate_project_id(project_id: &str) -> Result<(), PushError> {
    let valid = !project_id.is_empty()
        && !matches!(project_id, "." | "..")
        && project_id
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.'));
    if !valid {
        return Err(PushError::InvalidPayload {
            detail: "project_id contains disallowed characters".to_string(),
        });
    }
    Ok(())
}

fn parse_retry_after(headers: &reqwest::header::HeaderMap) -> Option<Duration> {
    headers
        .get(reqwest::header::RETRY_AFTER)?
        .to_str()
        .ok()?
        .trim()
        .parse::<u64>()
        .ok()
        .map(Duration::from_secs)
}

#[derive(Deserialize)]
struct FcmSuccessBody {
    name: Option<String>,
}

#[derive(Deserialize)]
struct FcmErrorEnvelope {
    error: Option<FcmErrorBody>,
}

#[derive(Deserialize)]
struct FcmErrorBody {
    message: Option<String>,
    status: Option<String>,
    #[serde(default)]
    details: Vec<FcmErrorDetail>,
}

#[derive(Deserialize)]
struct FcmErrorDetail {
    #[serde(rename = "@type")]
    type_url: Option<String>,
    #[serde(rename = "errorCode")]
    error_code: Option<String>,
    #[serde(rename = "fieldViolations", default)]
    field_violations: Vec<FieldViolation>,
}

#[derive(Deserialize)]
struct FieldViolation {
    field: Option<String>,
}

struct ParsedErrorInfo {
    fcm_error_code: Option<String>,
    status: Option<String>,
    message: String,
    has_token_violation: bool,
}

fn parse_error_info(body: &[u8]) -> ParsedErrorInfo {
    let parsed = sonic_rs::from_slice::<FcmErrorEnvelope>(body).ok();
    let Some(err) = parsed.and_then(|env| env.error) else {
        return ParsedErrorInfo {
            fcm_error_code: None,
            status: None,
            message: String::new(),
            has_token_violation: false,
        };
    };

    let mut fcm_error_code = None;
    let mut has_token_violation = false;
    for detail in err.details {
        match detail.type_url.as_deref() {
            Some(FCM_ERROR_TYPE) => {
                if fcm_error_code.is_none() {
                    fcm_error_code = detail.error_code;
                }
            }
            Some(BAD_REQUEST_TYPE) => {
                if detail
                    .field_violations
                    .iter()
                    .any(|v| v.field.as_deref() == Some("message.token"))
                {
                    has_token_violation = true;
                }
            }
            _ => {}
        }
    }

    ParsedErrorInfo {
        fcm_error_code,
        status: err.status,
        message: err.message.unwrap_or_default(),
        has_token_violation,
    }
}

fn classify_response(
    status: reqwest::StatusCode,
    retry_after: Option<Duration>,
    body: &[u8],
    is_token_target: bool,
) -> DeliveryOutcome {
    if status.as_u16() == 200 {
        let message_id = sonic_rs::from_slice::<FcmSuccessBody>(body)
            .ok()
            .and_then(|ok| ok.name)
            .unwrap_or_default();
        return DeliveryOutcome::Sent { message_id };
    }

    let info = parse_error_info(body);
    let effective_code = info.fcm_error_code.as_deref().or(info.status.as_deref());

    match status.as_u16() {
        400 => {
            if is_token_target
                && effective_code == Some("INVALID_ARGUMENT")
                && info.has_token_violation
            {
                DeliveryOutcome::InvalidToken {
                    error_code: "INVALID_ARGUMENT".to_string(),
                }
            } else {
                DeliveryOutcome::PermanentPayloadError {
                    error_code: effective_code.unwrap_or("BAD_REQUEST").to_string(),
                    detail: info.message,
                }
            }
        }
        401 => DeliveryOutcome::AuthExpired,
        403 => DeliveryOutcome::PermanentConfigError {
            error_code: effective_code.unwrap_or("PERMISSION_DENIED").to_string(),
        },
        404 => {
            if is_token_target && info.fcm_error_code.as_deref() == Some("UNREGISTERED") {
                DeliveryOutcome::InvalidToken {
                    error_code: "UNREGISTERED".to_string(),
                }
            } else {
                DeliveryOutcome::PermanentPayloadError {
                    error_code: effective_code.unwrap_or("NOT_FOUND").to_string(),
                    detail: info.message,
                }
            }
        }
        408 => DeliveryOutcome::Retryable {
            retry_after: None,
            error_code: effective_code.unwrap_or("REQUEST_TIMEOUT").to_string(),
        },
        429 => DeliveryOutcome::Retryable {
            retry_after,
            error_code: effective_code.unwrap_or("QUOTA_EXCEEDED").to_string(),
        },
        500..=599 => DeliveryOutcome::Retryable {
            retry_after: None,
            error_code: effective_code
                .unwrap_or(match status.as_u16() {
                    500 => "INTERNAL",
                    503 => "UNAVAILABLE",
                    _ => "SERVER_ERROR",
                })
                .to_string(),
        },
        _ => DeliveryOutcome::PermanentPayloadError {
            error_code: effective_code
                .map(str::to_string)
                .unwrap_or_else(|| format!("HTTP_{}", status.as_u16())),
            detail: info.message,
        },
    }
}

#[cfg(test)]
#[path = "fcm_tests.rs"]
mod tests;
