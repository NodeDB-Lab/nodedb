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
    let raw = headers.get(reqwest::header::RETRY_AFTER)?.to_str().ok()?;
    let now_secs = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .ok()?
        .as_secs();
    parse_retry_after_value(raw, now_secs)
}

fn parse_retry_after_value(raw: &str, now_unix_secs: u64) -> Option<Duration> {
    let trimmed = raw.trim();
    if let Ok(secs) = trimmed.parse::<u64>() {
        return Some(Duration::from_secs(secs));
    }
    let target_secs = parse_imf_fixdate_unix_secs(trimmed)?;
    Some(Duration::from_secs(
        target_secs.saturating_sub(now_unix_secs),
    ))
}

/// Parse an RFC 9110 IMF-fixdate (e.g. `Sun, 06 Nov 1994 08:49:37 GMT`).
fn parse_imf_fixdate_unix_secs(s: &str) -> Option<u64> {
    let mut parts = s.split_ascii_whitespace();
    let _dow = parts.next()?.strip_suffix(',')?;
    let day_str = parts.next()?;
    let mon_str = parts.next()?;
    let year_str = parts.next()?;
    let hms_str = parts.next()?;
    if parts.next()? != "GMT" || parts.next().is_some() {
        return None;
    }
    if !(1..=2).contains(&day_str.len()) || year_str.len() != 4 || hms_str.len() != 8 {
        return None;
    }
    let day: u32 = day_str.parse().ok()?;
    let year: i64 = year_str.parse().ok()?;
    let month: u32 = match mon_str {
        "Jan" => 1,
        "Feb" => 2,
        "Mar" => 3,
        "Apr" => 4,
        "May" => 5,
        "Jun" => 6,
        "Jul" => 7,
        "Aug" => 8,
        "Sep" => 9,
        "Oct" => 10,
        "Nov" => 11,
        "Dec" => 12,
        _ => return None,
    };
    if year < 1970 {
        return None;
    }
    let is_leap = (year % 4 == 0 && year % 100 != 0) || year % 400 == 0;
    let max_day = match month {
        1 | 3 | 5 | 7 | 8 | 10 | 12 => 31,
        4 | 6 | 9 | 11 => 30,
        2 if is_leap => 29,
        2 => 28,
        _ => return None,
    };
    if day < 1 || day > max_day {
        return None;
    }
    let hms = hms_str.as_bytes();
    if hms[2] != b':' || hms[5] != b':' {
        return None;
    }
    let hour: u64 = hms_str[0..2].parse().ok()?;
    let min: u64 = hms_str[3..5].parse().ok()?;
    let sec: u64 = hms_str[6..8].parse().ok()?;
    if hour > 23 || min > 59 || sec > 59 {
        return None;
    }
    // Howard Hinnant's civil-to-days algorithm (days since 1970-01-01).
    let y = if month <= 2 { year - 1 } else { year };
    let era = y.div_euclid(400);
    let yoe = (y - era * 400) as u64;
    let m_adj = if month > 2 { month - 3 } else { month + 9 } as u64;
    let doy = (153 * m_adj + 2) / 5 + u64::from(day) - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    let days = era * 146_097 + (doe as i64) - 719_468;
    if days < 0 {
        return None;
    }
    Some((days as u64) * 86_400 + hour * 3_600 + min * 60 + sec)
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
