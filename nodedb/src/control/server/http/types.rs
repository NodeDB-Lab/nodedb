// SPDX-License-Identifier: BUSL-1.1

//! Typed request and response structs for the HTTP API.
//!
//! All structs derive `Serialize` + `Deserialize` with `snake_case` renaming.
//! `&'static str` fields that need serde are expressed as `String` or
//! `std::borrow::Cow<'static, str>` so callers can use both owned and
//! borrowed values without extra allocation in the common (literal) case.

use std::borrow::Cow;

use serde::{Deserialize, Serialize};

// ── Request types ───────────────────────────────────────────────────────────

/// `POST /v1/query` request body.
#[derive(Debug, Deserialize)]
#[serde(rename_all = "snake_case")]
pub struct HttpQueryRequest {
    pub sql: String,
    /// `strong` (the default), `eventual` or `bounded_staleness:<secs>`.
    #[serde(default)]
    pub read_consistency: Option<String>,
}

/// `POST /v1/query/stream` request body.
#[derive(Debug, Deserialize)]
#[serde(rename_all = "snake_case")]
pub struct HttpQueryStreamRequest {
    pub sql: String,
    /// `strong` (the default), `eventual` or `bounded_staleness:<secs>`.
    #[serde(default)]
    pub read_consistency: Option<String>,
}

/// `POST /v1/auth/exchange-key` request body.
#[derive(Debug, Deserialize)]
#[serde(rename_all = "snake_case")]
pub struct HttpExchangeKeyRequest {
    #[serde(default)]
    pub scopes: Vec<String>,
    pub rate_limit_qps: Option<u64>,
    pub rate_limit_burst: Option<u64>,
    pub expires_days: Option<u64>,
}

/// `POST /v1/collections/{name}/crdt/apply` request body.
#[derive(Debug, Deserialize)]
#[serde(rename_all = "snake_case")]
pub struct HttpCrdtApplyRequest {
    pub doc_id: String,
    /// Hex-encoded CRDT delta bytes.
    pub delta: String,
}

// ── Response types ──────────────────────────────────────────────────────────

/// `POST /v1/query` success response.
#[derive(Debug, Serialize)]
#[serde(rename_all = "snake_case")]
pub struct HttpQueryResponse {
    pub status: Cow<'static, str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub columns: Option<Vec<String>>,
    /// Row payloads decoded to JSON. Intentionally `serde_json::Value` — row
    /// shapes are engine-specific and must not be re-encoded at this layer.
    pub rows: Vec<serde_json::Value>,
}

impl HttpQueryResponse {
    pub fn ok(rows: Vec<serde_json::Value>) -> Self {
        Self {
            status: Cow::Borrowed("ok"),
            columns: None,
            rows,
        }
    }

    /// Build a success response preserving query column names when present.
    pub fn with_columns(rows: Vec<serde_json::Value>, columns: Option<Vec<String>>) -> Self {
        Self {
            status: Cow::Borrowed("ok"),
            columns: columns.filter(|cols| !cols.is_empty()),
            rows,
        }
    }
}

/// `POST /v1/auth/exchange-key` success response.
#[derive(Debug, Serialize)]
#[serde(rename_all = "snake_case")]
pub struct HttpExchangeKeyResponse {
    pub api_key: String,
    pub auth_user_id: String,
    pub expires_in: u64,
}

/// `POST /v1/auth/session` success response.
#[derive(Debug, Serialize)]
#[serde(rename_all = "snake_case")]
pub struct HttpSessionResponse {
    pub session_id: String,
    pub expires_in: u64,
}

/// `POST /v1/collections/{name}/crdt/apply` success response.
#[derive(Debug, Serialize)]
#[serde(rename_all = "snake_case")]
pub struct HttpCrdtApplyResponse {
    pub status: Cow<'static, str>,
    pub collection: String,
    pub doc_id: String,
}

impl HttpCrdtApplyResponse {
    pub fn ok(collection: String, doc_id: String) -> Self {
        Self {
            status: Cow::Borrowed("ok"),
            collection,
            doc_id,
        }
    }
}

/// Generic `{ "status": "ok" }` response (e.g. `DELETE /v1/auth/session`).
#[derive(Debug, Serialize)]
#[serde(rename_all = "snake_case")]
pub struct HttpStatusOk {
    pub status: Cow<'static, str>,
}

impl HttpStatusOk {
    pub fn ok() -> Self {
        Self {
            status: Cow::Borrowed("ok"),
        }
    }
}

/// Generic error response — produced by `ApiError::into_response`.
#[derive(Debug, Serialize)]
#[serde(rename_all = "snake_case")]
pub struct HttpError {
    pub error: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub code: Option<String>,
    /// The typed error that caused this one, as its message and code. Absent
    /// when there is none.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cause: Option<Box<HttpError>>,
    /// The line PostgreSQL sends as DETAIL beside the message. Absent when
    /// the error has none.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub detail: Option<String>,
}

impl HttpError {
    pub fn new(error: impl Into<String>) -> Self {
        Self {
            error: error.into(),
            code: None,
            cause: None,
            detail: None,
        }
    }

    pub fn with_code(error: impl Into<String>, code: impl Into<String>) -> Self {
        Self {
            error: error.into(),
            code: Some(code.into()),
            cause: None,
            detail: None,
        }
    }

    /// Carry `detail` as this error's DETAIL line.
    pub fn with_detail(mut self, detail: impl Into<String>) -> Self {
        self.detail = Some(detail.into());
        self
    }

    /// Carry `cause` as this error's cause, with its own message and code.
    pub fn caused_by(mut self, cause: &nodedb_types::NodeDbError) -> Self {
        self.cause = Some(Box::new(Self::with_code(
            cause.message(),
            cause.code().to_string(),
        )));
        self
    }
}

#[cfg(test)]
#[path = "types_tests.rs"]
mod tests;
