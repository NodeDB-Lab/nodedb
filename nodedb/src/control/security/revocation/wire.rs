// SPDX-License-Identifier: BUSL-1.1

//! Wire types for `GET /v1/revocations`.

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

/// Route path mounted by `nodedb-auth` for the revocation feed.
pub const FEED_PATH: &str = "/v1/revocations";

/// What a revocation entry covers.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum RevocationScope {
    Token {
        jti: String,
    },
    Session {
        session_id: String,
    },
    User {
        user_id: String,
        #[serde(with = "rfc3339")]
        issued_before: DateTime<Utc>,
    },
    ApiKey {
        api_key_id: String,
        #[serde(with = "rfc3339")]
        issued_before: DateTime<Utc>,
    },
}

impl RevocationScope {
    /// Bucket key isolating scopes by discriminant so identically named
    /// identifiers across token, session, user, and API key never collide.
    pub(crate) fn lookup_key(&self) -> String {
        match self {
            Self::Token { jti } => format!("t:{jti}"),
            Self::Session { session_id } => format!("s:{session_id}"),
            Self::User { user_id, .. } => format!("u:{user_id}"),
            Self::ApiKey { api_key_id, .. } => format!("k:{api_key_id}"),
        }
    }
}

/// One published revocation entry from `GET /v1/revocations`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FeedEntry {
    pub scope: RevocationScope,
    pub reason: String,
    #[serde(with = "rfc3339")]
    pub revoked_at: DateTime<Utc>,
    #[serde(with = "rfc3339")]
    pub expires_at: DateTime<Utc>,
}

/// One page of `GET /v1/revocations`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Feed {
    #[serde(with = "rfc3339")]
    pub as_of: DateTime<Utc>,
    pub entries: Vec<FeedEntry>,
    pub next_cursor: Option<String>,
    pub complete: bool,
}

mod rfc3339 {
    use chrono::{DateTime, SecondsFormat, Utc};
    use serde::{Deserialize, Deserializer, Serializer};

    pub(super) fn serialize<S>(dt: &DateTime<Utc>, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        serializer.serialize_str(&dt.to_rfc3339_opts(SecondsFormat::AutoSi, true))
    }

    pub(super) fn deserialize<'de, D>(deserializer: D) -> Result<DateTime<Utc>, D::Error>
    where
        D: Deserializer<'de>,
    {
        let raw = String::deserialize(deserializer)?;
        DateTime::parse_from_rfc3339(&raw)
            .map(|dt| dt.with_timezone(&Utc))
            .map_err(serde::de::Error::custom)
    }
}

#[cfg(test)]
#[path = "wire_tests.rs"]
mod tests;
