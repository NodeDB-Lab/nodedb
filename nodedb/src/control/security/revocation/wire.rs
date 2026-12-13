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
mod tests {
    use super::*;

    #[test]
    fn wire_deserializes_all_four_scopes_and_pagination() {
        let json = r#"{
            "as_of": "2026-05-01T12:00:00Z",
            "entries": [
                {
                    "scope": { "kind": "token", "jti": "tok-1" },
                    "reason": "compromised",
                    "revoked_at": "2026-05-01T11:55:00Z",
                    "expires_at": "2026-05-01T12:15:00Z"
                },
                {
                    "scope": { "kind": "session", "session_id": "sid-9" },
                    "reason": "user_logout",
                    "revoked_at": "2026-05-01T11:56:00.123456Z",
                    "expires_at": "2026-05-01T12:16:00.123456Z"
                },
                {
                    "scope": { "kind": "user", "user_id": "usr-42", "issued_before": "2026-05-01T11:57:00Z" },
                    "reason": "password_reset",
                    "revoked_at": "2026-05-01T11:57:00Z",
                    "expires_at": "2026-05-01T12:17:00Z"
                },
                {
                    "scope": { "kind": "api_key", "api_key_id": "key-7", "issued_before": "2026-05-01T11:58:00Z" },
                    "reason": "key_rotated",
                    "revoked_at": "2026-05-01T11:58:00Z",
                    "expires_at": "2026-05-01T12:18:00Z"
                }
            ],
            "next_cursor": "cur-2",
            "complete": false
        }"#;

        let feed: Feed = sonic_rs::from_str(json).expect("feed deserializes");
        assert!(!feed.complete);
        assert_eq!(feed.next_cursor.as_deref(), Some("cur-2"));
        assert_eq!(feed.entries.len(), 4);
        assert_eq!(
            feed.entries[0].scope,
            RevocationScope::Token {
                jti: "tok-1".into()
            }
        );
        assert_eq!(
            feed.entries[1].scope,
            RevocationScope::Session {
                session_id: "sid-9".into()
            }
        );
        assert_eq!(
            feed.entries[2].scope,
            RevocationScope::User {
                user_id: "usr-42".into(),
                issued_before: DateTime::parse_from_rfc3339("2026-05-01T11:57:00Z")
                    .unwrap()
                    .with_timezone(&Utc),
            }
        );
        assert_eq!(
            feed.entries[3].scope,
            RevocationScope::ApiKey {
                api_key_id: "key-7".into(),
                issued_before: DateTime::parse_from_rfc3339("2026-05-01T11:58:00Z")
                    .unwrap()
                    .with_timezone(&Utc),
            }
        );

        let roundtrip: Feed =
            sonic_rs::from_str(&sonic_rs::to_string(&feed).expect("serialize")).expect("roundtrip");
        assert_eq!(roundtrip, feed);
    }
}
