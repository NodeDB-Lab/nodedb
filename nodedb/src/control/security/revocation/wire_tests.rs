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
