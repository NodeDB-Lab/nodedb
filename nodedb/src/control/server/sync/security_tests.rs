use super::*;
use crate::types::TenantId;

fn test_identity(tenant: u64, username: &str) -> AuthenticatedIdentity {
    AuthenticatedIdentity::new_regular(
        1,
        username,
        TenantId::new(tenant),
        crate::control::security::identity::AuthMethod::ApiKey,
        vec![crate::control::security::identity::Role::ReadWrite],
        None,
        AuthenticatedIdentity::default_database_set(false),
    )
}

fn make_delta(collection: &str, doc_id: &str, data: &serde_json::Value) -> DeltaPushMsg {
    DeltaPushMsg {
        collection: collection.into(),
        document_id: doc_id.into(),
        delta: nodedb_types::json_to_msgpack(data).unwrap(),
        peer_id: 1,
        mutation_id: 42,
        device_id: 0,
        delta_signature: [0; 32],
        collection_incarnation: nodedb_types::Hlc::ZERO,
        checksum: 0,
        valid_from_ms: None,
        valid_until_ms: None,
        interval_only: false,
        device_sent_ms: 0,
        producer_id: 0,
        epoch: 0,
        seq: 0,
    }
}

#[test]
fn silent_rejection_logs_audit() {
    let audit_log = Mutex::new(AuditLog::new(100));
    let identity = test_identity(1, "alice");
    let delta = make_delta("orders", "o1", &serde_json::json!({"x": 1}));
    let reason = SyncRejectionReason::RateLimited { retry_after_ms: 25 };

    log_silent_rejection(&audit_log, "sess-1", &identity, &delta, &reason);

    let audit_log = audit_log.lock().expect("audit lock");
    assert_eq!(audit_log.len(), 1);
    let entry = &audit_log.all()[0];
    assert_eq!(entry.event, AuditEvent::AuthzDenied);
    assert!(entry.detail.contains("rate limited"));
    assert!(entry.detail.contains("alice"));
    assert!(entry.detail.contains("orders"));
    assert!(entry.detail.contains("delta_hash="));
}

#[test]
fn silent_rejection_entry_survives_a_crash() {
    use crate::control::security::audit::restore::{audit_with_test_wal, replay_after_crash};

    let dir = tempfile::tempdir().expect("tempdir");
    let (audit, wal) = audit_with_test_wal(dir.path());
    let identity = test_identity(1, "carol");
    let delta = make_delta("orders", "o2", &serde_json::json!({"x": 2}));
    let reason = SyncRejectionReason::RateLimited { retry_after_ms: 10 };
    log_silent_rejection(&audit, "sess-crash", &identity, &delta, &reason);
    drop(audit);

    let replayed = replay_after_crash(&wal);
    assert!(
        replayed
            .iter()
            .any(|e| e.source == "sess-crash" && e.event == AuditEvent::AuthzDenied),
        "the sync rejection entry must replay after a crash: {replayed:?}"
    );
}

#[tokio::test]
async fn a_token_with_nothing_to_verify_it_is_rejected() {
    let result = validate_upgrade_token(None, "bad.token.here", "", "s").await;
    assert!(matches!(
        result,
        UpgradeAuthResult::Rejected {
            reason: INVALID_BEARER_TOKEN
        }
    ));
}

#[test]
fn a_refresh_is_due_only_inside_the_window() {
    const NOW_MS: u64 = 1_000_000;
    assert_eq!(check_token_refresh_needed(None, 300, NOW_MS), None);
    let expiry = |secs: u64| Some(NOW_MS + secs * 1_000);
    assert_eq!(check_token_refresh_needed(expiry(301), 300, NOW_MS), None);
    assert_eq!(
        check_token_refresh_needed(expiry(300), 300, NOW_MS),
        Some(300)
    );
    assert_eq!(check_token_refresh_needed(expiry(5), 300, NOW_MS), Some(5));
    assert_eq!(
        check_token_refresh_needed(Some(NOW_MS - 1), 300, NOW_MS),
        Some(0),
        "an expired token is due"
    );
}

#[test]
fn sha256_hex_deterministic() {
    let h1 = sha256_hex(b"hello");
    let h2 = sha256_hex(b"hello");
    assert_eq!(h1, h2);
    assert_eq!(h1.len(), 64); // SHA-256 = 32 bytes = 64 hex chars.

    let h3 = sha256_hex(b"world");
    assert_ne!(h1, h3);
}
