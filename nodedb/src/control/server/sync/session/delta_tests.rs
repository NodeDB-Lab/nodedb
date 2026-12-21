use std::sync::Mutex;

use super::SyncSession;
use super::compute_clock_skew_warning;
use crate::control::security::audit::AuditLog;
use crate::control::security::identity::AuthenticatedIdentity;
use crate::control::server::sync::dlq::{DlqConfig, SyncDlq};
use crate::control::server::sync::rate_limit::RateLimitConfig;
use crate::control::server::sync::wire::*;
use crate::types::TenantId;
use nodedb_types::sync::wire::AckStatus;

fn make_session() -> SyncSession {
    SyncSession::new("test-session-1".into())
}

#[test]
fn delta_push_rejected_before_auth() {
    let mut session = make_session();

    let msg = DeltaPushMsg {
        collection: "docs".into(),
        document_id: "d1".into(),
        delta: vec![1, 2, 3],
        peer_id: 1,
        mutation_id: 100,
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
    };

    let response = session.handle_delta_push(&msg, None, None, None);
    assert!(response.is_some());
    let frame = response.unwrap();
    assert_eq!(frame.msg_type, SyncMessageType::DeltaReject);
    assert_eq!(session.mutations_rejected, 1);
}

#[test]
fn delta_push_accepted_when_authenticated() {
    let mut session = make_authenticated_session();

    let data = serde_json::json!({"status": "active"});
    let delta = nodedb_types::json_to_msgpack(&data).unwrap();
    let msg = DeltaPushMsg {
        collection: "orders".into(),
        device_id: 0,
        delta_signature: [0; 32],
        collection_incarnation: nodedb_types::Hlc::ZERO,
        document_id: "o1".into(),
        checksum: crc32c::crc32c(&delta),
        delta,
        peer_id: 1,
        mutation_id: 42,
        valid_from_ms: None,
        valid_until_ms: None,
        interval_only: false,
        device_sent_ms: 0,
        producer_id: 0,
        epoch: 0,
        seq: 0,
    };

    let response = session.handle_delta_push(&msg, None, None, None);
    assert!(response.is_some());
    assert_eq!(response.unwrap().msg_type, SyncMessageType::DeltaAck);
    assert_eq!(session.mutations_processed, 1);
}

#[test]
fn delta_push_defers_rls_until_authoritative_admission() {
    let mut session = make_authenticated_session();

    use crate::control::security::predicate::{CompareOp, PredicateValue, RlsPredicate};
    use crate::control::security::rls::{PolicyType, RlsPolicy, RlsPolicyStore};

    let rls_store = RlsPolicyStore::new();
    let predicate = RlsPredicate::Compare {
        field: "status".into(),
        op: CompareOp::Eq,
        value: PredicateValue::Literal(serde_json::json!("active")),
    };
    rls_store
        .create_policy(RlsPolicy {
            name: "require_active".into(),
            collection: "orders".into(),
            display_collection: "orders".into(),
            tenant_id: 1,
            policy_type: PolicyType::Write,
            compiled_predicate: Some(predicate),
            mode: crate::control::security::predicate::PolicyMode::default(),
            on_deny: Default::default(),
            enabled: true,
            created_by: "admin".into(),
            created_at: 0,
        })
        .unwrap();

    let audit_log = Mutex::new(AuditLog::new(100));
    let dlq = Mutex::new(SyncDlq::new(DlqConfig::default()));

    let data = serde_json::json!({"status": "draft"});
    let delta = nodedb_types::json_to_msgpack(&data).unwrap();
    let msg = DeltaPushMsg {
        collection: "orders".into(),
        device_id: 0,
        delta_signature: [0; 32],
        collection_incarnation: nodedb_types::Hlc::ZERO,
        document_id: "o1".into(),
        checksum: crc32c::crc32c(&delta),
        delta,
        peer_id: 1,
        mutation_id: 42,
        valid_from_ms: None,
        valid_until_ms: None,
        interval_only: false,
        device_sent_ms: 0,
        producer_id: 0,
        epoch: 0,
        seq: 0,
    };

    let response = session.handle_delta_push(&msg, Some(&rls_store), Some(&audit_log), Some(&dlq));

    assert_eq!(
        response.expect("preliminary ack").msg_type,
        SyncMessageType::DeltaAck
    );
    assert_eq!(session.mutations_silent_dropped, 0);
    assert_eq!(session.mutations_processed, 1);
    assert_eq!(audit_log.lock().unwrap().len(), 0);
    assert_eq!(dlq.lock().unwrap().total_entries(), 0);
}

#[test]
fn oversized_delta_rejects_before_rate_limit_or_dlq_clone() {
    let mut session = make_authenticated_session();
    let audit_log = Mutex::new(AuditLog::new(100));
    let dlq = Mutex::new(SyncDlq::new(DlqConfig::default()));
    let msg = DeltaPushMsg {
        collection: "orders".into(),
        document_id: "o1".into(),
        delta: vec![0; nodedb_crdt::DEFAULT_MAX_DELTA_BYTES + 1],
        peer_id: 1,
        mutation_id: 43,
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
    };

    let response = session
        .handle_delta_push(&msg, None, Some(&audit_log), Some(&dlq))
        .expect("oversized reject");
    assert_eq!(response.msg_type, SyncMessageType::DeltaReject);
    assert_eq!(session.mutations_rejected, 1);
    assert_eq!(session.mutations_processed, 0);
    assert_eq!(session.mutations_silent_dropped, 0);
    assert_eq!(audit_log.lock().unwrap().len(), 0);
    assert_eq!(dlq.lock().unwrap().total_entries(), 0);
}

#[test]
fn delta_push_rate_limited_silent_drop() {
    let rate_config = RateLimitConfig {
        rate_per_sec: 0.0,
        burst: 1,
    };
    let mut session = SyncSession::with_rate_limit("rate-test".into(), &rate_config);
    session.authenticated = true;
    session.tenant_id = Some(TenantId::new(1));
    session.username = Some("bob".into());
    session.identity = Some(AuthenticatedIdentity::new_regular(
        2,
        "bob",
        TenantId::new(1),
        crate::control::security::identity::AuthMethod::ApiKey,
        vec![crate::control::security::identity::Role::ReadWrite],
        None,
        AuthenticatedIdentity::default_database_set(false),
    ));

    let data = serde_json::json!({"key": "value"});
    let delta = nodedb_types::json_to_msgpack(&data).unwrap();
    let checksum = crc32c::crc32c(&delta);
    let msg = DeltaPushMsg {
        collection: "docs".into(),
        document_id: "d1".into(),
        delta: delta.clone(),
        peer_id: 1,
        mutation_id: 1,
        device_id: 0,
        delta_signature: [0; 32],
        collection_incarnation: nodedb_types::Hlc::ZERO,
        checksum,
        valid_from_ms: None,
        valid_until_ms: None,
        interval_only: false,
        device_sent_ms: 0,
        producer_id: 0,
        epoch: 0,
        seq: 0,
    };

    let r1 = session.handle_delta_push(&msg, None, None, None);
    assert!(r1.is_some());
    assert_eq!(session.mutations_processed, 1);

    let audit_log = Mutex::new(AuditLog::new(100));
    let dlq = Mutex::new(SyncDlq::new(DlqConfig::default()));

    let msg2 = DeltaPushMsg {
        collection: "docs".into(),
        document_id: "d2".into(),
        delta,
        peer_id: 1,
        mutation_id: 2,
        device_id: 0,
        delta_signature: [0; 32],
        collection_incarnation: nodedb_types::Hlc::ZERO,
        checksum,
        valid_from_ms: None,
        valid_until_ms: None,
        interval_only: false,
        device_sent_ms: 0,
        producer_id: 0,
        epoch: 0,
        seq: 0,
    };
    let r2 = session.handle_delta_push(&msg2, None, Some(&audit_log), Some(&dlq));
    assert!(r2.is_none());
    assert_eq!(session.mutations_silent_dropped, 1);
    assert_eq!(dlq.lock().unwrap().total_entries(), 1);
}

/// The Control Plane no longer keeps an in-memory replay-dedup map: every
/// `handle_delta_push` is processed. Idempotency is enforced durably at the
/// Data-Plane gate (`sync_admit`, keyed on producer-assigned seq — see the
/// `sync_gate` tests); for unfenced clients (producer_id == 0, as here) Loro
/// merge is idempotent, so re-applying converges to the same state. This test
/// pins the new contract: no CP-side short-circuit on a repeated mutation_id.
#[test]
fn delta_push_has_no_cp_side_dedup() {
    let mut session = make_authenticated_session();

    let data = serde_json::json!({"key": "value"});
    let delta = nodedb_types::json_to_msgpack(&data).unwrap();

    let make = |mutation_id: u64, doc: &str| DeltaPushMsg {
        collection: "docs".into(),
        document_id: doc.into(),
        delta: delta.clone(),
        peer_id: 42,
        mutation_id,
        device_id: 0,
        delta_signature: [0; 32],
        collection_incarnation: nodedb_types::Hlc::ZERO,
        checksum: crc32c::crc32c(&delta),
        valid_from_ms: None,
        valid_until_ms: None,
        interval_only: false,
        device_sent_ms: 0,
        producer_id: 0,
        epoch: 0,
        seq: 0,
    };

    // Same mutation_id twice, then an older id, then a newer id — every one is
    // processed by the CP now (dedup is the gate's job, not the session's).
    for (mid, doc) in [(5u64, "d1"), (5, "d1"), (3, "d0"), (6, "d2")] {
        let r = session.handle_delta_push(&make(mid, doc), None, None, None);
        assert_eq!(
            r.expect("delta ack").msg_type,
            SyncMessageType::DeltaAck,
            "every delta push is acked"
        );
    }
    assert_eq!(
        session.mutations_processed, 4,
        "CP processes every delta — no in-memory replay-dedup short-circuit"
    );
}

#[test]
fn crc32c_mismatch_rejects_delta() {
    let mut session = make_authenticated_session();

    let data = serde_json::json!({"key": "value"});
    let delta = nodedb_types::json_to_msgpack(&data).unwrap();

    let valid_checksum = crc32c::crc32c(&delta);
    let msg_ok = DeltaPushMsg {
        collection: "docs".into(),
        document_id: "d1".into(),
        delta: delta.clone(),
        peer_id: 1,
        mutation_id: 1,
        device_id: 0,
        delta_signature: [0; 32],
        collection_incarnation: nodedb_types::Hlc::ZERO,
        checksum: valid_checksum,
        valid_from_ms: None,
        valid_until_ms: None,
        interval_only: false,
        device_sent_ms: 0,
        producer_id: 0,
        epoch: 0,
        seq: 0,
    };
    let r1 = session.handle_delta_push(&msg_ok, None, None, None);
    assert!(r1.is_some());
    assert_eq!(r1.unwrap().msg_type, SyncMessageType::DeltaAck);

    let msg_bad = DeltaPushMsg {
        collection: "docs".into(),
        document_id: "d2".into(),
        delta,
        peer_id: 1,
        mutation_id: 2,
        device_id: 0,
        delta_signature: [0; 32],
        collection_incarnation: nodedb_types::Hlc::ZERO,
        checksum: valid_checksum ^ 0xDEAD,
        valid_from_ms: None,
        valid_until_ms: None,
        interval_only: false,
        device_sent_ms: 0,
        producer_id: 0,
        epoch: 0,
        seq: 0,
    };
    let r2 = session.handle_delta_push(&msg_bad, None, None, None);
    assert!(r2.is_some());
    assert_eq!(r2.unwrap().msg_type, SyncMessageType::DeltaReject);
    assert_eq!(session.mutations_rejected, 1);
}

/// A zero checksum on a non-empty delta is a mismatch like any other.
#[test]
fn zero_checksum_rejects_delta() {
    let mut session = make_authenticated_session();
    let delta = nodedb_types::json_to_msgpack(&serde_json::json!({"key": "value"})).unwrap();
    assert_ne!(crc32c::crc32c(&delta), 0);
    let msg = DeltaPushMsg {
        collection: "docs".into(),
        document_id: "d1".into(),
        delta,
        peer_id: 1,
        mutation_id: 1,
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
    };
    let response = session.handle_delta_push(&msg, None, None, None);
    assert_eq!(
        response.expect("a reject frame").msg_type,
        SyncMessageType::DeltaReject
    );
    assert_eq!(session.mutations_rejected, 1);
}

/// The session emits its `DeltaAck` before the delta has been dispatched to
/// the Data Plane, and stamps it `AckStatus::Applied`. Nothing has been
/// applied at that point — the durable apply happens afterwards, and may be
/// refused. If the connection drops in that window, or the caller forwards the
/// provisional frame, the client records a write that does not exist.
///
/// An acknowledgement must never claim `Applied` before an apply has occurred.
#[test]
fn provisional_delta_ack_does_not_claim_applied() {
    let mut session = make_authenticated_session();

    let data = serde_json::json!({"status": "active"});
    let delta = nodedb_types::json_to_msgpack(&data).unwrap();
    let msg = DeltaPushMsg {
        collection: "orders".into(),
        document_id: "o1".into(),
        checksum: crc32c::crc32c(&delta),
        delta,
        peer_id: 1,
        mutation_id: 42,
        valid_from_ms: None,
        valid_until_ms: None,
        interval_only: false,
        device_sent_ms: 0,
        producer_id: 0,
        epoch: 0,
        seq: 0,
        device_id: 0,
        delta_signature: [0; 32],
        collection_incarnation: nodedb_types::Hlc::ZERO,
    };

    let frame = session
        .handle_delta_push(&msg, None, None, None)
        .expect("an accepted push returns a frame");
    assert_eq!(frame.msg_type, SyncMessageType::DeltaAck);

    let ack: DeltaAckMsg = frame.decode_body().expect("ack body decodes");
    assert_ne!(
        ack.status,
        AckStatus::Applied,
        "the session acknowledged a delta as Applied before it was dispatched \
         to the Data Plane, let alone applied"
    );
}

/// What a session's close line says about the deltas it handled.
///
/// These counters are the operator's only window onto a sync session, so the
/// distinctions they draw are the only ones anybody downstream can act on.
/// Every test here pins a pair of outcomes that produce the same client-visible
/// ack but opposite facts about the database.
fn make_authenticated_session() -> SyncSession {
    let mut session = SyncSession::new("counter-session".into());
    session.authenticated = true;
    session.tenant_id = Some(TenantId::new(1));
    session.username = Some("alice".into());
    session.identity = Some(AuthenticatedIdentity::new_regular(
        1,
        "alice",
        TenantId::new(1),
        crate::control::security::identity::AuthMethod::ApiKey,
        vec![crate::control::security::identity::Role::ReadWrite],
        None,
        AuthenticatedIdentity::default_database_set(false),
    ));
    session
}

/// The counters a session closes with have to distinguish a client whose
/// writes landed from one whose writes were absorbed. Both produce a
/// successful ack, so folding `Duplicate` into `applied` made the second
/// indistinguishable from the first — which is how a session that
/// materialized nothing closed reporting hundreds of applied mutations.
#[test]
fn a_deduplicated_delta_is_not_counted_as_applied() {
    let mut session = make_authenticated_session();

    let applied = SyncFrame::try_encode(
        SyncMessageType::DeltaAck,
        &DeltaAckMsg {
            mutation_id: 1,
            lsn: 0,
            clock_skew_warning_ms: None,
            applied_seq: 1,
            status: AckStatus::Applied,
        },
    )
    .expect("ack encodes");
    let duplicate = SyncFrame::try_encode(
        SyncMessageType::DeltaAck,
        &DeltaAckMsg {
            mutation_id: 2,
            lsn: 0,
            clock_skew_warning_ms: None,
            applied_seq: 2,
            status: AckStatus::Duplicate,
        },
    )
    .expect("ack encodes");

    session.record_delta_outcome(&applied);
    session.record_delta_outcome(&duplicate);

    assert_eq!(session.mutations_applied, 1);
    assert_eq!(session.mutations_deduplicated, 1);
    assert_eq!(session.mutations_rejected, 0);
}

/// The trim count is what turns "every delta was deduplicated" from an
/// indistinguishable state into a visible one, so it must accumulate across
/// the session rather than reporting only the last delta.
#[test]
fn trimmed_operations_accumulate_across_the_session() {
    let mut session = make_authenticated_session();
    assert_eq!(session.ops_trimmed, 0);
    session.record_delta_admission(3);
    session.record_delta_admission(4);
    assert_eq!(session.ops_trimmed, 7);
}

/// A delta that trimmed nothing must leave the counter alone: a resync that
/// re-sends known history is normal, and a counter that ticked on every delta
/// would say nothing about which sessions to look at.
#[test]
fn a_delta_that_trims_nothing_leaves_the_counter_untouched() {
    let mut session = make_authenticated_session();
    session.record_delta_admission(0);
    assert_eq!(session.ops_trimmed, 0);
}

#[test]
fn within_tolerance_returns_none() {
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis() as i64;
    // 1 hour off — within 24h tolerance.
    assert_eq!(compute_clock_skew_warning(now - 3_600_000), None);
}

#[test]
fn past_tolerance_returns_skew() {
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis() as i64;
    // 25 hours in the past.
    let device = now - 25 * 3_600_000;
    let skew = compute_clock_skew_warning(device).expect("should warn");
    assert!(skew > 24 * 3_600_000);
}

#[test]
fn future_past_tolerance_returns_negative_skew() {
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis() as i64;
    // 25 hours in the future.
    let device = now + 25 * 3_600_000;
    let skew = compute_clock_skew_warning(device).expect("should warn");
    assert!(skew < -24 * 3_600_000);
}
