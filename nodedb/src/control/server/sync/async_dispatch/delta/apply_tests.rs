// SPDX-License-Identifier: BUSL-1.1

use std::sync::Arc;

use crate::bridge::dispatch::Dispatcher;
use crate::control::security::identity::{AuthMethod, DatabaseSet, Permission, Role};
use crate::control::security::risk::RiskConfig;
use crate::types::TenantId;
use crate::wal::WalManager;

use super::super::super::super::wire::{DeltaRejectMsg, SyncMessageType};
use super::*;

const PEER_ADDR: &str = "10.0.0.7:44321";

/// Only a delta that states the incarnation the catalog holds is
/// admitted. A delta for an incarnation a drop and a same-name create
/// replaced is refused, and so is one that states none.
#[test]
fn only_the_current_incarnation_is_admitted() {
    let current = nodedb_types::Hlc::new(2_000, 0);
    let dropped = nodedb_types::Hlc::new(1_000, 0);
    let mut msg = delta();
    msg.collection_incarnation = nodedb_types::Hlc::ZERO;
    assert!(
        incarnation_mismatch(&msg, current),
        "an unstated incarnation"
    );
    msg.collection_incarnation = current;
    assert!(
        !incarnation_mismatch(&msg, current),
        "the current incarnation"
    );
    msg.collection_incarnation = dropped;
    assert!(incarnation_mismatch(&msg, current), "a dropped incarnation");
}

fn state_with_risk(risk: RiskConfig) -> (Arc<SharedState>, tempfile::TempDir) {
    let dir = tempfile::tempdir().expect("create delta admission test directory");
    let wal = Arc::new(
        WalManager::open_for_testing(&dir.path().join("delta-admission.wal"))
            .expect("open delta admission test WAL"),
    );
    let (dispatcher, _data_sides) = Dispatcher::new(1, 64);
    let state = SharedState::new_with_risk_config(dispatcher, wal, risk)
        .expect("construct delta admission state");
    (state, dir)
}

fn pusher() -> AuthenticatedIdentity {
    AuthenticatedIdentity::new_regular(
        88,
        "device",
        TenantId::new(3),
        AuthMethod::ApiKey,
        vec![Role::ReadWrite],
        Some(DatabaseId::DEFAULT),
        DatabaseSet::Some(smallvec::smallvec![DatabaseId::DEFAULT]),
    )
}

/// The delta must be authorized before it reaches the admission gate, or
/// the test will be measuring the wrong refusal.
fn grant_write(shared: &SharedState) {
    shared
        .permissions
        .grant(
            "collection:0:3:notes",
            "user:device",
            Permission::Write,
            "admin",
            None,
        )
        .expect("in-memory write grant succeeds");
}

fn delta() -> DeltaPushMsg {
    DeltaPushMsg {
        collection: "notes".into(),
        document_id: "doc-1".into(),
        delta: Vec::new(),
        peer_id: 1,
        mutation_id: 42,
        checksum: 0,
        valid_from_ms: None,
        valid_until_ms: None,
        interval_only: false,
        device_sent_ms: 0,
        producer_id: 1,
        epoch: 1,
        seq: 1,
        device_id: 0,
        delta_signature: [0u8; 32],
        collection_incarnation: nodedb_types::Hlc::new(1_000, 0),
    }
}

fn session(identity: &AuthenticatedIdentity) -> DeltaSessionContext<'_> {
    DeltaSessionContext {
        identity: Some(identity),
        verified_jwt: None,
        session_id: "delta-test-session",
        signing_key: None,
        producer_id: 1,
        epoch: 1,
        peer_addr: PEER_ADDR,
    }
}

fn reject_reason(outcome: &DeltaDispatchOutcome) -> String {
    let frame = outcome
        .frame
        .as_ref()
        .expect("a refused delta always answers with a frame");
    assert_eq!(frame.msg_type, SyncMessageType::DeltaReject);
    frame
        .decode_body::<DeltaRejectMsg>()
        .expect("decode the reject frame")
        .reason
}

fn ack() -> SyncFrame {
    SyncFrame::try_encode(
        SyncMessageType::DeltaAck,
        &nodedb_types::sync::wire::DeltaAckMsg {
            mutation_id: 42,
            lsn: 0,
            clock_skew_warning_ms: None,
            applied_seq: 0,
            status: Default::default(),
        },
    )
    .expect("encode provisional ack")
}

/// With risk scoring enabled and every score inside the allow band, an
/// authorized delta must pass the admission gate and be refused only by
/// the next step (its collection does not exist here).
///
/// The session's address reaches this scope, so the gate has a score to
/// enforce and does not refuse every delta push when `[auth.risk]` is on.
#[tokio::test]
async fn scored_delta_passes_the_admission_gate_instead_of_failing_closed() {
    let (state, _dir) = state_with_risk(RiskConfig {
        enabled: true,
        allow_threshold: 1.0,
        deny_threshold: 2.0,
        ..Default::default()
    });
    grant_write(&state);
    let identity = pusher();

    let outcome = apply_delta_and_finalize(&state, &delta(), ack(), session(&identity)).await;

    assert_eq!(
        reject_reason(&outcome),
        "collection not found",
        "the delta must reach the step after admission, not be refused as unassessed"
    );
}

/// The same address that admits an in-band delta refuses an out-of-band
/// one — proof the score is the session's, not a constant.
#[tokio::test]
async fn deny_band_delta_is_refused_by_the_risk_gate() {
    let (state, _dir) = state_with_risk(RiskConfig {
        enabled: true,
        allow_threshold: -1.0,
        deny_threshold: 0.0,
        ..Default::default()
    });
    grant_write(&state);
    let identity = pusher();

    let outcome = apply_delta_and_finalize(&state, &delta(), ack(), session(&identity)).await;

    assert_eq!(reject_reason(&outcome), "sender is blocked");
}

/// A mirror refuses a delta before any surrogate or catalog work, whether
/// or not it holds the collection.
#[tokio::test]
async fn a_delta_for_a_mirror_is_refused_as_read_only() {
    let (state, _dir) = state_with_risk(RiskConfig::default());
    grant_write(&state);
    state
        .mirror
        .fence
        .mark_read_only_for_test(DatabaseId::DEFAULT, "mirror_db");
    let identity = pusher();

    let outcome = apply_delta_and_finalize(&state, &delta(), ack(), session(&identity)).await;

    let reason = reject_reason(&outcome);
    assert!(reason.contains("read-only mirror"), "{reason}");
    assert!(reason.contains("mirror_db"), "{reason}");
}

/// A read-only WAL answers with a retryable `Gap` ack rather than a
/// terminal `DeltaReject`, so sync clients retain their sequence.
#[tokio::test]
async fn a_delta_on_a_read_only_wal_returns_a_retryable_gap_ack() {
    let (state, _dir) = state_with_risk(RiskConfig::default());
    grant_write(&state);
    state.wal.trip_read_only_for_testing("device full");
    let identity = pusher();

    let outcome = apply_delta_and_finalize(&state, &delta(), ack(), session(&identity)).await;

    let frame = outcome
        .frame
        .as_ref()
        .expect("read-only WAL answers with a DeltaAck frame");
    assert_eq!(frame.msg_type, SyncMessageType::DeltaAck);
    let decoded = frame
        .decode_body::<nodedb_types::sync::wire::DeltaAckMsg>()
        .expect("decode DeltaAckMsg");
    assert_eq!(
        decoded.status,
        nodedb_types::sync::wire::AckStatus::Gap {
            expected: delta().seq
        }
    );
}

#[test]
fn surrogate_error_outcome_classifies_retryable_and_unknown_as_gap() {
    let msg = delta();
    let retryable_errors = [
        crate::Error::NoLeader {
            vshard_id: crate::types::VShardId::new(1),
        },
        crate::Error::NotLeader {
            vshard_id: crate::types::VShardId::new(1),
            leader_node: 2,
            leader_addr: "10.0.0.2:9000".into(),
            leader_term: 3,
        },
        crate::Error::RetryableRefusal {
            reason: "link lost".into(),
        },
        crate::Error::DeadlineExceeded {
            request_id: crate::types::RequestId::new(1),
        },
        crate::Error::ProposalOutcomeUnknown {
            group_id: 1,
            log_index: 7,
        },
    ];
    for err in &retryable_errors {
        let outcome = surrogate_error_outcome(&msg, err);
        let frame = outcome.frame.expect("frame");
        assert_eq!(frame.msg_type, SyncMessageType::DeltaAck, "{err:?}");
        let ack = frame
            .decode_body::<nodedb_types::sync::wire::DeltaAckMsg>()
            .expect("decode ack");
        assert_eq!(
            ack.status,
            nodedb_types::sync::wire::AckStatus::Gap { expected: msg.seq },
            "{err:?}"
        );
    }

    let rate = crate::Error::RateExceeded {
        gate: "writes".into(),
        detail: "limit".into(),
        retry_after_ms: 250,
    };
    let rate_frame = surrogate_error_outcome(&msg, &rate).frame.expect("frame");
    assert_eq!(rate_frame.msg_type, SyncMessageType::DeltaReject);
    let rate_reject: DeltaRejectMsg = rate_frame.decode_body().expect("reject");
    assert_eq!(
        rate_reject.compensation,
        Some(CompensationHint::RateLimited {
            retry_after_ms: 250
        })
    );

    let terminal = crate::Error::Internal {
        detail: "fatal".into(),
    };
    let term_frame = surrogate_error_outcome(&msg, &terminal)
        .frame
        .expect("frame");
    assert_eq!(term_frame.msg_type, SyncMessageType::DeltaReject);
    let term_reject: DeltaRejectMsg = term_frame.decode_body().expect("reject");
    assert!(matches!(
        term_reject.compensation,
        Some(CompensationHint::Custom { ref constraint, .. }) if constraint == "surrogate"
    ));
}

#[tokio::test]
async fn apply_delta_and_finalize_returns_gap_ack_when_surrogate_assign_is_not_leader() {
    let (state, _dir) = state_with_risk(RiskConfig::default());
    grant_write(&state);
    let msg = delta();
    let mut coll =
        crate::control::security::catalog::StoredCollection::stamped_for_test(3, "notes", "device");
    coll.crdt = true;
    coll.incarnation = msg.collection_incarnation;
    state
        .credentials
        .catalog()
        .put_collection(DatabaseId::DEFAULT, &coll)
        .expect("put notes collection");

    let proposer: Arc<crate::control::wal_replication::AsyncRaftProposer> =
        Arc::new(|_vshard, _key, _bytes, _deadline| {
            Box::pin(async {
                Err(crate::Error::NotLeader {
                    vshard_id: crate::types::VShardId::new(0),
                    leader_node: 2,
                    leader_addr: "10.0.0.2:9000".into(),
                    leader_term: 4,
                })
            })
        });
    crate::control::vshard_admission::install_async_raft_proposer(
        &state,
        crate::control::vshard_admission::applying_submit(proposer),
    )
    .expect("install proposer");

    let identity = pusher();
    let outcome = apply_delta_and_finalize(&state, &msg, ack(), session(&identity)).await;

    let frame = outcome.frame.expect("Gap ack frame");
    assert_eq!(frame.msg_type, SyncMessageType::DeltaAck);
    let decoded = frame
        .decode_body::<nodedb_types::sync::wire::DeltaAckMsg>()
        .expect("decode DeltaAckMsg");
    assert_eq!(
        decoded.status,
        nodedb_types::sync::wire::AckStatus::Gap { expected: msg.seq }
    );
    assert_eq!(decoded.applied_seq, msg.seq.saturating_sub(1));
}

#[test]
fn delta_ack_carries_surfaced_wal_lsn() {
    let payload = zerompk::to_msgpack_vec(&nodedb_types::sync::wire::SyncAckResult::acked(
        nodedb_types::sync::wire::AckStatus::Applied,
        7,
    ))
    .expect("encode gate result");
    let frame = super::super::outcome::frame_for_dispatch_with_lsn(
        &delta(),
        &ack(),
        Ok(payload),
        Some(999),
    )
    .expect("ack frame");
    assert_eq!(frame.msg_type, SyncMessageType::DeltaAck);
    let decoded = frame
        .decode_body::<nodedb_types::sync::wire::DeltaAckMsg>()
        .expect("decode DeltaAckMsg");
    assert_eq!(decoded.lsn, 999);
    assert_eq!(decoded.applied_seq, 7);
    assert_eq!(decoded.status, nodedb_types::sync::wire::AckStatus::Applied);
}
