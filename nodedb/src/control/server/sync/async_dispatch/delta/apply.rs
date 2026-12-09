// SPDX-License-Identifier: BUSL-1.1

//! Dispatch a CRDT delta to the Data Plane and hand its outcome to the frame
//! builder.

use tracing::warn;

use nodedb_types::sync::wire::{EngineKind, SyncProvenance, stream_id_for};

use crate::control::security::audit::ArcAuditEmitter;
use crate::control::security::identity::AuthenticatedIdentity;
use crate::control::server::shared::metering::{PlanMeteringInfo, meter_dispatch};
use crate::control::server::shared::session::StatementDeadline;
use crate::control::server::shared::write_admission::{check_mirror_writable, check_wal_writable};
use crate::control::state::SharedState;
use crate::types::DatabaseId;

use super::super::super::wire::{CompensationHint, DeltaPushMsg, SyncFrame};
use super::authorize::{authorize_delta_write, permission_denied_delta_reject};
use super::compensation::compensation_hint_for_dispatch_error;
use super::outcome::frame_for_dispatch;
use super::peer_identity::{
    PeerIdentity, PeerIdentityRequest, admit_peer_identity, peer_collision_reason,
};
use super::refusal::{retryable_binding_refusal, terminal_reject};
use super::signature::delta_signature_valid;

/// What one delta's durable dispatch produced.
///
/// The frame is what the client is told; `trimmed_ops` is what the delta
/// actually carried. They are returned together because the session needs both
/// and neither can be derived from the other: two deltas with opposite
/// consequences for the client's data can produce the same frame.
pub(crate) struct DeltaDispatchOutcome {
    pub(crate) frame: Option<SyncFrame>,
    pub(crate) trimmed_ops: u64,
}

impl DeltaDispatchOutcome {
    /// A refusal decided before any CRDT merge ran, so nothing was trimmed.
    pub(super) fn refused(frame: Option<SyncFrame>) -> Self {
        Self {
            frame,
            trimmed_ops: 0,
        }
    }
}

/// The handshake-bound session state a delta apply is evaluated against.
///
/// These travel together because they all describe the same authenticated sync
/// session: the identity the delta is authorized as, the key its ops are signed
/// with, its producer/epoch position, and the peer address the blacklist is
/// checked against.
pub(crate) struct DeltaSessionContext<'a> {
    pub(crate) identity: Option<&'a AuthenticatedIdentity>,
    pub(crate) signing_key: Option<&'a [u8; 32]>,
    pub(crate) producer_id: u64,
    pub(crate) epoch: u64,
    pub(crate) peer_addr: &'a str,
}

/// Whether `delta` fails to state `current`, the incarnation of its collection
/// the catalog holds. Every committed collection has a nonzero incarnation and
/// every client the handshake admits states one, so a delta that states none
/// (`Hlc::ZERO`) is refused like one for a replaced incarnation.
fn incarnation_mismatch(delta: &DeltaPushMsg, current: nodedb_types::Hlc) -> bool {
    delta.collection_incarnation == nodedb_types::Hlc::ZERO
        || delta.collection_incarnation != current
}

/// Apply a CRDT delta on the Data Plane, converting the outcome into the final
/// client frame.
///
/// The in-memory session already produced a provisional `DeltaAck`; this step
/// performs the actual durable apply and finalizes the client frame. Which
/// frame that is — a `DeltaAck` (including the retryable `Gap`) or a terminal
/// `DeltaReject` — is decided in exactly one place, [`frame_for_dispatch`], so
/// the sender's obligation always matches what the server actually did.
pub(crate) async fn apply_delta_and_finalize(
    shared: &SharedState,
    delta_msg: &DeltaPushMsg,
    ack_frame: SyncFrame,
    session: DeltaSessionContext<'_>,
) -> DeltaDispatchOutcome {
    let DeltaSessionContext {
        identity,
        signing_key: session_signing_key,
        producer_id: session_producer_id,
        epoch: session_epoch,
        peer_addr,
    } = session;
    // Pinned once: preview, propose and apply all end at this instant.
    let deadline = StatementDeadline::of_statement(shared);
    use crate::bridge::envelope::PhysicalPlan;
    use nodedb_physical::physical_plan::CrdtOp;

    // Authorize before quota, surrogate allocation, catalog lookup, plan
    // construction, or dispatch. The tenant is derived only from the
    // handshake-bound identity; an absent identity fails closed without a
    // fallback tenant or reconstructed principal.
    let tenant_id = match authorize_delta_write(shared, identity, &delta_msg.collection) {
        Ok(tenant_id) => tenant_id,
        Err(_) => {
            return DeltaDispatchOutcome::refused(permission_denied_delta_reject(delta_msg));
        }
    };
    let identity = match identity {
        Some(identity) => identity,
        None => {
            return DeltaDispatchOutcome::refused(permission_denied_delta_reject(delta_msg));
        }
    };

    // Same binding the session's reads use: the principal's database, not the
    // built-in default. A delta must land in the database its subscriber will
    // read it back from.
    let database_id = identity.default_database.unwrap_or(DatabaseId::DEFAULT);

    // Blacklist + account status, no rate limit: CRDT delta sync is not the
    // per-query traffic the rate-limiter's cost table models, so charging it
    // against a query rate limit will throttle legitimate offline-first
    // sync traffic. A blacklisted or suspended/banned account must not be
    // able to keep pushing deltas, though — `check_blacklist_and_status`
    // runs that half of `check_request_admission`'s gate (plus the
    // internal-service exemption every other transport gets) using the sync
    // session's real remote address.
    // The scope is resolved against that same address, so `$auth.risk_score`
    // is stamped and an IP-conditional grant is evaluated for this device
    // rather than being withheld.
    let request = match crate::control::security::request_scope::ClientRequestScope::for_database(
        identity,
        shared.auth_stores(),
        database_id,
        peer_addr,
    ) {
        Ok(request) => request,
        Err(e) => {
            warn!(error = %e, "sync: delta request scope could not be resolved");
            let detail = e.to_string();
            return terminal_reject(
                delta_msg,
                detail.clone(),
                CompensationHint::Custom {
                    constraint: "request_scope".into(),
                    detail,
                },
            );
        }
    };
    if let Err(e) =
        crate::control::server::session_auth::check_blacklist_and_status(shared, &request)
    {
        warn!(error = %e, "sync: delta rejected by blacklist or account status");
        return terminal_reject(
            delta_msg,
            "sender is blocked",
            CompensationHint::PermissionDenied,
        );
    }

    let source = crate::event::EventSource::CrdtSync;
    if let Err(e) = check_mirror_writable(shared, database_id, source, || Ok(true)) {
        return terminal_reject(
            delta_msg,
            e.to_string(),
            compensation_hint_for_dispatch_error(&e),
        );
    }
    if let Err(e) = check_wal_writable(shared) {
        return DeltaDispatchOutcome::refused(frame_for_dispatch(delta_msg, &ack_frame, Err(e)));
    }

    let audit = ArcAuditEmitter(std::sync::Arc::clone(&shared.audit));
    // RLS write policies are stored keyed by `db_qualified(database_id,
    // collection)`, so the policy is handed that same key or it silently
    // misses a policy on a non-default database. The admission addresses the
    // Data Plane by the same key. `delta_msg.collection` stays bare for the
    // catalog lookup and vShard routing.
    let qualified_collection = crate::control::planner::sql_plan_convert::convert::db_qualified(
        database_id,
        &delta_msg.collection,
    );
    let crs_set = crate::control::crs_context::crs_set_for(shared);
    let policy =
        crate::control::crdt_post_image_policy::ExternalCrdtPostImagePolicy::from_identity(
            tenant_id,
            database_id,
            &qualified_collection,
            identity,
            "sync".into(),
            crate::control::crdt_post_image_policy::PolicyServices {
                rls: &shared.rls,
                audit: &audit,
                crs_set: &crs_set,
            },
        )
        .with_type_guards_from(shared, database_id);

    let (constraint_version_required, signing_required, bitemporal) = match shared
        .credentials
        .catalog()
        .get_collection(database_id, tenant_id.as_u64(), &delta_msg.collection)
    {
        // A delta built against an incarnation a drop and a same-name create
        // replaced writes into a collection that no longer exists. Merged
        // into the new collection's document it would bring the dropped rows
        // back, so it is refused, and the client drops its state for it. A
        // delta that states no incarnation cannot be judged, so it is refused
        // the same way.
        Ok(Some(collection)) if incarnation_mismatch(delta_msg, collection.incarnation) => {
            let reason = if delta_msg.collection_incarnation == nodedb_types::Hlc::ZERO {
                format!(
                    "the delta for collection '{}' states no incarnation; drop the local state \
                     of the collection and sync it again",
                    delta_msg.collection
                )
            } else {
                format!(
                    "collection '{}' was dropped and created again: the delta targets an \
                     incarnation it no longer holds; drop the local state of the collection \
                     and sync it again",
                    delta_msg.collection
                )
            };
            return terminal_reject(
                delta_msg,
                reason.clone(),
                CompensationHint::Custom {
                    constraint: "collection_incarnation".into(),
                    detail: reason,
                },
            );
        }
        Ok(Some(collection)) => (
            collection.constraint_version,
            collection.crdt_signing_required,
            collection.bitemporal,
        ),
        Ok(None) => {
            return terminal_reject(
                delta_msg,
                "collection not found",
                CompensationHint::PermissionDenied,
            );
        }
        Err(error) => {
            warn!(%error, collection = %delta_msg.collection, "sync signing policy lookup failed");
            return terminal_reject(
                delta_msg,
                "collection security policy is temporarily unavailable",
                CompensationHint::PermissionDenied,
            );
        }
    };

    if signing_required && !shared.wal.payloads_authenticated() {
        return terminal_reject(
            delta_msg,
            "SIGNED_DELTAS requires authenticated WAL encryption",
            CompensationHint::PermissionDenied,
        );
    }

    let signing_valid = delta_signature_valid(
        delta_msg,
        identity.user_id,
        session_signing_key,
        session_producer_id,
        session_epoch,
        signing_required,
    );
    if !signing_valid {
        return terminal_reject(
            delta_msg,
            "CRDT delta signature is missing or invalid",
            CompensationHint::PermissionDenied,
        );
    }

    // The signature covers the envelope interval, so the interval is judged
    // only once the signature holds. It stamps every row version the delta
    // writes and rides the replicated op, so replicas and replay agree.
    let valid_time = match super::valid_time::admit_valid_time(delta_msg, bitemporal) {
        Ok(valid_time) => valid_time,
        Err(refused) => return refused,
    };

    // Quota enforcement — reject before dispatch.
    if let Err(e) = shared.check_tenant_quota(tenant_id) {
        warn!(error = %e, "sync: delta validation rejected by quota");
        let detail = e.to_string();
        return terminal_reject(
            delta_msg,
            detail.clone(),
            CompensationHint::Custom {
                constraint: "quota".into(),
                detail,
            },
        );
    }

    // Hold the delta's Loro peer id to this session's producer before a
    // surrogate is assigned or anything is dispatched. A colliding peer id is
    // refused here because it cannot be refused later: past this point the
    // merge absorbs the delta and reports success.
    let peer_identity = admit_peer_identity(
        shared,
        PeerIdentityRequest {
            database_id,
            tenant_id,
            collection: &delta_msg.collection,
            peer_id: delta_msg.peer_id,
            producer_id: session_producer_id,
        },
    )
    .await;
    match peer_identity {
        Ok(PeerIdentity::Owned | PeerIdentity::Unbound) => {}
        Ok(PeerIdentity::Collision { owner_producer_id }) => {
            let reason =
                peer_collision_reason(&delta_msg.collection, delta_msg.peer_id, owner_producer_id);
            return terminal_reject(
                delta_msg,
                reason.clone(),
                CompensationHint::Custom {
                    constraint: CompensationHint::PEER_ID_COLLISION.into(),
                    detail: reason,
                },
            );
        }
        Err(error) => {
            // The binding cannot be established, so whether this peer id is
            // safe to write under is unknown. Admitting the delta will gamble
            // the client's write on it; refusing retryably costs a re-push.
            warn!(
                %error,
                collection = %delta_msg.collection,
                peer_id = delta_msg.peer_id,
                "sync: peer-id binding unavailable; refusing the delta retryably"
            );
            return DeltaDispatchOutcome::refused(retryable_binding_refusal(delta_msg));
        }
    }

    let surrogate = match crate::control::server::surrogate_exchange::assign_surrogate_routed(
        shared,
        nodedb_types::CollectionKey::from_bare(database_id, &delta_msg.collection),
        tenant_id,
        delta_msg.document_id.as_bytes(),
        crate::types::TraceId::ZERO,
    )
    .await
    {
        Ok(s) => s,
        Err(e) => return surrogate_error_outcome(delta_msg, &e),
    };

    // Server-authoritative provenance: producer_id + epoch come from the
    // session's handshake-assigned identity, never from the wire message — a
    // client cannot spoof another producer's id or replay a fenced epoch. Only
    // `seq` is client-owned (the per-producer monotonic counter the gate validates).
    let prov = SyncProvenance {
        producer_id: session_producer_id,
        epoch: session_epoch,
        stream_id: stream_id_for(EngineKind::Crdt, &delta_msg.collection),
        seq: delta_msg.seq,
    };

    let plan = PhysicalPlan::Crdt(CrdtOp::ApplyAuthenticated {
        collection: nodedb_types::QualifiedCollection::new(database_id, &delta_msg.collection),
        document_id: delta_msg.document_id.clone(),
        delta: delta_msg.delta.clone(),
        peer_id: delta_msg.peer_id,
        mutation_id: delta_msg.mutation_id,
        surrogate,
        provenance: prov,
        constraint_version_required,
        expected_frontier_digest: None,
        auth_user_id: identity.user_id,
        auth_device_id: session_producer_id,
        auth_seq_no: delta_msg.seq,
        delta_signature: delta_msg.delta_signature,
        signing_required,
        valid_time,
        interval_only: delta_msg.interval_only,
    });

    // Extracted before `plan` is moved into `authorize_sync_task` below, and
    // only when metering is enabled — the default is disabled, so this is a
    // no-op on the hot path for every deployment that hasn't turned it on.
    let plan_metering_info = shared
        .metering_config
        .enabled
        .then(|| PlanMeteringInfo::extract(&plan));

    // A spent hard quota refuses the delta before it is applied. The charge
    // below runs only once dispatch succeeded, so it can never be where a cap
    // blocks anything. A refusal is surfaced through the same dispatch-error
    // path an authorization failure takes, so the client sees one shape.
    let quota_refusal = plan_metering_info.as_ref().and_then(|info| {
        crate::control::server::shared::quota_admission::admit_quota_for_dispatch(
            shared,
            request.scope(),
            info,
        )
        .err()
    });

    let vshard_id =
        nodedb_types::CollectionKey::from_bare(database_id, &delta_msg.collection).vshard();
    let authorized = super::super::super::raft_dispatch::authorize_sync_task(
        shared,
        Some(identity),
        tenant_id,
        database_id,
        vshard_id,
        plan,
    );
    let _request = shared.tenant_request_guard(tenant_id);
    let dispatch_result = match quota_refusal {
        Some(refusal) => Err(refusal),
        None => match authorized {
            Ok(authorized) => {
                super::super::super::raft_dispatch::dispatch_sync_bytes(
                    shared,
                    &qualified_collection,
                    authorized,
                    deadline,
                    crate::event::EventSource::CrdtSync,
                    &policy,
                )
                .await
            }
            Err(error) => Err(error),
        },
    };

    let trimmed_ops = dispatch_result
        .as_ref()
        .map_or(0, |outcome| outcome.trimmed_ops);

    // Metered only on the dispatch success path, with the real ops-written
    // count — a failed dispatch (`dispatch_result.is_err()`) applied nothing
    // durable. The identity here is the tenant's Lite/edge sync client, not
    // an internal-service principal (`meter_dispatch` still gates on that
    // itself as belt-and-suspenders), so this is real, tenant-attributable
    // write work like any other CRDT apply.
    if dispatch_result.is_ok()
        && let Some(info) = &plan_metering_info
    {
        meter_dispatch(shared, request.scope(), info, Some(trimmed_ops));
    }

    DeltaDispatchOutcome {
        frame: frame_for_dispatch(
            delta_msg,
            &ack_frame,
            dispatch_result.map(|outcome| outcome.payload),
        ),
        trimmed_ops,
    }
}

/// Convert a pre-dispatch `assign_surrogate_routed` failure into either a
/// retryable `Gap` ack (when retryable or when commit outcome is unknown) or a
/// terminal `DeltaReject`.
fn surrogate_error_outcome(delta_msg: &DeltaPushMsg, error: &crate::Error) -> DeltaDispatchOutcome {
    use super::super::super::refusal::{is_retryable_dispatch_error, is_unknown_commit_outcome};

    if (is_retryable_dispatch_error(error) || is_unknown_commit_outcome(error))
        && !matches!(
            compensation_hint_for_dispatch_error(error),
            CompensationHint::RateLimited { .. }
        )
    {
        warn!(
            error = %error,
            collection = %delta_msg.collection,
            doc = %delta_msg.document_id,
            "sync: surrogate assignment failed retryably; refusing the delta retryably"
        );
        return DeltaDispatchOutcome::refused(retryable_binding_refusal(delta_msg));
    }

    warn!(error = %error, "sync: surrogate assignment failed");
    let detail = error.to_string();
    let compensation = match compensation_hint_for_dispatch_error(error) {
        hint @ CompensationHint::RateLimited { .. } => hint,
        _ => CompensationHint::Custom {
            constraint: "surrogate".into(),
            detail: detail.clone(),
        },
    };
    terminal_reject(delta_msg, detail, compensation)
}

#[cfg(test)]
mod tests {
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
        let mut coll = crate::control::security::catalog::StoredCollection::stamped_for_test(
            3, "notes", "device",
        );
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
}
