// SPDX-License-Identifier: BUSL-1.1

//! Dispatch a CRDT delta to the Data Plane and hand its outcome to the frame
//! builder.

use tracing::warn;

use nodedb_types::sync::wire::{EngineKind, SyncProvenance, stream_id_for};

use crate::control::security::audit::ArcAuditEmitter;
use crate::control::security::identity::AuthenticatedIdentity;
use crate::control::security::jwks::registry::VerifiedJwtClaims;
use crate::control::security::request_scope::RequestAuthScope;
use crate::control::server::shared::metering::{PlanMeteringInfo, meter_dispatch};
use crate::control::server::shared::session::StatementDeadline;
use crate::control::server::shared::write_admission::{check_mirror_writable, check_wal_writable};
use crate::control::state::SharedState;
use crate::types::DatabaseId;

use super::super::super::wire::{CompensationHint, DeltaPushMsg, SyncFrame};
use super::authorize::{authorize_delta_write, permission_denied_delta_reject};
use super::compensation::compensation_hint_for_dispatch_error;
use super::outcome::{frame_for_dispatch, frame_for_dispatch_with_lsn};
use super::peer_identity::{
    PeerIdentity, PeerIdentityRequest, admit_peer_identity, peer_collision_reason,
};
use super::refusal::{retryable_binding_refusal, surrogate_error_outcome, terminal_reject};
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
    pub(crate) wal_lsn: Option<u64>,
}

impl DeltaDispatchOutcome {
    /// A refusal decided before any CRDT merge ran, so nothing was trimmed.
    pub(super) fn refused(frame: Option<SyncFrame>) -> Self {
        Self {
            frame,
            trimmed_ops: 0,
            wal_lsn: None,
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
    pub(crate) verified_jwt: Option<&'a VerifiedJwtClaims>,
    pub(crate) session_id: &'a str,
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
        verified_jwt,
        session_id,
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
    let request = match RequestAuthScope::builder(identity, shared.auth_stores())
        .with_session_database(Some(database_id))
        .with_session_id(session_id)
        .with_optional_verified_jwt(verified_jwt)
        .build_for_client(peer_addr)
    {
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
    if let Err(e) = crate::control::server::session_auth::check_write_admission(shared, &request) {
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
    let policy = crate::control::crdt_post_image_policy::ExternalCrdtPostImagePolicy::with_auth(
        tenant_id,
        &qualified_collection,
        request.scope().auth().clone(),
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

    let (dispatch_payload, wal_lsn) = match dispatch_result {
        Ok(outcome) => (Ok(outcome.payload), outcome.wal_lsn),
        Err(error) => (Err(error), None),
    };

    DeltaDispatchOutcome {
        frame: frame_for_dispatch_with_lsn(delta_msg, &ack_frame, dispatch_payload, wal_lsn),
        trimmed_ops,
        wal_lsn,
    }
}

#[cfg(test)]
#[path = "apply_tests.rs"]
mod tests;
