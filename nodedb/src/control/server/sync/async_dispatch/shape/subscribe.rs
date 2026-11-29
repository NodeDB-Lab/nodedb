// SPDX-License-Identifier: BUSL-1.1

//! Shape-subscription snapshot dispatch (subscribe + resync).

use tracing::{info, warn};

use nodedb_types::DatabaseId;
use nodedb_types::sync::wire::ShapeSnapshotRefusal;

use crate::control::security::identity::AuthenticatedIdentity;
use crate::control::security::request_scope::ClientRequestScope;
use crate::control::server::sync::inbound_body::decode_inbound;
use crate::control::server::sync::session::SyncSession;
use crate::control::state::SharedState;
use crate::event::crdt_sync::SubscribedShape;
use crate::event::crdt_sync::delivery::ShapeRegistration;

use super::super::super::shape::ShapeScope;
use super::super::super::wire::{SyncFrame, SyncMessageType};
use super::admission::{admit_snapshot_read, authorization_refusal};
use super::authorize::{ShapeAuthorizationFailure, authorize_shape_subscription};
use super::limits::MAX_SHAPES_PER_SESSION;
use super::snapshot::{SnapshotFailure, SnapshotRequest, take_shape_snapshot};

/// Rewrite the collection a document or vector shape names, or the array an
/// array shape names, to its bare name in `database_id`. A foreign or
/// malformed name is an error.
fn normalize_shape_collection(
    database_id: DatabaseId,
    shape: &mut nodedb_types::sync::shape::ShapeDefinition,
) -> crate::Result<()> {
    use nodedb_types::sync::shape::ShapeType;

    match &mut shape.shape_type {
        ShapeType::Document { collection, .. } | ShapeType::Vector { collection, .. } => {
            *collection = crate::control::server::shared::request_collection::request_collection(
                database_id,
                collection,
            )?;
            Ok(())
        }
        // An array name is authorized and routed like a collection name.
        ShapeType::Array { array_name, .. } => {
            *array_name = crate::control::server::shared::request_collection::request_collection(
                database_id,
                array_name,
            )?;
            Ok(())
        }
        ShapeType::Graph { .. } => Ok(()),
        // A shape type this build does not know names no checked collection.
        _ => Err(crate::Error::BadRequest {
            detail: "sync: unsupported shape type".into(),
        }),
    }
}

/// Handle ShapeSubscribe with real WAL LSN and Data Plane snapshot.
pub(in crate::control::server::sync) async fn handle_shape_subscribe_async(
    shared: &SharedState,
    session: &SyncSession,
    frame: &SyncFrame,
) -> Option<SyncFrame> {
    let Some(mut msg) = decode_inbound::<super::super::super::shape::handler::ShapeSubscribeMsg>(
        &session.session_id,
        frame,
    ) else {
        return malformed_request_reject();
    };
    if let Err(error) = normalize_shape_collection(session.database_id(), &mut msg.shape) {
        warn!(
            session = %session.session_id,
            shape_id = %msg.shape.shape_id,
            error = %error,
            "sync: shape subscribe refused, the collection name is not valid in the session database"
        );
        return SnapshotFailure::new(
            ShapeSnapshotRefusal::InvalidCollection,
            "the shape's collection name is not valid in the session database",
        )
        .reject_frame(&msg.shape.shape_id);
    }

    // Authorize before the registry records anything and before any tenant
    // accounting: a subscription the session cannot read must leave no trace.
    // It is answered with a reject, never a snapshot.
    let identity = match authorize_shape_subscription(shared, session, &msg.shape) {
        Ok(identity) => identity,
        Err(failure) => {
            return authorization_refusal(&session.session_id, &msg.shape.shape_id, failure)
                .reject_frame(&msg.shape.shape_id);
        }
    };
    let tenant_id = identity.tenant_id;
    let database_id = session.database_id();

    // A session holds a bounded number of shapes. A replace of a held ID
    // stays within the bound.
    if !shared.shape_registry.can_hold(
        &session.session_id,
        &msg.shape.shape_id,
        MAX_SHAPES_PER_SESSION,
    ) {
        warn!(
            session = %session.session_id,
            shape_id = %msg.shape.shape_id,
            limit = MAX_SHAPES_PER_SESSION,
            "sync: shape subscribe refused, the session holds the most shapes it may"
        );
        return SnapshotFailure::new(
            ShapeSnapshotRefusal::ShapeLimitReached,
            format!("the session holds {MAX_SHAPES_PER_SESSION} shapes, the most it may"),
        )
        .reject_frame(&msg.shape.shape_id);
    }

    // A blacklisted, suspended or banned account, or one over its quota,
    // gets no snapshot.
    if let Err(failure) = admit_snapshot_read(shared, identity, database_id, session) {
        return failure.reject_frame(&msg.shape.shape_id);
    }

    // The authorized shape enters the session's delivery registration before
    // the snapshot is read, so a write that lands between the snapshot and
    // the registration is still pushed. Pushes queued meanwhile go out after
    // the snapshot frame, and each passes the push-time checks.
    let registration = register_row_pushes(shared, session, &msg.shape);

    // Get current WAL LSN — this is the watermark for the snapshot.
    let current_lsn = shared.wal.next_lsn().as_u64().saturating_sub(1);

    // A failed snapshot registers no subscription, and the subscriber is told
    // with a `ShapeSnapshotReject` frame.
    let snapshot_data = match take_shape_snapshot(SnapshotRequest {
        shared,
        session_id: &session.session_id,
        shape: &msg.shape,
        identity,
        tenant_id,
        database_id,
        peer_addr: &session.device_metadata.remote_addr,
    })
    .await
    {
        Ok(snapshot) => snapshot,
        Err(failure) => {
            if let ShapeRegistration::Registered { replaced } = registration {
                shared.crdt_sync_delivery.restore_shape(
                    &session.session_id,
                    &msg.shape.shape_id,
                    replaced,
                );
            }
            return failure.reject_frame(&msg.shape.shape_id);
        }
    };

    // Register the shape subscription in the persistent registry.
    let response = super::super::super::shape::handler::handle_subscribe(
        &session.session_id,
        tenant_id.as_u64(),
        database_id,
        &msg,
        &shared.shape_registry,
        current_lsn,
        |_shape, _lsn| snapshot_data,
    );

    info!(
        session = %session.session_id,
        shape_id = %msg.shape.shape_id,
        lsn = current_lsn,
        "shape subscribed with WAL LSN watermark"
    );

    response
}

/// Add an authorized shape to the session's row-push registration.
///
/// A document shape pushes the rows its predicate matches. A vector shape
/// adds nothing: its snapshot ships the collection name and no row, so the
/// shape defines no row set for a push to extend. A graph shape names no
/// single collection and adds nothing. An array shape adds nothing here: its
/// frames go through the array delivery path and its own push-time check.
fn register_row_pushes(
    shared: &SharedState,
    session: &SyncSession,
    shape: &nodedb_types::sync::shape::ShapeDefinition,
) -> ShapeRegistration {
    use nodedb_types::sync::shape::ShapeType;

    let subscribed = match &shape.shape_type {
        ShapeType::Document {
            collection,
            predicate,
        } => SubscribedShape::new(collection.clone(), predicate.clone()),
        ShapeType::Vector { .. } | ShapeType::Graph { .. } | ShapeType::Array { .. } => None,
        // A shape type this build does not know pushes nothing.
        _ => None,
    };
    // An undecodable predicate is refused by the snapshot, so it is not held.
    // The new subscription still replaces any shape held under its ID.
    let Some(subscribed) = subscribed else {
        let replaced = shared
            .crdt_sync_delivery
            .unsubscribe_shape(&session.session_id, &shape.shape_id);
        return ShapeRegistration::Registered { replaced };
    };
    shared
        .crdt_sync_delivery
        .subscribe_shape(&session.session_id, &shape.shape_id, subscribed)
}

/// Re-snapshot a previously subscribed shape in response to a ResyncRequest.
///
/// Decodes the request, re-authorizes the shape, looks it up in the persistent
/// registry, runs the same snapshot machinery as subscribe, and returns a
/// ShapeSnapshot frame re-based at the current WAL LSN. Every refusal answers
/// a ShapeSnapshotReject naming the requested shape.
///
/// Authorization is repeated here rather than trusted from subscribe time: a
/// grant revoked between subscribing and resyncing must take effect on the next
/// read, not at the next reconnect.
pub(in crate::control::server::sync) async fn handle_resync_request_async(
    shared: &SharedState,
    session: &SyncSession,
    frame: &SyncFrame,
) -> Option<SyncFrame> {
    use nodedb_types::sync::wire::ResyncRequestMsg;

    let Some(msg) = decode_inbound::<ResyncRequestMsg>(&session.session_id, frame) else {
        return malformed_request_reject();
    };

    // An empty ID names no shape, so the reject carries the empty ID.
    if msg.shape_id.is_empty() {
        warn!(
            session = %session.session_id,
            "sync: resync request refused, it names no shape"
        );
        return SnapshotFailure::new(
            ShapeSnapshotRefusal::UnknownShape,
            "the resync request names no shape",
        )
        .reject_frame("");
    }

    resync_shape(shared, session, &msg.shape_id).await
}

/// The reject for a subscribe or resync body that does not decode. It names
/// no shape, so it carries an empty shape ID.
fn malformed_request_reject() -> Option<SyncFrame> {
    SnapshotFailure::new(
        ShapeSnapshotRefusal::MalformedRequest,
        "the request body does not decode",
    )
    .reject_frame("")
}

/// Re-snapshot the session's shape `shape_id` at the current WAL LSN.
///
/// Serves a client `ResyncRequest`, and the server-side resync of a shape
/// whose deltas the session's full queue dropped. Authorization, admission
/// and quota run again, as for every snapshot.
async fn resync_shape(
    shared: &SharedState,
    session: &SyncSession,
    shape_id: &str,
) -> Option<SyncFrame> {
    // Session IDs are reusable across reconnects, so the registry lookup is
    // scoped to the authenticated tenant and database. A session with no
    // established identity has no scope and therefore nothing to resync.
    let Some(identity) = session.identity.as_ref() else {
        return authorization_refusal(
            &session.session_id,
            shape_id,
            ShapeAuthorizationFailure::IdentityNotEstablished,
        )
        .reject_frame(shape_id);
    };
    let scope = ShapeScope {
        tenant_id: identity.tenant_id.as_u64(),
        database_id: session.database_id(),
    };

    let shape = match shared
        .shape_registry
        .get_shape(&session.session_id, scope, shape_id)
    {
        Some(s) => s,
        None => {
            warn!(
                session = %session.session_id,
                shape_id = %shape_id,
                "sync: resync request refused, the session holds no such shape"
            );
            return SnapshotFailure::new(
                ShapeSnapshotRefusal::UnknownShape,
                "the session holds no subscribed shape under this ID",
            )
            .reject_frame(shape_id);
        }
    };

    let identity = match authorize_shape_subscription(shared, session, &shape) {
        Ok(identity) => identity,
        Err(failure) => {
            return authorization_refusal(&session.session_id, shape_id, failure)
                .reject_frame(shape_id);
        }
    };
    let tenant_id = identity.tenant_id;
    let database_id = session.database_id();

    if let Err(failure) = admit_snapshot_read(shared, identity, database_id, session) {
        return failure.reject_frame(shape_id);
    }

    let current_lsn = shared.wal.next_lsn().as_u64().saturating_sub(1);

    let snapshot_data = match take_shape_snapshot(SnapshotRequest {
        shared,
        session_id: &session.session_id,
        shape: &shape,
        identity,
        tenant_id,
        database_id,
        peer_addr: &session.device_metadata.remote_addr,
    })
    .await
    {
        Ok(snapshot) => snapshot,
        Err(failure) => return failure.reject_frame(shape_id),
    };

    let snapshot = super::super::super::shape::handler::ShapeSnapshotMsg {
        shape_id: shape_id.to_string(),
        data: snapshot_data.data,
        snapshot_lsn: current_lsn,
        doc_count: snapshot_data.doc_count,
    };

    info!(
        session = %session.session_id,
        shape_id = %shape_id,
        lsn = current_lsn,
        doc_count = snapshot.doc_count,
        "resync snapshot sent"
    );

    SyncFrame::try_encode(SyncMessageType::ShapeSnapshot, &snapshot)
}

/// Resolve the admission scope for a shape subscription or resync from the
/// session's own real remote address.
///
/// Shared by both handlers so neither can resolve a scope the other would not.
/// The address is the session's, not a placeholder: it is what stamps
/// `$auth.risk_score` — without it the risk gate refuses every subscription as
/// unassessed once `[auth.risk]` is enabled — and what lets a `REQUIRE IP`
/// scope grant apply to this subscriber instead of being silently withheld.
pub(super) fn subscription_admission_scope<'a>(
    shared: &'a SharedState,
    identity: &'a AuthenticatedIdentity,
    database_id: DatabaseId,
    session: &'a SyncSession,
) -> crate::Result<ClientRequestScope<'a, 'a>> {
    ClientRequestScope::for_database(
        identity,
        shared.auth_stores(),
        database_id,
        &session.device_metadata.remote_addr,
    )
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use crate::bridge::dispatch::Dispatcher;
    use crate::control::security::identity::{AuthMethod, DatabaseSet, Role};
    use crate::control::security::risk::RiskConfig;
    use crate::control::security::scope::grant::ScopeGrantParams;
    use crate::types::TenantId;
    use crate::wal::WalManager;

    use super::*;

    /// A shared state whose risk scorer is enabled with an allow band that
    /// covers every score, so anything the gate refuses was refused because
    /// nothing could be scored — not because the score was bad.
    fn state_with_risk(risk: RiskConfig) -> (Arc<SharedState>, tempfile::TempDir) {
        let dir = tempfile::tempdir().expect("create shape admission test directory");
        let wal = Arc::new(
            WalManager::open_for_testing(&dir.path().join("shape-admission.wal"))
                .expect("open shape admission test WAL"),
        );
        let (dispatcher, _data_sides) = Dispatcher::new(1, 64);
        let state = SharedState::new_with_risk_config(dispatcher, wal, risk)
            .expect("construct shape admission state");
        (state, dir)
    }

    fn subscriber() -> AuthenticatedIdentity {
        AuthenticatedIdentity::new_regular(
            77,
            "device",
            TenantId::new(1),
            AuthMethod::ApiKey,
            vec![Role::ReadWrite],
            None,
            DatabaseSet::Some(smallvec::smallvec![DatabaseId::DEFAULT]),
        )
    }

    fn session_from(remote_addr: &str) -> SyncSession {
        let mut session = SyncSession::new("s_shape_admission".into());
        session.device_metadata.remote_addr = remote_addr.to_string();
        session
    }

    /// The subscription scope must carry the session's own remote address, so
    /// risk scoring produces a verdict instead of the gate refusing every
    /// subscription as unassessed. Before the address reached this scope, an
    /// operator enabling `[auth.risk]` took shape subscribe and resync offline
    /// entirely.
    #[test]
    fn subscription_scope_is_scored_from_the_sessions_remote_address() {
        let (state, _dir) = state_with_risk(RiskConfig {
            enabled: true,
            allow_threshold: 1.0,
            deny_threshold: 2.0,
            ..Default::default()
        });
        let identity = subscriber();
        let session = session_from("10.0.0.7:44321");

        let request =
            subscription_admission_scope(&state, &identity, DatabaseId::DEFAULT, &session)
                .expect("resolve admission scope");

        assert_eq!(request.peer_addr(), "10.0.0.7:44321");
        assert!(
            request.scope().auth().risk_score.is_some(),
            "the session's address must reach the risk scorer"
        );
        assert!(
            state
                .risk_scorer
                .refusal_for(request.scope().auth())
                .is_none(),
            "an assessed, in-band subscription must not be refused"
        );
    }

    /// The silent half of the same defect: a grant conditioned on the client's
    /// network must apply to a subscriber inside it. With no address in the
    /// scope the condition can never be satisfied, so the scope was withheld
    /// with no error anywhere.
    #[test]
    fn ip_conditional_grant_is_honoured_for_a_subscriber_inside_the_network() {
        let (state, _dir) = state_with_risk(RiskConfig::default());
        let identity = subscriber();
        state
            .scope_grants
            .grant(ScopeGrantParams {
                scope_name: "sync:shapes",
                grantee_type: "user",
                grantee_id: "77",
                granted_by: "admin",
                expires_at: 0,
                grace_period_secs: 0,
                on_expire_action: "",
                conditions: vec![
                    crate::control::security::conditional::GrantCondition::RequireIp {
                        allowed_cidrs: vec!["10.0.0.0/8".into()],
                    },
                ],
            })
            .expect("grant the IP-conditional scope");

        let inside = session_from("10.0.0.7:44321");
        let granted = subscription_admission_scope(&state, &identity, DatabaseId::DEFAULT, &inside)
            .expect("resolve admission scope");
        assert_eq!(
            granted
                .scope()
                .auth()
                .metadata
                .get("scope_status.sync:shapes"),
            Some(&nodedb_types::Value::String("active".into())),
            "a subscriber inside the permitted network must hold the conditional scope"
        );

        let outside = session_from("203.0.113.9:44321");
        let withheld =
            subscription_admission_scope(&state, &identity, DatabaseId::DEFAULT, &outside)
                .expect("resolve admission scope");
        assert!(
            !withheld
                .scope()
                .auth()
                .metadata
                .contains_key("scope_status.sync:shapes"),
            "a subscriber outside the permitted network must not hold it"
        );
    }
}
