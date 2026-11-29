// SPDX-License-Identifier: BUSL-1.1

//! Refusals a shape subscribe or resync meets before its snapshot read.
//!
//! Each refusal answers a `ShapeSnapshotReject` that names the shape. The
//! client never waits on a request Origin refused.

use tracing::warn;

use nodedb_types::DatabaseId;
use nodedb_types::sync::wire::ShapeSnapshotRefusal;

use crate::control::security::identity::AuthenticatedIdentity;
use crate::control::server::sync::session::SyncSession;
use crate::control::state::SharedState;

use super::authorize::ShapeAuthorizationFailure;
use super::snapshot::SnapshotFailure;
use super::subscribe::subscription_admission_scope;

/// The reject for a shape the session may not read. Logs the refusal.
pub(super) fn authorization_refusal(
    session_id: &str,
    shape_id: &str,
    failure: ShapeAuthorizationFailure,
) -> SnapshotFailure {
    match failure {
        ShapeAuthorizationFailure::IdentityNotEstablished => {
            warn!(
                session = session_id,
                shape_id, "shape read refused: session has no established identity"
            );
            SnapshotFailure::new(
                ShapeSnapshotRefusal::Unauthenticated,
                "the session has no established identity",
            )
        }
        ShapeAuthorizationFailure::PermissionDenied => {
            warn!(
                session = session_id,
                shape_id, "shape read refused: no read grant on the shape's collection"
            );
            SnapshotFailure::new(
                ShapeSnapshotRefusal::PermissionDenied,
                "no read grant on the shape's collection",
            )
        }
    }
}

/// Run the admission gate and the tenant quota for a snapshot read.
///
/// Blacklist and account status run, the rate limit does not. Shape
/// subscription is not the per-query traffic the rate limiter's cost table
/// models. Charging it against a query rate limit throttles offline-first
/// sync. The session's snapshot bucket bounds its rate instead.
pub(super) fn admit_snapshot_read(
    shared: &SharedState,
    identity: &AuthenticatedIdentity,
    database_id: DatabaseId,
    session: &SyncSession,
) -> Result<(), SnapshotFailure> {
    let tenant_id = identity.tenant_id;
    // The scope fails to resolve only when the OS random source fails. A
    // re-send can succeed.
    let request =
        subscription_admission_scope(shared, identity, database_id, session).map_err(|error| {
            warn!(
                session = %session.session_id,
                tenant_id = tenant_id.as_u64(),
                %error,
                "sync: snapshot read refused, request scope could not be resolved"
            );
            SnapshotFailure::new(
                ShapeSnapshotRefusal::AdmissionUnavailable,
                "the request scope could not be resolved",
            )
        })?;
    crate::control::server::session_auth::check_blacklist_and_status(shared, &request).map_err(
        |error| {
            warn!(
                session = %session.session_id,
                tenant_id = tenant_id.as_u64(),
                %error,
                "sync: snapshot read refused by blacklist, account status or risk policy"
            );
            SnapshotFailure::new(
                ShapeSnapshotRefusal::AdmissionDenied,
                "the admission gate refused the session",
            )
        },
    )?;
    shared.check_tenant_quota(tenant_id).map_err(|error| {
        warn!(
            session = %session.session_id,
            tenant_id = tenant_id.as_u64(),
            %error,
            "sync: snapshot read refused by tenant quota"
        );
        SnapshotFailure::new(
            ShapeSnapshotRefusal::QuotaExceeded,
            format!("the tenant is over its quota: {error}"),
        )
    })
}
