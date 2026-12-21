// SPDX-License-Identifier: BUSL-1.1

//! Read authorization for shape subscriptions.
//!
//! A `ShapeDefinition` is client-supplied and names the collection the server
//! will snapshot, so a shape is a read request wearing a subscription's shape.
//! It carries the same requirements as every other read: an identity
//! established by the handshake, and a read grant on the named collection.
//! This is the read-path counterpart of `authorize_delta_write`.

use nodedb_types::sync::shape::ShapeDefinition;

use crate::control::security::audit::ArcAuditEmitter;
use crate::control::security::identity::{AuthenticatedIdentity, Permission};
use crate::control::server::shared::authorization::authorize_collection;
use crate::control::server::sync::session::SyncSession;
use crate::control::state::SharedState;

/// Why a shape subscription was refused.
///
/// The client gets one refusal for an absent collection and for a missing
/// grant. Telling the two apart discloses which collections exist.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum ShapeAuthorizationFailure {
    /// The session never completed a handshake, so there is no principal to
    /// authorize and no tenant to scope the read to.
    IdentityNotEstablished,
    /// The principal holds no read grant on the shape's collection.
    PermissionDenied,
}

/// Fail closed unless the handshake-bound identity may read this shape.
///
/// Returns the identity on success; the caller takes tenant and database from
/// it rather than from the session's wire-supplied fields, so a shape body can
/// never widen the scope of what it reads.
pub(super) fn authorize_shape_subscription<'a>(
    shared: &SharedState,
    session: &'a SyncSession,
    shape: &ShapeDefinition,
) -> Result<&'a AuthenticatedIdentity, ShapeAuthorizationFailure> {
    let identity = session
        .identity
        .as_ref()
        .ok_or(ShapeAuthorizationFailure::IdentityNotEstablished)?;

    // An array shape reads the array, so it needs the read grant every array
    // read needs: Read on the array name. Graph roots name no single
    // collection, so only the identity is required; such a shape pushes no
    // rows.
    let resource = match &shape.shape_type {
        nodedb_types::sync::shape::ShapeType::Array { array_name, .. } => Some(array_name.as_str()),
        _ => shape.collection(),
    };
    let Some(collection) = resource else {
        return Ok(identity);
    };

    let audit = ArcAuditEmitter(std::sync::Arc::clone(&shared.audit));
    authorize_collection(
        identity,
        session.database_id(),
        collection,
        Permission::Read,
        &shared.permissions,
        &shared.roles,
        &audit,
    )
    .map_err(|_| ShapeAuthorizationFailure::PermissionDenied)?;

    Ok(identity)
}

#[cfg(test)]
#[path = "authorize_tests.rs"]
mod tests;
