// SPDX-License-Identifier: BUSL-1.1

//! Write authorization for an inbound CRDT delta.

use std::sync::Arc;

use crate::control::security::audit::ArcAuditEmitter;
use crate::control::security::identity::{AuthenticatedIdentity, Permission};
use crate::control::server::shared::authorization::authorize_collection;
use crate::control::state::SharedState;
use crate::types::{DatabaseId, TenantId};

use super::super::super::wire::{
    CompensationHint, DeltaPushMsg, DeltaRejectMsg, SyncFrame, SyncMessageType,
};

/// Fail closed unless the handshake-bound identity has write access to the
/// target collection. This is used at both the session boundary (before its
/// bookkeeping and validation side effects) and again immediately before plan
/// construction, so a permission revocation between those points cannot reach
/// the Data Plane.
pub(in crate::control::server::sync) fn authorize_delta_write(
    shared: &SharedState,
    identity: Option<&AuthenticatedIdentity>,
    collection: &str,
) -> Result<TenantId, DeltaAuthorizationFailure> {
    let audit = ArcAuditEmitter(Arc::clone(&shared.audit));
    authorize_delta_write_with(
        identity,
        collection,
        &shared.permissions,
        &shared.roles,
        &audit,
    )
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(in crate::control::server::sync) enum DeltaAuthorizationFailure {
    IdentityNotEstablished,
    PermissionDenied,
}

fn authorize_delta_write_with(
    identity: Option<&AuthenticatedIdentity>,
    collection: &str,
    permissions: &crate::control::security::permission::PermissionStore,
    roles: &crate::control::security::role::RoleStore,
    audit: &dyn crate::control::security::audit::AuditEmitter,
) -> Result<TenantId, DeltaAuthorizationFailure> {
    let identity = identity.ok_or(DeltaAuthorizationFailure::IdentityNotEstablished)?;
    authorize_collection(
        identity,
        identity.default_database.unwrap_or(DatabaseId::DEFAULT),
        collection,
        Permission::Write,
        permissions,
        roles,
        audit,
    )
    .map_err(|_| DeltaAuthorizationFailure::PermissionDenied)?;
    Ok(identity.tenant_id)
}

pub(in crate::control::server::sync) fn permission_denied_delta_reject(
    delta_msg: &DeltaPushMsg,
) -> Option<SyncFrame> {
    let reject = DeltaRejectMsg {
        mutation_id: delta_msg.mutation_id,
        reason: "permission denied".into(),
        compensation: Some(CompensationHint::PermissionDenied),
    };
    SyncFrame::try_encode(SyncMessageType::DeltaReject, &reject)
}

#[cfg(test)]
#[path = "authorize_tests.rs"]
mod tests;
