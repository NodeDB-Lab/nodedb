// SPDX-License-Identifier: BUSL-1.1

//! Authorization for sync writes, before any plan reaches Raft or the Data
//! Plane. Both entry points fail closed on an absent identity: a sync write
//! with no authenticated principal has no tenant to be scoped to.

use std::sync::Arc;

use crate::bridge::envelope::PhysicalPlan;
use crate::control::security::audit::ArcAuditEmitter;
use crate::control::security::auth_context::AuthContext;
use crate::control::security::identity::{AuthenticatedIdentity, Permission};
use crate::control::security::jwks::registry::VerifiedJwtClaims;
use crate::control::security::request_scope::RequestAuthScope;
use crate::control::server::shared::authorization::{
    AuthorizedTask, authorize_collection, authorize_task_set,
};
use crate::control::state::SharedState;
use crate::types::{DatabaseId, TenantId, VShardId};
use nodedb_physical::physical_task::{PhysicalTask, PostSetOp};

pub fn authorize_sync_collection(
    state: &SharedState,
    identity: Option<&AuthenticatedIdentity>,
    tenant_id: TenantId,
    database_id: DatabaseId,
    collection: &str,
) -> crate::Result<()> {
    let identity = identity.ok_or_else(|| crate::Error::RejectedAuthz {
        tenant_id,
        resource: "authenticated sync identity required".into(),
    })?;
    let emitter = ArcAuditEmitter(Arc::clone(&state.audit));
    authorize_collection(
        identity,
        database_id,
        collection,
        Permission::Write,
        &state.permissions,
        &state.roles,
        &emitter,
    )
    .map_err(crate::Error::from)
}

pub fn authorize_sync_task(
    state: &SharedState,
    identity: Option<&AuthenticatedIdentity>,
    tenant_id: TenantId,
    database_id: DatabaseId,
    vshard_id: VShardId,
    plan: PhysicalPlan,
) -> crate::Result<AuthorizedTask> {
    let identity = identity.ok_or_else(|| crate::Error::RejectedAuthz {
        tenant_id,
        resource: "authenticated sync identity required".into(),
    })?;
    let task = PhysicalTask {
        tenant_id,
        vshard_id,
        database_id,
        plan,
        post_set_op: PostSetOp::None,
        txn_id: None,
    };
    let emitter = ArcAuditEmitter(Arc::clone(&state.audit));
    authorize_task_set(
        identity,
        std::slice::from_ref(&task),
        &state.permissions,
        &state.roles,
        &emitter,
    )
    .map_err(crate::Error::from)?
    .into_tasks()
    .into_iter()
    .next()
    .ok_or_else(|| crate::Error::Internal {
        detail: "sync authorization returned no capability".into(),
    })
}

/// Enforce write RLS and fenced permission-tree access on a sync write plan
/// before authorization and Raft or Data-Plane dispatch.
pub(crate) async fn apply_write_policy(
    state: &SharedState,
    tenant_id: TenantId,
    database_id: DatabaseId,
    auth: &AuthContext,
    plan: &mut PhysicalPlan,
) -> crate::Result<()> {
    crate::control::planner::rls_injection::inject_rls_for_single_plan(
        tenant_id.as_u64(),
        database_id,
        plan,
        &state.rls,
        state.credentials.catalog(),
        auth,
    )?;
    let cache = crate::control::security::auth_fence::permission_view(state, tenant_id).await?;
    let res = crate::control::planner::rls_injection::inject_permission_tree_for_single_plan(
        tenant_id.as_u64(),
        database_id,
        plan,
        &cache,
        auth,
    );
    drop(cache);
    res
}

/// Apply write RLS and fenced permission-tree checks with caller `auth`,
/// authorize `plan` for `owner`, and propose it. The entry's apply appends
/// the write's redo record on every replica.
pub(crate) async fn authorize_and_dispatch_with_auth(
    state: &SharedState,
    identity: Option<&AuthenticatedIdentity>,
    auth: &AuthContext,
    owner: crate::control::server::dispatch_utils::RecordOwner,
    mut plan: PhysicalPlan,
) -> crate::Result<Vec<u8>> {
    let resolved = identity.ok_or_else(|| crate::Error::RejectedAuthz {
        tenant_id: owner.tenant_id,
        resource: "authenticated sync identity required".into(),
    })?;
    if owner.tenant_id == resolved.tenant_id || resolved.is_superuser {
        apply_write_policy(state, owner.tenant_id, owner.database_id, auth, &mut plan).await?;
    }
    let authorized = authorize_sync_task(
        state,
        Some(resolved),
        owner.tenant_id,
        owner.database_id,
        owner.vshard_id,
        plan,
    )?;
    super::response::dispatch_sync_payload(state, authorized).await
}

/// Resolve a request auth scope for `owner`, apply write RLS and fenced
/// permission-tree checks, authorize `plan` for `owner`, and propose it.
/// The entry's apply appends the write's redo record on every replica.
pub(crate) async fn authorize_and_dispatch(
    state: &SharedState,
    identity: Option<&AuthenticatedIdentity>,
    verified_jwt: Option<&VerifiedJwtClaims>,
    session_id: Option<&str>,
    owner: crate::control::server::dispatch_utils::RecordOwner,
    plan: PhysicalPlan,
) -> crate::Result<Vec<u8>> {
    let resolved = identity.ok_or_else(|| crate::Error::RejectedAuthz {
        tenant_id: owner.tenant_id,
        resource: "authenticated sync identity required".into(),
    })?;
    let mut builder = RequestAuthScope::builder(resolved, state.auth_stores())
        .with_session_database(Some(owner.database_id))
        .with_optional_verified_jwt(verified_jwt);
    if let Some(session_id) = session_id {
        builder = builder.with_session_id(session_id);
    }
    let scope = builder.build()?;
    authorize_and_dispatch_with_auth(state, identity, scope.auth(), owner, plan).await
}

#[cfg(test)]
#[path = "authorize_tests.rs"]
mod tests;
