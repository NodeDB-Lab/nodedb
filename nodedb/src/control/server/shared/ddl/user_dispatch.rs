// SPDX-License-Identifier: BUSL-1.1

//! Data-Plane dispatch for DDL and DSL statements a user issued.
//!
//! These statements have a principal behind them, so they take the authorized
//! door: the plan is authorized into a capability, row-level security is
//! applied, and the capability is what reaches storage. Statement handlers use
//! this instead of the system door, which exists only for work no user asked
//! for.

use crate::bridge::envelope::PhysicalPlan;
use crate::control::security::audit::ArcAuditEmitter;
use crate::control::security::identity::AuthenticatedIdentity;
use crate::control::security::jwks::registry::VerifiedJwtClaims;
use crate::control::security::request_scope::RequestAuthScope;
use crate::control::server::shared::clone_write::{
    CloneCheckedOutcome, InterceptAndAuthorizeParams, intercept_and_authorize,
};
use crate::control::server::shared::metering::{
    PlanMeteringInfo, meter_dispatch, operation_for_plan,
};
use crate::control::server::shared::response_payload::payload_or_typed_error;
use crate::control::server::shared::session::StatementDeadline;
use crate::control::state::SharedState;
use crate::types::{DatabaseId, TxnId};
use nodedb_physical::physical_task::{PhysicalTask, PostSetOp};

use super::sync_dispatch::dispatch_authorized;

/// Whether the caller already ran
/// [`check_request_admission`](crate::control::server::session_auth::check_request_admission)
/// for this request at its own transport entry point.
///
/// Every native/pgwire/HTTP caller of this door reaches it only through
/// `shared::ddl::dispatch`, which every one of those transports calls AFTER
/// its own single per-request admission gate — so those callers must pass
/// [`RequestAdmission::AlreadyAdmitted`] or the request is charged against
/// its rate-limit budget twice. The one caller that reaches this door
/// directly, bypassing `shared::ddl::dispatch` entirely — the CDC-sync
/// shape-subscription snapshot (`sync::async_dispatch::shape::snapshot`) —
/// has no earlier admission call on its path (shape subscribe deliberately
/// runs only blacklist + account status + quota, not the full gate) and must pass
/// [`RequestAdmission::NotYetAdmitted`] so this remains the one place that
/// request is ever admitted.
///
/// The peer address lives on the `NotYetAdmitted` variant rather than beside
/// it, because it is read on exactly that path and nowhere else. A separate
/// field will force every `AlreadyAdmitted` caller to supply an empty
/// string that is never read.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum RequestAdmission<'a> {
    /// The caller's own transport entry already ran the full admission gate
    /// for this request; running it again here will double-charge it.
    AlreadyAdmitted,
    /// Nothing upstream of this call has admitted the request yet — this is
    /// the one gate it passes through, against `peer_addr`: the caller's real
    /// remote address, which reaches both the IP blacklist and the risk
    /// scorer.
    NotYetAdmitted { peer_addr: &'a str },
}

/// Parameters for [`dispatch_for_identity`].
///
/// Grouped into a struct rather than passed positionally because the
/// argument count (state, identity, database, collection, plan, deadline,
/// admission) exceeds what a positional call stays readable at.
pub(crate) struct DispatchRequest<'a> {
    pub state: &'a SharedState,
    pub identity: &'a AuthenticatedIdentity,
    pub database_id: DatabaseId,
    pub collection: &'a str,
    pub plan: PhysicalPlan,
    /// The bound of the dispatch, never past the running statement.
    pub deadline: StatementDeadline,
    /// Whether this request still has to pass the admission gate, and — when
    /// it does — the real remote address it is admitted against.
    pub admission: RequestAdmission<'a>,
    /// A read confirms its group on this node before it reads. Writes ignore
    /// it: Raft orders them.
    pub linearizable: bool,
    /// Active session transaction, when a read must merge staged writes.
    pub txn_id: Option<TxnId>,
    /// Verified JWT claims when the caller authenticated via bearer token.
    pub verified_jwt: Option<&'a VerifiedJwtClaims>,
    /// Caller session identifier for `$auth.session_id` and audit attribution.
    pub session_id: Option<&'a str>,
}

struct AuthorizeIdentityRequest<'a> {
    state: &'a SharedState,
    identity: &'a AuthenticatedIdentity,
    database_id: DatabaseId,
    collection: &'a str,
    plan: PhysicalPlan,
    admission: RequestAdmission<'a>,
    txn_id: Option<TxnId>,
    verified_jwt: Option<&'a VerifiedJwtClaims>,
    session_id: Option<&'a str>,
}

/// Authorize `plan` for `identity`, apply row-level security, and dispatch it.
///
/// Returns the Data-Plane payload. Authorization failures and policy refusals
/// surface as typed errors before anything reaches storage.
pub(crate) async fn dispatch_for_identity(req: DispatchRequest<'_>) -> crate::Result<Vec<u8>> {
    let DispatchRequest {
        state,
        identity,
        database_id,
        collection,
        plan,
        deadline,
        admission,
        linearizable,
        txn_id,
        verified_jwt,
        session_id,
    } = req;
    // Extracted before `plan` is moved into `authorize_for_identity` (which
    // consumes it for RLS injection and task construction) — metering needs
    // the collection/engine shape after the dispatch below succeeds, and by
    // then the original plan is long gone. Only the narrow metering shape is
    // captured (see `PlanMeteringInfo`), not a full `plan.clone()`, and only
    // when metering is enabled — the default is disabled, so this is a no-op
    // on the hot path for every caller that hasn't turned it on.
    let plan_metering_info = state
        .metering_config
        .enabled
        .then(|| PlanMeteringInfo::extract(&plan));
    // The metering scope is resolved before dispatch, so a scope error refuses
    // the request instead of surfacing after its work has already happened.
    let metering = plan_metering_info
        .map(|info| {
            resolve_dispatch_scope(
                state,
                identity,
                database_id,
                admission,
                verified_jwt,
                session_id,
            )
            .map(|scope| (info, scope))
        })
        .transpose()?;
    let result = match authorize_for_identity(AuthorizeIdentityRequest {
        state,
        identity,
        database_id,
        collection,
        plan,
        admission,
        txn_id,
        verified_jwt,
        session_id,
    })
    .await?
    {
        // A clone hook served the request itself (copy-up/tombstone applied, or
        // a shadowed-clone read merged from its source): its `Response` is the
        // answer, flattened to bytes the same way the Data Plane's own is, so a
        // caller cannot tell the two apart by error shape.
        CloneCheckedOutcome::Handled(response) => payload_or_typed_error(response),
        CloneCheckedOutcome::Proceed(checked) => {
            dispatch_authorized(state, checked, collection, deadline, linearizable).await
        }
    };
    if result.is_ok() {
        // Metered only on the success path above — a denied/errored/timed-out
        // request performed no billable work, while a clone hook that served
        // the request did the work this dispatch was charged for and is metered
        // like any other success. Resolved from `state`/`identity`/`database_id`
        // rather than threaded out of `authorize_for_identity`, since that
        // function's scope is local to its own clone-check-and-authorize step;
        // this is the same derivation `resolve_dispatch_scope` already gives
        // every other caller in this file, so it cannot disagree with it.
        //
        // `rows: None` — `dispatch_authorized` returns a raw MessagePack
        // payload, and decoding it here solely to count rows will add real
        // per-request cost on this fan-in path for every one of the ~200
        // handlers that go through this door. `meter_dispatch` charges one
        // unit for `None`, which is correct for the lookup/mutation that
        // happened.
        if let Some((info, metering_scope)) = &metering {
            meter_dispatch(state, metering_scope, info, None);
        }
    }
    result
}

/// Resolve the request-scoped auth contract for `identity` against
/// `database_id`, apply row-level security, and authorize the resulting
/// `PhysicalTask`.
///
/// Split out from [`dispatch_for_identity`] so this pre-dispatch step — the
/// part that must never let the task's database and `$auth.database_id`
/// diverge — is directly unit-testable without spinning up the Data Plane
/// dispatch machinery.
///
/// `database_id` flows through [`RequestAuthScope::builder`] as the session
/// database, so `PhysicalTask::database_id` and `$auth.database_id` never
/// resolve separately from `identity`. `scope.database_id()`
/// is what lands on the task, so the two cannot disagree.
///
/// The trailing step is [`intercept_and_authorize`], not a bare
/// `authorize_task_set`: this door hands its task straight to
/// [`dispatch_authorized`], which accepts only a clone-checked capability, so
/// the ~200 handlers behind it inherit clone-write copy-up and clone-read merge
/// without a call-site edit. Order is load-bearing and unchanged ahead of it —
/// admission gate, RLS injection, redaction refusal — so a request is shed, or
/// refused, before any clone work is spent on it.
async fn authorize_for_identity(
    req: AuthorizeIdentityRequest<'_>,
) -> crate::Result<CloneCheckedOutcome> {
    let AuthorizeIdentityRequest {
        state,
        identity,
        database_id,
        collection,
        mut plan,
        admission,
        txn_id,
        verified_jwt,
        session_id,
    } = req;

    // Request-admission gate: internal-service exemption, blacklist, account
    // status, then rate limit — before RLS injection and task authorization,
    // so load is shed before it is spent. Skipped when the caller's own
    // transport entry already ran this gate for the request — see
    // [`RequestAdmission`] for why both cases exist.
    let scope = match admission {
        RequestAdmission::AlreadyAdmitted => resolve_dispatch_scope(
            state,
            identity,
            database_id,
            admission,
            verified_jwt,
            session_id,
        )?,
        RequestAdmission::NotYetAdmitted { peer_addr } => {
            let mut builder = RequestAuthScope::builder(identity, state.auth_stores())
                .with_session_database(Some(database_id))
                .with_optional_verified_jwt(verified_jwt);
            if let Some(session_id) = session_id {
                builder = builder.with_session_id(session_id);
            }
            let request = builder.build_for_client(peer_addr)?;
            crate::control::server::session_auth::check_request_admission(
                state,
                &request,
                operation_for_plan(&plan),
            )?;
            request.into_resolved_scope()
        }
    };

    // Column reads are checked before RLS adds the read policy's predicates.
    crate::control::planner::redaction_refusal::refuse_redacted_expression_reads(
        &plan,
        identity.tenant_id,
        scope.database_id(),
        &crate::control::planner::redaction_refusal::RedactionReadCheck {
            auth: scope.auth(),
            store: &state.redaction,
            catalog: state.credentials.catalog(),
        },
    )?;
    crate::control::planner::rls_injection::inject_rls_for_single_plan(
        identity.tenant_id.as_u64(),
        scope.database_id(),
        &mut plan,
        &state.rls,
        state.credentials.catalog(),
        scope.auth(),
    )?;
    crate::control::planner::redaction_refusal::refuse_unredactable_plan(
        &plan,
        identity.tenant_id,
        scope.database_id(),
        scope.auth(),
        &state.redaction,
    )?;
    // Enforce permission-tree ACL once through the fenced permission view.
    let cache =
        crate::control::security::auth_fence::permission_view(state, identity.tenant_id).await?;
    crate::control::planner::rls_injection::inject_permission_tree_for_single_plan(
        identity.tenant_id.as_u64(),
        scope.database_id(),
        &mut plan,
        &cache,
        scope.auth(),
    )?;
    drop(cache);

    let task = PhysicalTask {
        tenant_id: identity.tenant_id,
        vshard_id: nodedb_types::CollectionKey::from_bare(scope.database_id(), collection).vshard(),
        database_id: scope.database_id(),
        plan,
        post_set_op: PostSetOp::None,
        txn_id,
    };
    let emitter = ArcAuditEmitter(std::sync::Arc::clone(&state.audit));
    intercept_and_authorize(InterceptAndAuthorizeParams {
        state,
        task,
        identity,
        tenant_id: identity.tenant_id,
        permissions: &state.permissions,
        roles: &state.roles,
        emitter: &emitter,
    })
    .await
}

/// Resolve the request-scoped auth contract for a user-issued dispatch.
///
/// The single source both [`PhysicalTask::database_id`] (via
/// [`RequestAuthScope::database_id`]) and `$auth.database_id` (via
/// [`RequestAuthScope::auth`]) are read from — split out from
/// [`authorize_for_identity`] so that guarantee is directly unit-testable.
/// Reads the auth stores off `state`.
///
/// A `NotYetAdmitted` request carries its real remote address, so the scope is
/// resolved against it and `$auth.risk_score` plus any IP-conditional grant
/// are live on this path too. An `AlreadyAdmitted` request was admitted at its
/// own transport entry and reaches this fan-in door with no address in hand;
/// its scope is resolved without one rather than against a placeholder that
/// will be scored as if it were a real client.
fn resolve_dispatch_scope<'a>(
    state: &'a SharedState,
    identity: &'a AuthenticatedIdentity,
    database_id: DatabaseId,
    admission: RequestAdmission<'_>,
    verified_jwt: Option<&'a VerifiedJwtClaims>,
    session_id: Option<&'a str>,
) -> crate::Result<RequestAuthScope<'a>> {
    let mut builder = RequestAuthScope::builder(identity, state.auth_stores())
        .with_session_database(Some(database_id))
        .with_optional_verified_jwt(verified_jwt);
    if let Some(session_id) = session_id {
        builder = builder.with_session_id(session_id);
    }
    match admission {
        RequestAdmission::AlreadyAdmitted => builder.build(),
        RequestAdmission::NotYetAdmitted { peer_addr } => {
            Ok(builder.build_for_client(peer_addr)?.into_resolved_scope())
        }
    }
}

#[cfg(test)]
#[path = "user_dispatch_tests.rs"]
mod tests;
