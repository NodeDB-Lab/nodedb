// SPDX-License-Identifier: BUSL-1.1

//! Pre-dispatch policy enforcement (redaction refusal, RLS injection, snapshot
//! pinning, and fenced permission-tree ACL) for native direct operations.

use nodedb_types::protocol::{NativeResponse, OpCode};

use crate::bridge::envelope::PhysicalPlan;

use super::{DispatchCtx, error_to_native, error_to_native_with_sqlstate};

/// Whether `op` allocates a surrogate while its plan is built. Such a write is
/// authorized on its exact collection first, so a refused caller binds none.
pub(super) fn binds_surrogate(op: OpCode) -> bool {
    matches!(
        op,
        OpCode::CrdtApply
            | OpCode::CrdtListInsert
            | OpCode::CrdtListDelete
            | OpCode::CrdtListMove
            | OpCode::KvIncr
            | OpCode::KvIncrFloat
            | OpCode::KvCas
            | OpCode::KvGetSet
            | OpCode::KvFieldSet
            | OpCode::KvBatchPut
            | OpCode::PointPut
            | OpCode::DocumentBatchInsert
            | OpCode::DocumentUpdate
            | OpCode::DocumentUpsert
            | OpCode::VectorInsert
            | OpCode::VectorBatchInsert
            | OpCode::EdgePut
            | OpCode::EdgeDelete
            | OpCode::ColumnarInsert
    )
}

/// Map policy enforcement errors to their native protocol responses.
///
/// Unenforceable policy shapes (`PolicyUnenforceable`, `PlanError`) report
/// SQLSTATE `0A000` (`FEATURE_NOT_SUPPORTED`) matching SQL routes, while
/// authorization denials report `42501` and stale-fence errors preserve their
/// own SQLSTATE.
pub(super) fn policy_error_to_native(seq: u64, error: &crate::Error) -> NativeResponse {
    match error {
        crate::Error::PolicyUnenforceable { .. } | crate::Error::PlanError { .. } => {
            error_to_native_with_sqlstate(
                seq,
                nodedb_types::error::sqlstate::FEATURE_NOT_SUPPORTED,
                error,
            )
        }
        crate::Error::AuthorizationStateBehind { .. } => error_to_native(seq, error),
        other => error_to_native_with_sqlstate(seq, "42501", other),
    }
}

/// Apply fenced permission-tree filtering or refusal to a single native plan.
///
/// Acquires [`auth_fence::permission_view`] (draining pending tree definitions,
/// reloading stale caches, and validating cluster authorization leases), injects
/// the subtree filter or fails closed, and releases the cache read guard before
/// any downstream `.await`.
pub(super) async fn enforce_permission_tree(
    ctx: &DispatchCtx<'_>,
    seq: u64,
    plan: &mut PhysicalPlan,
) -> Option<NativeResponse> {
    let cache =
        match crate::control::security::auth_fence::permission_view(ctx.state, ctx.tenant_id())
            .await
        {
            Ok(cache) => cache,
            Err(error) => return Some(policy_error_to_native(seq, &error)),
        };
    let result = crate::control::planner::rls_injection::inject_permission_tree_for_single_plan(
        ctx.tenant_id().as_u64(),
        ctx.database_id(),
        plan,
        &cache,
        ctx.auth_context(),
    );
    drop(cache);
    result
        .err()
        .map(|error| policy_error_to_native(seq, &error))
}

/// Enforce the full pre-dispatch policy chain on a native direct-op plan.
pub(super) async fn enforce_direct_op_policy(
    ctx: &DispatchCtx<'_>,
    seq: u64,
    plan: &mut PhysicalPlan,
) -> Option<NativeResponse> {
    let tenant_id = ctx.tenant_id();

    // Refuse a read of a redacted column outside the projection, before RLS
    // adds the read policy's own predicates.
    if let Err(e) = crate::control::planner::redaction_refusal::refuse_redacted_expression_reads(
        plan,
        tenant_id,
        ctx.database_id(),
        &crate::control::planner::redaction_refusal::RedactionReadCheck {
            auth: ctx.auth_context(),
            store: &ctx.state.redaction,
            catalog: ctx.state.credentials.catalog(),
        },
    ) {
        return Some(policy_error_to_native(seq, &e));
    }

    // Apply RLS before any special Control-Plane orchestration can observe the plan.
    if let Err(e) = crate::control::planner::rls_injection::inject_rls_for_single_plan(
        tenant_id.as_u64(),
        ctx.database_id(),
        plan,
        &ctx.state.rls,
        ctx.state.credentials.catalog(),
        ctx.auth_context(),
    ) {
        return Some(policy_error_to_native(seq, &e));
    }

    // Inside a transaction block a direct read reads the block's snapshot, as
    // a SQL read does.
    match crate::control::server::shared::session::ensure_txn_snapshot(
        ctx.sessions,
        ctx.peer_addr.into(),
        ctx.state,
    )
    .await
    {
        Ok(Some(snapshot)) => crate::control::planner::system_cut::pin_plan_txn_snapshot(
            plan,
            snapshot.statement_cap(),
        ),
        Ok(None) => {
            if crate::control::planner::system_cut::plan_holds_unpinned_cut(plan)
                && let Err(e) = crate::control::planner::system_cut::pin_single_plan_cuts(
                    ctx.state,
                    ctx.database_id(),
                    plan,
                )
                .await
            {
                return Some(error_to_native(seq, &e));
            }
        }
        Err(e) => return Some(error_to_native(seq, &e)),
    }

    // Refuse what column redaction cannot cover (redacted-column aggregate, graph traversal).
    if let Err(e) = crate::control::planner::redaction_refusal::refuse_unredactable_plan(
        plan,
        tenant_id,
        ctx.database_id(),
        ctx.auth_context(),
        &ctx.state.redaction,
    ) {
        return Some(policy_error_to_native(seq, &e));
    }

    // Enforce permission-tree ACL once through the fenced permission view.
    enforce_permission_tree(ctx, seq, plan).await
}

#[cfg(test)]
mod tests {
    use nodedb_types::TenantId;

    use super::*;

    #[test]
    fn policy_error_maps_unenforceable_to_0a000_and_authz_to_42501() {
        let unenf = policy_error_to_native(
            1,
            &crate::Error::PolicyUnenforceable {
                detail: "no filter slot".into(),
            },
        );
        assert_eq!(
            unenf.error.as_ref().expect("error payload").code,
            nodedb_types::error::sqlstate::FEATURE_NOT_SUPPORTED
        );

        let plan_err = policy_error_to_native(
            2,
            &crate::Error::PlanError {
                detail: "unsupported shape".into(),
            },
        );
        assert_eq!(
            plan_err.error.as_ref().expect("error payload").code,
            nodedb_types::error::sqlstate::FEATURE_NOT_SUPPORTED
        );

        let denied = policy_error_to_native(
            3,
            &crate::Error::RejectedAuthz {
                tenant_id: TenantId::new(1),
                resource: "denied".into(),
            },
        );
        assert_eq!(denied.error.as_ref().expect("error payload").code, "42501");
    }
}
