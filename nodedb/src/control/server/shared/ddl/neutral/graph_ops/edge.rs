// SPDX-License-Identifier: BUSL-1.1

//! Node label handlers (GRAPH LABEL / GRAPH UNLABEL) and the response and
//! home helpers the edge writes share. `GRAPH INSERT EDGE` is in
//! `edge_insert`, `GRAPH DELETE EDGE` in `edge_delete`.
//!
//! Each function receives already-parsed typed fields; handlers never touch
//! `&str` parse paths.

use crate::bridge::envelope::PhysicalPlan;
use crate::control::security::identity::AuthenticatedIdentity;
use crate::control::server::shared::sql::staging_predicates::require_affected_count;
use crate::control::state::SharedState;
use crate::types::{DatabaseId, VShardId};
use nodedb_physical::physical_plan::GraphOp;

use super::super::super::result::{DdlError, DdlResult};
use super::edge_stage::stage_edge_write_in_txn;
use super::edge_unit::in_transaction_block;
use super::support::ddl_err;
use crate::control::server::shared::ddl::neutral::refusal::response_verdict;
use crate::control::server::shared::session::DmlTxnCtx;

/// Read the affected count off a Data-Plane response. A missing count is an
/// error, never a default.
pub(super) fn response_affected(
    response: &crate::bridge::envelope::Response,
) -> Result<u64, DdlError> {
    require_affected_count(response.payload.as_bytes()).map_err(|e| {
        DdlError::from_error_in_context("edge write response is missing its affected count", &e)
    })
}

/// The home vShard(s) an edge resolves to: `vsrc` holds the forward row, `vdst`
/// the reverse row. `single_home` is true when both share one vShard.
/// Bundled for [`stage_edge_dual_home`](super::edge_stage::stage_edge_dual_home).
pub struct EdgeHomes {
    pub vsrc: VShardId,
    pub vdst: VShardId,
    pub single_home: bool,
}

/// Require database write permission before mutating graph node labels.
fn authorize_node_label_write(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    database_id: DatabaseId,
) -> Result<(), DdlError> {
    if identity.is_superuser {
        return Ok(());
    }
    let audit =
        crate::control::security::audit::ArcAuditEmitter(std::sync::Arc::clone(&state.audit));
    crate::control::server::shared::authorization::authorize_database_permission(
        identity,
        database_id,
        crate::control::security::identity::Permission::Write,
        state.credentials.catalog(),
        &audit,
    )
    .map_err(|error| ddl_err("42501", format!("permission denied: {}", error.resource())))
}

/// `GRAPH LABEL '<node_id>' AS '<label>' [, '<label2>']`
/// `GRAPH UNLABEL '<node_id>' AS '<label>'`
pub async fn set_node_labels(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    database_id: DatabaseId,
    node_id: String,
    labels: Vec<String>,
    remove: bool,
    txn_ctx: &DmlTxnCtx<'_>,
) -> Result<Vec<DdlResult>, DdlError> {
    if node_id.is_empty() {
        return Err(ddl_err(
            "42601",
            "GRAPH LABEL/UNLABEL requires a quoted node id",
        ));
    }
    if labels.is_empty() {
        return Err(ddl_err("42601", "missing AS '<label>' [, '<label2>']"));
    }

    authorize_node_label_write(state, identity, database_id)?;

    let tenant_id = identity.tenant_id;
    let vshard_id = VShardId::from_key(node_id.as_bytes());

    let plan = if remove {
        PhysicalPlan::Graph(GraphOp::RemoveNodeLabels { node_id, labels })
    } else {
        PhysicalPlan::Graph(GraphOp::SetNodeLabels { node_id, labels })
    };

    let tag = if remove { "UNLABEL" } else { "LABEL" };
    // Inside a block the write stages with the transaction, so ROLLBACK drops it.
    if in_transaction_block(txn_ctx) {
        let affected =
            stage_edge_write_in_txn(state, tenant_id, database_id, vshard_id, plan, txn_ctx)
                .await?;
        return Ok(vec![DdlResult::Status {
            command: tag.to_string(),
            rows_affected: Some(affected),
        }]);
    }

    // Single-keyed on `node_id`, so single-home: route to `from_key(node_id)`.
    // The propose seam runs the write as a Calvin transaction, so every
    // replica writes the label version at the transaction's ordinal.
    let response =
        crate::control::server::sync::raft_dispatch::dispatch_trusted_internal_sync_response(
            state,
            tenant_id,
            database_id,
            vshard_id,
            plan,
            crate::event::EventSource::User,
        )
        .await
        .map_err(|e| DdlError::from_error(&e))?;
    response_verdict(&response)?;

    Ok(vec![DdlResult::Status {
        command: tag.to_string(),
        rows_affected: Some(response_affected(&response)?),
    }])
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use super::*;
    use crate::bridge::dispatch::Dispatcher;
    use crate::control::security::identity::{AuthMethod, DatabaseSet, Role};
    use crate::types::TenantId;
    use crate::wal::WalManager;

    fn test_state() -> (tempfile::TempDir, Arc<SharedState>) {
        let dir = tempfile::tempdir().expect("tempdir");
        let wal = Arc::new(
            WalManager::open_for_testing(&dir.path().join("edge-authz.wal")).expect("wal"),
        );
        let (dispatcher, _sides) = Dispatcher::new(1, 64);
        let state = SharedState::new(dispatcher, wal).expect("state");
        (dir, state)
    }

    fn identity_with_roles(roles: Vec<Role>, superuser: bool) -> AuthenticatedIdentity {
        if superuser {
            AuthenticatedIdentity::new_internal_service(
                1,
                "root",
                TenantId::new(1),
                roles,
                true,
                None,
                DatabaseSet::All,
            )
        } else {
            AuthenticatedIdentity::new_regular(
                10,
                "user",
                TenantId::new(1),
                AuthMethod::Trust,
                roles,
                None,
                DatabaseSet::Some(smallvec::smallvec![DatabaseId::DEFAULT]),
            )
        }
    }

    #[test]
    fn readonly_is_refused_and_writer_is_allowed_for_node_labels() {
        let (_dir, state) = test_state();
        let ro = identity_with_roles(vec![Role::ReadOnly], false);
        let err = authorize_node_label_write(&state, &ro, DatabaseId::DEFAULT)
            .expect_err("readonly must be refused");
        assert_eq!(err.sqlstate, "42501");

        let rw = identity_with_roles(vec![Role::ReadWrite], false);
        assert!(authorize_node_label_write(&state, &rw, DatabaseId::DEFAULT).is_ok());

        let su = identity_with_roles(Vec::new(), true);
        assert!(authorize_node_label_write(&state, &su, DatabaseId::DEFAULT).is_ok());
    }
}
