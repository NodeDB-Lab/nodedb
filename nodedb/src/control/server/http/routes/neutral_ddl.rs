// SPDX-License-Identifier: BUSL-1.1

//! Neutral DDL dispatch for stateless HTTP streaming and WebSocket RPC routes.
//!
//! Routes statements owned by `shared::ddl::dispatch` consistently with
//! `/v1/query`, leaving all other SQL for the route's query planner.

use crate::control::security::identity::AuthenticatedIdentity;
use crate::control::server::shared::ddl::DdlError;
use crate::control::server::shared::session::DetachedTxnScope;
use crate::control::state::SharedState;
use crate::types::DatabaseId;

use super::result_shape::ddl_results_to_json;

/// Execute `sql` through the neutral DDL router when the router owns it.
///
/// Returns `None` for non-router SQL so the caller proceeds to query planning.
/// Stateless routes carry no session, so execution takes the autocommit path.
pub(super) async fn try_neutral_ddl_rows(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    sql: &str,
    database_id: DatabaseId,
) -> Option<Result<Vec<serde_json::Value>, DdlError>> {
    let scope = DetachedTxnScope::new();
    let txn_ctx = scope.ctx();
    let result = crate::control::server::shared::ddl::dispatch(
        state,
        identity,
        sql.trim(),
        database_id,
        &txn_ctx,
    )
    .await?;
    Some(result.map(ddl_results_to_json))
}
