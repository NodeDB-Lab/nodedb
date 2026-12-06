// SPDX-License-Identifier: BUSL-1.1

//! `DECLARE CURSOR` materialisation: plan a SELECT, dispatch it to the
//! Data Plane, and shape its rows as the plain SELECT shapes them.

use pgwire::error::{PgWireError, PgWireResult};

use crate::control::security::identity::AuthenticatedIdentity;
use crate::control::sequence::SessionSequenceAccess;
use crate::control::server::response_shape::types::ShapedRows;
use crate::control::server::shared::retry::{DrainWait, retry_on_schema_change};
use crate::control::server::shared::session::SessionId;
use crate::control::server::shared::statement_exec::{
    ReadStatement, StatementError, collect_read_rows,
};

use super::super::types::{error_to_pg, shape_error_to_pg};
use super::core::NodeDbPgHandler;
use super::routing::setup_error::StatementSetupError;

impl NodeDbPgHandler {
    /// Execute a SELECT query and return its whole result set for cursor
    /// storage. The rows carry the plain SELECT's columns and cells.
    pub(super) async fn execute_query_for_cursor(
        &self,
        session_id: SessionId,
        sql: &str,
        identity: &AuthenticatedIdentity,
    ) -> PgWireResult<ShapedRows> {
        let tenant_id = identity.tenant_id;
        let query_ctx =
            crate::control::planner::context::QueryContext::for_state_with_lease(&self.state);

        if let Some(mode) = self.sessions.get_parameter(session_id, "rounding_mode") {
            query_ctx.set_rounding_mode(&mode);
        }
        let client_encoding = self
            .sessions
            .get_parameter(session_id, "client_encoding")
            .unwrap_or_else(|| "UTF8".to_owned());
        query_ctx.set_client_encoding(&client_encoding);
        query_ctx.set_session_sequences(self.sessions.sequence_values(session_id));
        query_ctx.set_read_only_transaction(self.sessions.is_read_only_transaction(session_id));
        // A cursor declared inside a transaction block reads the block's
        // snapshot.
        let txn_snapshot = crate::control::server::shared::session::ensure_txn_snapshot(
            &self.sessions,
            session_id,
            &self.state,
        )
        .await
        .map_err(|e| error_to_pg(&e))?;
        query_ctx.set_txn_snapshot(txn_snapshot);
        query_ctx.set_txn_id(self.sessions.tx_id(session_id));

        let database_id = self
            .sessions
            .get_current_database(session_id)
            .unwrap_or(crate::types::DatabaseId::DEFAULT);

        // Cursor plans must resolve RLS variables in the selected database
        // context — `for_database` builds the identity-derived `AuthContext`
        // and stamps `database_id` through the single lockstep path, plus
        // runs scope-grant enrichment so a cursor's
        // `$auth.scope_status(...)` resolves like every other query path.
        let scope = crate::control::security::request_scope::RequestAuthScope::for_database(
            identity,
            self.state.auth_stores(),
            database_id,
        )
        .map_err(|e| error_to_pg(&e))?;

        // Borrowed so each retry attempt re-reads permission state without
        // moving the planning context out of the retried closure.
        let auth_ctx = scope.auth();
        let query_ctx = &query_ctx;

        // Planning records the descriptor versions and the lease that pins them
        // is acquired afterwards, so both run as ONE retried unit: a descriptor
        // drain starting in between is absorbed instead of failing the DECLARE.
        // Admission still follows the explicit authorization boundary, so a
        // rejected cursor declaration consumes no descriptor lease. The scope
        // remains live while every cursor-materialization task is dispatched.
        let (tasks, output_schema, _lease_scope) =
            retry_on_schema_change(DrainWait::of_statement(&self.state), move || async move {
                crate::control::security::auth_fence::admit_permission_view(&self.state, tenant_id)
                    .await
                    .map_err(StatementSetupError::from)?;
                let sec = crate::control::planner::context::PlanSecurityContext {
                    identity,
                    auth: auth_ctx,
                    rls_store: &self.state.rls,
                    redaction_store: &self.state.redaction,
                    permissions: &self.state.permissions,
                    roles: &self.state.roles,
                    permission_tree: crate::control::planner::context::PermissionTreeSource::Live(
                        &self.state.permission_cache,
                    ),
                };
                let (tasks, output_schema, versions, _) = query_ctx
                    .plan_sql_with_rls_and_versions(sql, tenant_id, database_id, &sec)
                    .await
                    .map_err(StatementSetupError::from)?;

                // Deliberate gate: proves the planned set is authorizable before the
                // descriptor lease is acquired. Dispatch below re-derives the
                // capability per task through the clone-check gate.
                let _preauthorized_tasks = self
                    .authorize_tasks(identity, &tasks)
                    .map_err(StatementSetupError::from)?;

                let lease_scope = self
                    .state
                    .acquire_plan_lease_scope(&versions)
                    .await
                    .map_err(StatementSetupError::from)?;
                Ok::<_, StatementSetupError>((tasks, output_schema, lease_scope))
            })
            .await
            .map_err(PgWireError::from)?;

        // The cursor's rows are the SELECT's result rows, so they shape
        // through the plain SELECT's shaper: projection, masks and
        // Control-Plane values all apply.
        let sequences = SessionSequenceAccess::for_session(
            &self.state,
            self.sessions.sequence_values(session_id),
            database_id,
            tenant_id,
        )
        .with_read_only(self.sessions.is_read_only_transaction(session_id));
        let read = ReadStatement {
            state: &self.state,
            identity,
            auth: auth_ctx,
            projection: Some(&output_schema),
            sequences: &sequences,
        };
        let collected = collect_read_rows(&read, tasks)
            .await
            .map_err(|error| match error {
                StatementError::Shape(error) => shape_error_to_pg(&error),
                other => error_to_pg(&other.into_error(tenant_id)),
            })?;
        for notice in collected.notices {
            self.sessions.push_notice(session_id, notice);
        }
        Ok(collected.rows)
    }
}
