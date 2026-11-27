// SPDX-License-Identifier: BUSL-1.1

//! `DECLARE CURSOR` materialisation: plan a SELECT, dispatch it to the
//! Data Plane, and collect JSON-encoded rows for cursor storage.

use pgwire::error::{PgWireError, PgWireResult};

use crate::control::security::identity::AuthenticatedIdentity;
use crate::control::server::shared::retry::{DrainWait, retry_on_schema_change};
use crate::control::server::shared::session::SessionId;
use crate::types::TraceId;

use super::core::NodeDbPgHandler;
use super::routing::setup_error::StatementSetupError;

impl NodeDbPgHandler {
    /// Execute a SELECT query and return results as JSON strings for cursor storage.
    pub(super) async fn execute_query_for_cursor(
        &self,
        session_id: SessionId,
        sql: &str,
        identity: &AuthenticatedIdentity,
    ) -> PgWireResult<Vec<String>> {
        let tenant_id = identity.tenant_id;
        let query_ctx =
            crate::control::planner::context::QueryContext::for_state_with_lease(&self.state);

        if let Some(mode) = self.sessions.get_parameter(session_id, "rounding_mode") {
            query_ctx.set_rounding_mode(&mode);
        }
        // A cursor declared inside a transaction block reads the block's
        // snapshot.
        let txn_snapshot = crate::control::server::shared::session::ensure_txn_snapshot(
            &self.sessions,
            session_id,
            &self.state,
        )
        .await
        .map_err(|e| crate::control::server::pgwire::types::error_map::error_to_pg(&e))?;
        query_ctx.set_txn_snapshot(txn_snapshot);

        let database_id = self
            .sessions
            .get_current_database(session_id)
            .unwrap_or(crate::types::DatabaseId::DEFAULT);

        // Cursor plans must resolve RLS variables in the selected database
        // context — `for_database` builds the identity-derived `AuthContext`
        // and stamps `database_id` through the single lockstep path, plus
        // (new here) runs scope-grant enrichment so a cursor's
        // `$auth.scope_status(...)` resolves like every other query path.
        let scope = crate::control::security::request_scope::RequestAuthScope::for_database(
            identity,
            self.state.auth_stores(),
            database_id,
        )
        .map_err(|e| crate::control::server::pgwire::types::error_map::error_to_pg(&e))?;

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
        let (tasks, _lease_scope) =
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
                let (tasks, _output_schema, versions, _) = query_ctx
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
                Ok::<_, StatementSetupError>((tasks, lease_scope))
            })
            .await
            .map_err(PgWireError::from)?;

        // The cursor's rows are a SELECT's result rows, so the same column
        // redaction applies. They never reach the response shaper, so the
        // mask applies here, once per payload, as `COPY ... TO` applies it.
        let redaction =
            crate::control::server::response_shape::redaction::QueryRedaction::for_plans(
                tenant_id,
                auth_ctx,
                tasks.iter().map(|task| (&task.plan, task.database_id)),
            );

        let mut rows = Vec::new();
        for task in tasks {
            let tenant_id = task.tenant_id;
            let row_context = crate::bridge::envelope::describe_row_context(&task.plan);
            let emitter = crate::control::security::audit::ArcAuditEmitter(std::sync::Arc::clone(
                &self.state.audit,
            ));
            let resp =
                crate::control::server::shared::clone_write::intercept_authorize_and_dispatch(
                    crate::control::server::shared::clone_write::InterceptAndAuthorizeParams {
                        state: &self.state,
                        task,
                        identity,
                        tenant_id,
                        permissions: &self.state.permissions,
                        roles: &self.state.roles,
                        emitter: &emitter,
                    },
                    TraceId::ZERO,
                )
                .await
                .map_err(|e| super::super::types::error_to_pg(&e))?;

            if !resp.payload.is_empty() {
                let json = crate::data::executor::response_codec::decode_row_payload_to_json(
                    &resp.payload,
                    row_context,
                )
                .map_err(|e| super::super::types::error_to_pg(&e))?;
                rows.extend(
                    cursor_rows(&json, row_context, &redaction, &self.state.redaction)
                        .map_err(|e| super::super::types::error_to_pg(&e))?,
                );
            }
        }
        Ok(rows)
    }
}

/// The cursor rows of `json`, one decoded payload, each as its own JSON
/// text. The statement's column redaction applies to every row.
///
/// A payload that holds an array of rows gives one cursor row per element,
/// so FETCH and MOVE count result rows. Any other payload is one row.
/// `context` is the row shape of the producing plan.
fn cursor_rows(
    json: &str,
    context: crate::data::executor::response_codec::RowContext,
    redaction: &crate::control::server::response_shape::redaction::QueryRedaction,
    store: &crate::control::security::redaction::RedactionStore,
) -> crate::Result<Vec<String>> {
    if json.is_empty() {
        return Ok(Vec::new());
    }
    let mut parsed: serde_json::Value =
        sonic_rs::from_str(json).map_err(|e| crate::Error::Codec {
            detail: format!("cursor rows do not decode: {e}"),
        })?;
    if redaction.has_any_rule(store) {
        crate::control::server::response_shape::redaction::redact_decoded_value(
            Some(redaction),
            store,
            context,
            &mut parsed,
        );
    }
    let rows = match parsed {
        serde_json::Value::Array(rows) => rows,
        row => vec![row],
    };
    rows.iter()
        .map(|row| {
            sonic_rs::to_string(row).map_err(|e| crate::Error::Serialization {
                format: "json".into(),
                detail: format!("cursor row: {e}"),
            })
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::control::security::redaction::{
        RedactionMode, RedactionPolicy, RedactionRule, RedactionStore,
    };
    use crate::control::server::response_shape::redaction::QueryRedaction;
    use crate::data::executor::response_codec::RowContext;
    use crate::types::TenantId;

    fn store_masking_ssn() -> RedactionStore {
        let store = RedactionStore::new();
        store.create_policy(RedactionPolicy {
            name: "users_support_ssn".to_string(),
            tenant_id: 1,
            collection: "users".to_string(),
            display_collection: "users".to_string(),
            for_role: "support".to_string(),
            rules: vec![RedactionRule {
                field: "ssn".to_string(),
                mode: RedactionMode::Mask("***".to_string()),
            }],
        });
        store
    }

    fn redaction(role: &str) -> QueryRedaction {
        QueryRedaction::new(
            TenantId::new(1),
            vec![role.to_string()],
            vec![(String::new(), "users".to_string())],
        )
    }

    #[test]
    fn cursor_rows_are_masked_for_the_policy_role() {
        let store = store_masking_ssn();
        let masked = cursor_rows(
            r#"[{"id":1,"ssn":"123-45-6789"}]"#,
            RowContext::Flat,
            &redaction("support"),
            &store,
        )
        .expect("redact");
        assert_eq!(masked.len(), 1, "{masked:?}");
        assert!(masked[0].contains("***"), "{masked:?}");
        assert!(!masked[0].contains("123-45-6789"), "{masked:?}");
    }

    #[test]
    fn cursor_rows_pass_unchanged_for_an_unruled_role() {
        let store = store_masking_ssn();
        let kept = cursor_rows(
            r#"[{"id":1,"ssn":"123-45-6789"}]"#,
            RowContext::Flat,
            &redaction("analyst"),
            &store,
        )
        .expect("redact");
        assert_eq!(kept, vec![r#"{"id":1,"ssn":"123-45-6789"}"#.to_string()]);
    }

    /// A payload of several rows gives one cursor row per result row.
    #[test]
    fn a_payload_of_rows_gives_one_cursor_row_each() {
        let store = store_masking_ssn();
        let rows = cursor_rows(
            r#"[{"id":1},{"id":2},{"id":3}]"#,
            RowContext::Flat,
            &redaction("analyst"),
            &store,
        )
        .expect("split");
        assert_eq!(rows, vec![r#"{"id":1}"#, r#"{"id":2}"#, r#"{"id":3}"#]);
    }
}
