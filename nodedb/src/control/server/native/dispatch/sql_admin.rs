// SPDX-License-Identifier: BUSL-1.1

//! SET / SHOW / RESET (SQL form) and EXPLAIN handling for the native SQL
//! dispatch path.

use nodedb_sql::parser::preprocess::lex::find_ascii_case_insensitive;
use nodedb_types::protocol::NativeResponse;
use nodedb_types::strip_prefix_ascii_case_insensitive;
use nodedb_types::value::Value;

use super::{DispatchCtx, error_to_native};
use crate::control::server::native::sqlstate_code::sqlstate_error;

// ─── SET / SHOW / RESET (SQL form) ─────────────────────────────────

pub(super) fn handle_set_sql(ctx: &DispatchCtx<'_>, seq: u64, sql: &str) -> NativeResponse {
    if let Some((is_session, cmd)) =
        crate::control::server::shared::session::parse_transaction_cmd_sql(sql)
    {
        use crate::control::server::shared::session::TransactionCmd;
        return match cmd {
            TransactionCmd::SetReadOnly => {
                ctx.sessions
                    .apply_transaction_read_only(ctx.peer_addr, is_session, true);
                NativeResponse::status_row(seq, "SET")
            }
            TransactionCmd::SetReadWrite => {
                ctx.sessions
                    .apply_transaction_read_only(ctx.peer_addr, is_session, false);
                NativeResponse::status_row(seq, "SET")
            }
            TransactionCmd::AcceptIsolation => NativeResponse::status_row(seq, "SET"),
            TransactionCmd::RejectIsolation(msg) => sqlstate_error(
                seq,
                nodedb_types::error::sqlstate::FEATURE_NOT_SUPPORTED,
                msg,
            ),
        };
    }

    let after_set = sql[4..].trim();
    let after_set = strip_ascii_keyword(after_set, "SESSION")
        .or_else(|| strip_ascii_keyword(after_set, "LOCAL"))
        .map(str::trim_start)
        .unwrap_or(after_set);

    let (key, value) = if let Some(eq_pos) = after_set.find('=') {
        (
            after_set[..eq_pos].trim().to_lowercase(),
            after_set[eq_pos + 1..]
                .trim()
                .trim_matches('\'')
                .to_string(),
        )
    } else if let Some(to_pos) = find_ascii_case_insensitive(after_set, " TO ") {
        (
            after_set[..to_pos].trim().to_lowercase(),
            after_set[to_pos + 4..]
                .trim()
                .trim_matches('\'')
                .to_string(),
        )
    } else {
        return sqlstate_error(seq, "42601", "invalid SET syntax");
    };

    // The SQL form and the opcode form share one contract, so a statement
    // refused as `SET x = 'junk'` is refused as the `Set` opcode too.
    super::handle_set(ctx, seq, &key, &value)
}

pub(crate) fn is_session_show(upper: &str) -> bool {
    !upper.starts_with("SHOW USERS")
        && !upper.starts_with("SHOW TENANTS")
        && !upper.starts_with("SHOW TENANT ")
        && !upper.starts_with("SHOW SESSION")
        && !upper.starts_with("SHOW CLUSTER")
        && !upper.starts_with("SHOW RAFT")
        && !upper.starts_with("SHOW MIGRATIONS")
        && !upper.starts_with("SHOW PEER")
        && !upper.starts_with("SHOW NODES")
        && !upper.starts_with("SHOW NODE ")
        && !upper.starts_with("SHOW RANGES")
        && !upper.starts_with("SHOW ROUTING")
        && !upper.starts_with("SHOW SCHEMA VERSION")
        && !upper.starts_with("SHOW COLLECTIONS")
        && !upper.starts_with("SHOW AUDIT")
        && !upper.starts_with("SHOW PERMISSIONS")
        && !upper.starts_with("SHOW GRANTS")
        && upper != "SHOW CONNECTIONS"
        && !upper.starts_with("SHOW INDEXES")
}

pub(super) fn handle_show_sql(ctx: &DispatchCtx<'_>, seq: u64, sql: &str) -> NativeResponse {
    let param = sql[5..].trim().to_lowercase();
    if param == "all" {
        return super::show_all(ctx, seq);
    }
    super::handle_show(ctx, seq, &param)
}

// ─── Explain ───────────────────────────────────────────────────────

pub(super) fn is_explain_plan(sql_trimmed: &str) -> bool {
    let Some(after) = strip_ascii_keyword(sql_trimmed, "EXPLAIN") else {
        return false;
    };
    let after = after.trim_start();
    strip_ascii_keyword(after, "TIERS").is_none()
        && strip_ascii_keyword(after, "PERMISSION").is_none()
        && strip_ascii_keyword(after, "SCOPE").is_none()
}

fn strip_ascii_keyword<'a>(text: &'a str, keyword: &str) -> Option<&'a str> {
    strip_prefix_ascii_case_insensitive(text, keyword)
        .filter(|rest| rest.starts_with(|c: char| c.is_ascii_whitespace()))
}

fn extract_explain_inner_sql(sql: &str) -> Option<&str> {
    let after_explain = strip_ascii_keyword(sql.trim_start(), "EXPLAIN")?.trim_start();
    let inner = strip_ascii_keyword(after_explain, "ANALYZE")
        .unwrap_or(after_explain)
        .trim();
    (!inner.is_empty()).then_some(inner)
}

pub(super) async fn handle_explain(ctx: &DispatchCtx<'_>, seq: u64, sql: &str) -> NativeResponse {
    let Some(inner_sql) = extract_explain_inner_sql(sql) else {
        return sqlstate_error(seq, "42601", "syntax error in EXPLAIN");
    };
    let inner_upper = inner_sql.to_uppercase();

    if inner_upper.starts_with("CREATE ")
        || inner_upper.starts_with("DROP ")
        || inner_upper.starts_with("ALTER ")
        || inner_upper.starts_with("SHOW ")
        || inner_upper.starts_with("SEARCH ")
    {
        return NativeResponse {
            seq,
            status: nodedb_types::protocol::ResponseStatus::Ok,
            columns: Some(vec!["plan".into()]),
            rows: Some(vec![vec![Value::String(format!("DDL: {inner_sql}"))]]),
            rows_affected: None,
            command: None,
            watermark_lsn: 0,
            error: None,
            auth: None,
            warnings: Vec::new(),
            version: None,
        };
    }

    if let Err(e) =
        crate::control::security::auth_fence::admit_permission_view(ctx.state, ctx.tenant_id())
            .await
    {
        return error_to_native(seq, &e);
    }
    let sec = crate::control::planner::context::PlanSecurityContext {
        identity: ctx.identity,
        auth: ctx.auth_context(),
        rls_store: &ctx.state.rls,
        redaction_store: &ctx.state.redaction,
        permissions: &ctx.state.permissions,
        roles: &ctx.state.roles,
        permission_tree: crate::control::planner::context::PermissionTreeSource::Live(
            &ctx.state.permission_cache,
        ),
    };
    let database_id = ctx.database_id();
    // EXPLAIN plans with the session's planning overrides, as a planned
    // statement does, so it describes the plan the statement runs.
    crate::control::server::shared::planning_overrides::apply_planning_session_overrides(
        ctx.query_ctx,
        ctx.sessions,
        ctx.state,
        ctx.peer_addr,
        ctx.tenant_id(),
    );
    match ctx
        .query_ctx
        .plan_sql_with_rls_metadata(crate::control::planner::context::PlanSqlWithRlsParams {
            sql: inner_sql,
            tenant_id: ctx.tenant_id(),
            database_id,
            sec: &sec,
        })
        .await
    {
        Ok((tasks, _output_schema)) => {
            // EXPLAIN is metadata-only. Authorize the original plan to protect
            // metadata, but never materialize implicit edges while describing it.
            let emitter = crate::control::security::audit::ArcAuditEmitter(std::sync::Arc::clone(
                &ctx.state.audit,
            ));
            if let Err(error) = crate::control::server::shared::authorization::authorize_task_set(
                ctx.identity,
                &tasks,
                &ctx.state.permissions,
                &ctx.state.roles,
                &emitter,
            ) {
                return error_to_native(seq, &crate::Error::from(error));
            }
            let plan_text = tasks
                .iter()
                // A computed entry's internal row key shows as its alias.
                .map(|t| {
                    crate::control::planner::computed_row_key::decode_debug_text(&format!(
                        "{:?}",
                        t.plan
                    ))
                })
                .collect::<Vec<_>>()
                .join("\n");
            NativeResponse {
                seq,
                status: nodedb_types::protocol::ResponseStatus::Ok,
                columns: Some(vec!["plan".into()]),
                rows: Some(vec![vec![Value::String(plan_text)]]),
                rows_affected: None,
                command: None,
                watermark_lsn: 0,
                error: None,
                auth: None,
                warnings: Vec::new(),
                version: None,
            }
        }
        Err(e) => error_to_native(seq, &e),
    }
}

#[cfg(test)]
mod tests {
    use super::{extract_explain_inner_sql, is_explain_plan};

    #[test]
    fn extract_explain_inner_sql_handles_case_and_analyze() {
        assert_eq!(
            extract_explain_inner_sql("EXPLAIN SELECT * FROM t"),
            Some("SELECT * FROM t")
        );
        assert_eq!(
            extract_explain_inner_sql("explain SELECT * FROM t"),
            Some("SELECT * FROM t")
        );
        assert_eq!(
            extract_explain_inner_sql("ExPlAiN\t  select 1"),
            Some("select 1")
        );
        assert_eq!(
            extract_explain_inner_sql("explain analyze SELECT 1"),
            Some("SELECT 1")
        );
        assert_eq!(
            extract_explain_inner_sql("EXPLAIN ANALYZE\nSELECT 1"),
            Some("SELECT 1")
        );
        assert_eq!(
            extract_explain_inner_sql("explain analyze_col"),
            Some("analyze_col")
        );
        assert_eq!(extract_explain_inner_sql("EXPLAIN "), None);
        assert_eq!(extract_explain_inner_sql("EXPLAIN ANALYZE "), None);
        assert_eq!(extract_explain_inner_sql("EXPLAINED SELECT 1"), None);
        assert_eq!(extract_explain_inner_sql("SELECT 1"), None);
    }

    #[test]
    fn is_explain_plan_excludes_ddl_explain_variants() {
        assert!(is_explain_plan("explain SELECT 1"));
        assert!(is_explain_plan("EXPLAIN analyze SELECT 1"));
        assert!(!is_explain_plan("EXPLAIN TIERS ON coll"));
        assert!(!is_explain_plan(
            "explain permission READ ON coll FOR AUTH USER 'u'"
        ));
        assert!(!is_explain_plan("explain scope FOR AUTH USER 'u'"));
        assert!(!is_explain_plan("EXPLAINED SELECT 1"));
    }
}
