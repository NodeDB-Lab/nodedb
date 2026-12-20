// SPDX-License-Identifier: BUSL-1.1

//! Procedural local variables (`DECLARE`, `:=`, `FOR` shadowing) and
//! AST-parsed `SELECT ... INTO [STRICT]` execution.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use sqlparser::ast::{Expr, Query, SetExpr, Statement, With};
use sqlparser::dialect::PostgreSqlDialect;
use sqlparser::keywords::Keyword;
use sqlparser::parser::Parser;
use sqlparser::tokenizer::{Token, TokenWithSpan, Tokenizer};

use crate::control::planner::procedural::ast::SqlExpr;
use crate::control::planner::procedural::executor::bindings::RowBindings;
use crate::control::planner::procedural::executor::eval;

use super::StatementExecutor;
use super::sql_literal_concat::fold_literal_string_concat;

/// Parsed `SELECT ... INTO [STRICT]` statement, extracted before variable
/// substitution so bound literal values cannot trigger `INTO` parsing.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct SelectIntoPlan {
    pub(super) plain_sql: String,
    pub(super) targets: Vec<String>,
    pub(super) strict: bool,
}

/// Restores a shadowed entry in `local_vars` when a `FOR` loop exits.
pub(super) struct ShadowedLocalGuard<'a> {
    local_vars: &'a Arc<Mutex<HashMap<String, nodedb_types::Value>>>,
    key: String,
    prior: Option<nodedb_types::Value>,
}

impl Drop for ShadowedLocalGuard<'_> {
    fn drop(&mut self) {
        let mut guard = self.local_vars.lock().unwrap_or_else(|p| p.into_inner());
        match self.prior.take() {
            Some(value) => {
                guard.insert(self.key.clone(), value);
            }
            None => {
                guard.remove(&self.key);
            }
        }
    }
}

impl<'a> StatementExecutor<'a> {
    /// Merge local variables over `bindings` so SQL substitution sees current
    /// values formatted via `Value::to_sql_literal()`.
    pub(super) fn effective_bindings(&self, bindings: &RowBindings) -> RowBindings {
        let snapshot: Vec<(String, String)> = {
            let guard = self.local_vars.lock().unwrap_or_else(|p| p.into_inner());
            if guard.is_empty() {
                return bindings.clone();
            }
            guard
                .iter()
                .map(|(name, value)| (name.clone(), value.to_sql_literal()))
                .collect()
        };
        bindings.with_variables(snapshot)
    }

    /// Save and remove `name` from `local_vars` until the guard drops.
    pub(super) fn shadow_local_var(&self, name: &str) -> ShadowedLocalGuard<'_> {
        let key = name.to_lowercase();
        let prior = {
            let mut guard = self.local_vars.lock().unwrap_or_else(|p| p.into_inner());
            guard.remove(&key)
        };
        ShadowedLocalGuard {
            local_vars: &self.local_vars,
            key,
            prior,
        }
    }

    /// Clear any loop-body write to `name` before the next loop iteration binds
    /// the next counter value.
    pub(super) fn clear_local_var(&self, name: &str) {
        let mut guard = self.local_vars.lock().unwrap_or_else(|p| p.into_inner());
        guard.remove(&name.to_lowercase());
    }

    pub(super) async fn execute_declare(
        &self,
        name: &str,
        _data_type: &str,
        default: Option<&SqlExpr>,
        bindings: &RowBindings,
    ) -> crate::Result<()> {
        let value = match default {
            Some(expr) => {
                let effective = self.effective_bindings(bindings);
                let bound = effective.substitute(&expr.sql);
                eval::evaluate_to_value(self.state, self.tenant_id, &bound).await?
            }
            None => nodedb_types::Value::Null,
        };
        let mut guard = self.local_vars.lock().unwrap_or_else(|p| p.into_inner());
        guard.insert(name.to_lowercase(), value);
        Ok(())
    }

    pub(super) async fn execute_local_assign(
        &self,
        target: &str,
        expr: &SqlExpr,
        bindings: &RowBindings,
    ) -> crate::Result<()> {
        let effective = self.effective_bindings(bindings);
        let bound_expr = effective.substitute(&expr.sql);
        let value = eval::evaluate_to_value(self.state, self.tenant_id, &bound_expr).await?;
        self.assign_target_value(&target.to_lowercase(), value);
        Ok(())
    }

    pub(super) async fn execute_select_into(
        &self,
        plan: &SelectIntoPlan,
        bindings: &RowBindings,
    ) -> crate::Result<()> {
        if self.identity.is_internal_service() || self.body.is_some() {
            super::body_statements::require_body_statement(&plan.plain_sql, self.tenant_id)?;
        }
        let effective = self.effective_bindings(bindings);
        let bound_sql = fold_literal_string_concat(&effective.substitute(&plan.plain_sql));
        if self.identity.is_internal_service() || self.body.is_some() {
            super::body_statements::require_body_statement(&bound_sql, self.tenant_id)?;
        }

        let (snapshot, read_txn) = {
            let mut txn = self.txn.lock().await;
            let open = self.open_txn(&mut txn).await?;
            let ctx = open.txn_ctx()?;
            let snap = ctx.txn_snapshot(self.state).await?;
            let tx_id = ctx.sessions.tx_id(ctx.session_id);
            (snap, tx_id)
        };

        let (_columns, rows) =
            crate::control::server::shared::ddl::neutral::materialized_view::execute_select_in_txn_ordered(
                self.state,
                &self.identity,
                self.database_id,
                &bound_sql,
                read_txn,
                snapshot,
            )
            .await
            .map_err(crate::Error::from)?;

        if rows.is_empty() {
            if plan.strict {
                return Err(select_into_strict_no_rows());
            }
            for target in &plan.targets {
                self.assign_target_value(target, nodedb_types::Value::Null);
            }
            return Ok(());
        }
        if plan.strict && rows.len() > 1 {
            return Err(select_into_strict_too_many_rows());
        }

        let first_row = &rows[0];
        if first_row.len() < plan.targets.len() {
            return Err(crate::Error::Ddl(Box::new(
                crate::control::server::shared::ddl::DdlError::new(
                    nodedb_types::error::sqlstate::SYNTAX_ERROR,
                    format!(
                        "SELECT INTO has {} target(s) but query returned {} column(s)",
                        plan.targets.len(),
                        first_row.len()
                    ),
                ),
            )));
        }
        for (target, value) in plan.targets.iter().zip(first_row.iter()) {
            self.assign_target_value(target, value.clone());
        }
        Ok(())
    }

    fn assign_target_value(&self, target: &str, value: nodedb_types::Value) {
        if let Some(field) = target.strip_prefix("new.") {
            let mut guard = self.new_mutations.lock().unwrap_or_else(|p| p.into_inner());
            guard.insert(field.to_string(), value);
            return;
        }
        {
            let mut guard = self.local_vars.lock().unwrap_or_else(|p| p.into_inner());
            guard.insert(target.to_string(), value.clone());
        }
        let mut out_guard = self.out_values.lock().unwrap_or_else(|p| p.into_inner());
        out_guard.insert(target.to_string(), value);
    }
}

/// Parse `sql` for a top-level `SELECT ... INTO [STRICT] <targets> ...`
/// statement, returning `Ok(None)` for statements without `SELECT INTO`.
pub(super) fn parse_select_into(sql: &str) -> crate::Result<Option<SelectIntoPlan>> {
    let dialect = PostgreSqlDialect {};
    let Ok(mut tokens) = Tokenizer::new(&dialect, sql).tokenize_with_location() else {
        return Ok(None);
    };
    if !starts_with_select_or_with(&tokens) {
        return Ok(None);
    }
    let strict = strip_top_level_into_strict(&mut tokens);

    let stmts = if strict {
        Parser::new(&dialect)
            .with_tokens_with_locations(tokens)
            .parse_statements()
            .map_err(|e| crate::Error::PlanError {
                detail: format!("invalid SELECT INTO STRICT statement: {e}"),
            })?
    } else {
        match nodedb_sql::parser::statement::parse_sql(sql) {
            Ok(stmts) => stmts,
            Err(_) => return Ok(None),
        }
    };

    if stmts.len() != 1 {
        let has_into = stmts
            .iter()
            .any(|stmt| matches!(stmt, Statement::Query(q) if query_has_select_into(q)));
        if has_into || strict {
            return Err(crate::Error::BadRequest {
                detail: "multi-statement SELECT INTO is not supported".into(),
            });
        }
        return Ok(None);
    }

    let Statement::Query(mut query) =
        stmts
            .into_iter()
            .next()
            .ok_or_else(|| crate::Error::Internal {
                detail: "missing parsed SELECT statement".into(),
            })?
    else {
        return Ok(None);
    };

    if query.with.as_ref().is_some_and(with_has_select_into) {
        return Err(crate::Error::BadRequest {
            detail: "SELECT INTO is not supported inside WITH CTEs".into(),
        });
    }

    let SetExpr::Select(select) = query.body.as_mut() else {
        if body_has_select_into(&query.body) || strict {
            return Err(crate::Error::BadRequest {
                detail: "SELECT INTO is only supported on top-level SELECT queries".into(),
            });
        }
        return Ok(None);
    };

    let Some(into) = select.into.take() else {
        if strict {
            return Err(crate::Error::PlanError {
                detail: "SELECT INTO STRICT must specify target variable(s)".into(),
            });
        }
        if body_has_select_into(&query.body) {
            return Err(crate::Error::BadRequest {
                detail: "SELECT INTO is not supported inside subqueries".into(),
            });
        }
        return Ok(None);
    };

    if into.temporary || into.unlogged || into.table {
        return Err(crate::Error::PlanError {
            detail: "SELECT INTO TABLE/TEMPORARY/UNLOGGED is not supported in procedural blocks"
                .into(),
        });
    }

    let mut targets = Vec::with_capacity(into.targets.len());
    for target in &into.targets {
        targets.push(extract_target_name(target)?);
    }
    if targets.is_empty() {
        return Err(crate::Error::PlanError {
            detail: "SELECT INTO must specify at least one target variable".into(),
        });
    }

    Ok(Some(SelectIntoPlan {
        plain_sql: query.to_string(),
        targets,
        strict,
    }))
}

fn is_trivia(token: &Token) -> bool {
    matches!(token, Token::Whitespace(_))
}

fn starts_with_select_or_with(tokens: &[TokenWithSpan]) -> bool {
    tokens
        .iter()
        .find(|t| !is_trivia(&t.token))
        .is_some_and(|t| match &t.token {
            Token::Word(w) if w.quote_style.is_none() => {
                matches!(w.keyword, Keyword::SELECT | Keyword::WITH)
            }
            _ => false,
        })
}

fn strip_top_level_into_strict(tokens: &mut Vec<TokenWithSpan>) -> bool {
    let mut depth = 0i32;
    let mut i = 0usize;
    while i < tokens.len() {
        match &tokens[i].token {
            Token::LParen | Token::LBracket | Token::LBrace => depth += 1,
            Token::RParen | Token::RBracket | Token::RBrace => depth = (depth - 1).max(0),
            Token::Word(w)
                if depth == 0 && w.quote_style.is_none() && w.keyword == Keyword::INTO =>
            {
                let mut next = i + 1;
                while next < tokens.len() && is_trivia(&tokens[next].token) {
                    next += 1;
                }
                if let Some(tok) = tokens.get(next)
                    && matches!(
                        &tok.token,
                        Token::Word(sw) if sw.quote_style.is_none() && sw.keyword == Keyword::STRICT
                    )
                {
                    tokens.remove(next);
                    return true;
                }
            }
            _ => {}
        }
        i += 1;
    }
    false
}

fn extract_target_name(expr: &Expr) -> crate::Result<String> {
    match expr {
        Expr::Identifier(ident) => Ok(ident.value.to_lowercase()),
        Expr::CompoundIdentifier(parts)
            if parts.len() == 2 && parts[0].value.eq_ignore_ascii_case("NEW") =>
        {
            Ok(format!("new.{}", parts[1].value.to_lowercase()))
        }
        other => Err(crate::Error::BadRequest {
            detail: format!("SELECT INTO target must be a variable name, got '{other}'"),
        }),
    }
}

fn query_has_select_into(query: &Query) -> bool {
    query.with.as_ref().is_some_and(with_has_select_into) || body_has_select_into(&query.body)
}

fn with_has_select_into(with: &With) -> bool {
    with.cte_tables
        .iter()
        .any(|cte| query_has_select_into(&cte.query))
}

fn body_has_select_into(body: &SetExpr) -> bool {
    match body {
        SetExpr::Select(s) => s.into.is_some(),
        SetExpr::Query(q) => query_has_select_into(q),
        SetExpr::SetOperation { left, right, .. } => {
            body_has_select_into(left) || body_has_select_into(right)
        }
        _ => false,
    }
}

fn select_into_strict_no_rows() -> crate::Error {
    let message = "SELECT INTO STRICT returned no rows";
    crate::Error::Ddl(Box::new(
        crate::control::server::shared::ddl::DdlError::from_public(
            "P0002",
            message,
            &nodedb_types::NodeDbError::from_wire(
                nodedb_types::error::ErrorCode::NOT_FOUND,
                message,
            ),
        ),
    ))
}

fn select_into_strict_too_many_rows() -> crate::Error {
    let message = "SELECT INTO STRICT returned more than one row";
    crate::Error::Ddl(Box::new(
        crate::control::server::shared::ddl::DdlError::from_public(
            "P0003",
            message,
            &nodedb_types::NodeDbError::from_wire(
                nodedb_types::error::ErrorCode::BAD_REQUEST,
                message,
            ),
        ),
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    use nodedb_types::{DatabaseId, Value};

    use crate::bridge::dispatch::{BridgeResponse, CoreChannelDataSide};
    use crate::bridge::envelope::{Response, Status, describe_row_context};
    use crate::control::cluster::test_one_node::{OneNodeCluster, boot_with_core};
    use crate::control::planner::procedural::parse_block;
    use crate::control::security::identity::AuthenticatedIdentity;
    use crate::control::server::shared::ddl::neutral::collection::create::handler::create_collection;
    use crate::control::server::shared::ddl::neutral::collection::create::request::CreateCollectionRequest;
    use crate::control::state::SharedState;
    use crate::data::executor::response_codec::RowContext;
    use crate::types::{Lsn, TenantId};

    #[test]
    fn parse_select_into_preserves_projection_order_and_strict() {
        let plan = parse_select_into("SELECT z, a INTO STRICT x, y FROM items WHERE id = 'k1'")
            .expect("valid parse")
            .expect("detected SELECT INTO");
        assert!(plan.strict);
        assert_eq!(plan.targets, vec!["x", "y"]);
        assert_eq!(plan.plain_sql, "SELECT z, a FROM items WHERE id = 'k1'");
    }

    #[test]
    fn parse_select_into_ignores_comments_and_quoted_strings() {
        let ignored = parse_select_into(
            "/* SELECT a INTO STRICT x */ SELECT 'INTO STRICT x' AS col FROM items WHERE note = 'SELECT q INTO r'",
        )
        .expect("parse succeeds");
        assert_eq!(ignored, None);

        let plan = parse_select_into(
            "/* c */ SELECT /* INTO STRICT fake */ z, 'INTO STRICT' INTO /* c2 */ x, y FROM items WHERE note = 'INTO x'",
        )
        .expect("parse succeeds")
        .expect("detected outer INTO");
        assert!(!plan.strict);
        assert_eq!(plan.targets, vec!["x", "y"]);
        assert!(plan.plain_sql.contains("'INTO STRICT'"));
        assert!(plan.plain_sql.contains("'INTO x'"));
    }

    #[test]
    fn parse_select_into_rejects_table_missing_target_and_union() {
        assert!(parse_select_into("SELECT a INTO TABLE tmp_tbl FROM items").is_err());
        assert!(parse_select_into("SELECT a INTO STRICT FROM items").is_err());
        assert!(parse_select_into("SELECT a INTO x FROM items UNION SELECT a FROM other").is_err());
    }

    #[derive(Clone, Default)]
    struct StubScanCore {
        rows: Arc<Mutex<Vec<serde_json::Value>>>,
    }

    impl StubScanCore {
        fn set_rows(&self, rows: Vec<serde_json::Value>) {
            *self.rows.lock().expect("rows lock") = rows;
        }

        fn spawn(
            &self,
            state: Arc<SharedState>,
            mut side: CoreChannelDataSide,
        ) -> tokio::task::JoinHandle<()> {
            let rows = Arc::clone(&self.rows);
            tokio::spawn(async move {
                loop {
                    while let Ok(req) = side.request_rx.try_pop() {
                        let req = req.inner;
                        let current = rows.lock().expect("rows lock").clone();
                        let payload = match describe_row_context(&req.plan) {
                            RowContext::ScanEnvelope => {
                                let wrapped: Vec<serde_json::Value> = current
                                    .into_iter()
                                    .enumerate()
                                    .map(|(i, data)| {
                                        let key = crate::engine::document::store::StorageKey::for_surrogate(
                                            nodedb_types::Surrogate::new((i + 1) as u32),
                                        );
                                        serde_json::json!({ "id": key.to_string(), "data": data })
                                    })
                                    .collect();
                                nodedb_types::json_to_msgpack(&serde_json::Value::Array(wrapped))
                                    .expect("msgpack scan")
                            }
                            RowContext::Flat => {
                                nodedb_types::json_to_msgpack(&serde_json::Value::Array(current))
                                    .expect("msgpack flat")
                            }
                        };
                        let resp = Response {
                            request_id: req.request_id,
                            status: Status::Ok,
                            attempt: 1,
                            partial: false,
                            payload: crate::bridge::envelope::Payload::from_vec(payload),
                            watermark_lsn: Lsn::ZERO,
                            error_code: None,
                            stage_vote: None,
                            read_vshards: crate::types::ReadShards::new(),
                            write_set: Vec::new(),
                        };
                        side.response_tx
                            .try_push(BridgeResponse { inner: resp })
                            .expect("push response");
                    }
                    state.poll_and_route_responses();
                    tokio::task::yield_now().await;
                }
            })
        }
    }

    fn test_identity() -> AuthenticatedIdentity {
        AuthenticatedIdentity::new_internal_service(
            1,
            "local_vars_test",
            TenantId::new(1),
            vec![],
            true,
            None,
            AuthenticatedIdentity::default_database_set(true),
        )
    }

    async fn setup_cluster(core: &StubScanCore) -> OneNodeCluster {
        let spawner = core.clone();
        let cluster = boot_with_core(|_| {}, move |s, side| spawner.spawn(s, side)).await;
        let columns = vec![
            ("id".to_string(), "TEXT PRIMARY KEY".to_string()),
            ("z".to_string(), "INT".to_string()),
            ("a".to_string(), "TEXT".to_string()),
            ("note".to_string(), "TEXT".to_string()),
        ];
        create_collection(
            &cluster.state,
            &test_identity(),
            &CreateCollectionRequest {
                name: "lv_items",
                engine: Some("document_strict"),
                columns: &columns,
                options: &[],
                flags: &[],
                balanced_raw: None,
                if_not_exists: false,
            },
            DatabaseId::DEFAULT,
        )
        .await
        .expect("create lv_items");
        cluster
    }

    #[tokio::test]
    async fn select_into_binds_projection_order_and_strict_cases() {
        let core = StubScanCore::default();
        let cluster = setup_cluster(&core).await;
        let exec = StatementExecutor::new(&cluster.state, test_identity(), TenantId::new(1), 0);

        // Multi-column projection order: z precedes a even though z > a alphabetically.
        core.set_rows(vec![
            serde_json::json!({ "id": "k1", "z": 42, "a": "alpha", "note": "ok" }),
        ]);
        let block = parse_block(
            "BEGIN \
               DECLARE v_z INT := 0; \
               DECLARE v_a TEXT; \
               DECLARE filter_text TEXT := 'INTO STRICT'; \
               SELECT z, a INTO STRICT v_z, v_a FROM lv_items WHERE note = filter_text; \
               out_z := v_z + 1; \
               out_a := v_a || '-ok'; \
             END",
        )
        .expect("parse block");
        exec.execute_block(&block, &RowBindings::empty())
            .await
            .expect("1-row STRICT succeeds");
        let outs = exec.take_out_values();
        assert_eq!(outs.get("out_z"), Some(&Value::Integer(43)));
        assert_eq!(outs.get("out_a"), Some(&Value::String("alpha-ok".into())));

        // 0 rows: STRICT errors, non-STRICT binds NULL.
        core.set_rows(vec![]);
        let strict_zero =
            parse_block("BEGIN DECLARE x INT := 7; SELECT z INTO STRICT x FROM lv_items; END")
                .expect("parse");
        let err = exec
            .execute_block(&strict_zero, &RowBindings::empty())
            .await
            .expect_err("0 rows STRICT must fail");
        assert!(err.to_string().contains("returned no rows"), "{err}");

        let non_strict_zero =
            parse_block("BEGIN DECLARE x INT := 7; SELECT z INTO x FROM lv_items; out_x := x; END")
                .expect("parse");
        exec.execute_block(&non_strict_zero, &RowBindings::empty())
            .await
            .expect("0 rows non-STRICT binds NULL");
        let outs = exec.take_out_values();
        assert_eq!(outs.get("out_x"), Some(&Value::Null));

        // >1 rows: STRICT errors, non-STRICT binds first row.
        core.set_rows(vec![
            serde_json::json!({ "id": "k1", "z": 10, "a": "first", "note": "n1" }),
            serde_json::json!({ "id": "k2", "z": 20, "a": "second", "note": "n2" }),
        ]);
        let err = exec
            .execute_block(&strict_zero, &RowBindings::empty())
            .await
            .expect_err(">1 rows STRICT must fail");
        assert!(err.to_string().contains("more than one row"), "{err}");

        let non_strict_multi =
            parse_block("BEGIN DECLARE x INT; SELECT z INTO x FROM lv_items; out_x := x; END")
                .expect("parse");
        exec.execute_block(&non_strict_multi, &RowBindings::empty())
            .await
            .expect(">1 rows non-STRICT takes first row");
        let outs = exec.take_out_values();
        assert_eq!(outs.get("out_x"), Some(&Value::Integer(10)));
    }

    #[tokio::test]
    async fn for_loop_shadows_and_restores_local_var_on_break_and_error() {
        let core = StubScanCore::default();
        let cluster = setup_cluster(&core).await;
        let exec = StatementExecutor::new(&cluster.state, test_identity(), TenantId::new(1), 0);

        let block_break = parse_block(
            "BEGIN \
               DECLARE i INT := 99; \
               DECLARE acc INT := 0; \
               FOR i IN 1..5 LOOP \
                 acc := acc + i; \
                 IF i = 2 THEN BREAK; END IF; \
               END LOOP; \
               after_i := i; \
               after_acc := acc; \
             END",
        )
        .expect("parse");
        exec.execute_block(&block_break, &RowBindings::empty())
            .await
            .expect("break loop succeeds");
        let outs = exec.take_out_values();
        assert_eq!(outs.get("after_i"), Some(&Value::Integer(99)));
        assert_eq!(outs.get("after_acc"), Some(&Value::Integer(3)));

        let exec_err = StatementExecutor::new(&cluster.state, test_identity(), TenantId::new(1), 0);
        let block_err = parse_block(
            "BEGIN \
               DECLARE i INT := 77; \
               FOR i IN 1..3 LOOP \
                 RAISE EXCEPTION 'boom'; \
               END LOOP; \
             EXCEPTION \
               WHEN OTHERS THEN \
                 recovered_i := i; \
             END",
        )
        .expect("parse");
        exec_err
            .execute_block(&block_err, &RowBindings::empty())
            .await
            .expect("exception handler recovers i");
        let outs = exec_err.take_out_values();
        assert_eq!(outs.get("recovered_i"), Some(&Value::Integer(77)));
    }
}
