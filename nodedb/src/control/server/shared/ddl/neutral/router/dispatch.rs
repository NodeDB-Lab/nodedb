// SPDX-License-Identifier: BUSL-1.1

//! DDL dispatch orchestrator.
//!
//! [`try_dispatch`] runs the string-recognized family clusters (in order,
//! return-on-first-match), then the typed parse gate, then the typed family
//! clusters; every other statement returns `None` so the transitional pgwire
//! delegation in `super::super::super::dispatch` handles it.

use nodedb_sql::ddl_ast::statement::{GraphStmt, NodedbStatement};

use crate::control::security::identity::AuthenticatedIdentity;
use crate::control::server::shared::session::DmlTxnCtx;
use crate::control::state::SharedState;
use crate::types::DatabaseId;

use super::super::super::result::{DdlError, DdlResult};
use super::super::bulk;
use super::super::collection;
use super::super::graph_ops;
use super::super::match_ops;
use super::super::query_functions;

use super::read_only::{read_only_ddl_error, stmt_write_command};
use super::route_tokens::RouteTokens;
use super::{
    string_admin, string_engine_ops, string_introspection, string_schema, string_streaming,
    string_versioning, sync_wait, typed_auth, typed_automation, typed_collection, typed_database,
    typed_misc, typed_policy, typed_streamview,
};

/// Try to handle `sql` with a migrated protocol-neutral DDL family handler.
///
/// Returns `Some(result)` when a migrated family owns the statement, `None`
/// otherwise (non-migrated family, parse error, or a sub-case that today falls
/// through to the SQL planner) so the caller can fall back to the transitional
/// pgwire delegation.
pub async fn try_dispatch(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    sql: &str,
    database_id: DatabaseId,
    txn_ctx: &DmlTxnCtx<'_>,
) -> Option<Result<Vec<DdlResult>, DdlError>> {
    // Trim so prefix-anchored arms (SELECT TOPK(, SELECT RANK(, …) still
    // match a statement that arrives with leading whitespace or a newline.
    let upper = sql.trim().to_uppercase();
    let read_only = txn_ctx
        .sessions
        .is_read_only_transaction(txn_ctx.session_id);

    if let Some(r) =
        string_admin::try_string(state, identity, sql, &upper, database_id, read_only).await
    {
        return Some(r);
    }
    if let Some(r) =
        string_schema::try_string(state, identity, sql, &upper, database_id, read_only).await
    {
        return Some(r);
    }
    if let Some(r) = string_streaming::try_string(
        state,
        identity,
        sql,
        &upper,
        database_id,
        txn_ctx,
        read_only,
    )
    .await
    {
        return Some(r);
    }
    if let Some(r) = string_versioning::try_string(
        state,
        identity,
        sql,
        &upper,
        database_id,
        txn_ctx,
        read_only,
    )
    .await
    {
        return Some(r);
    }
    if let Some(r) = string_engine_ops::try_string(
        state,
        identity,
        sql,
        &upper,
        database_id,
        txn_ctx,
        read_only,
    )
    .await
    {
        return Some(r);
    }
    if upper == "SHOW CONNECTIONS" {
        if !identity.is_superuser {
            return Some(Err(DdlError::new(
                "42501",
                "permission denied: superuser required",
            )));
        }
        let sessions = txn_ctx.sessions.connection_snapshot_with_state();
        let mut rows = Vec::with_capacity(sessions.len());
        for (connection_id, metadata, transaction_state) in sessions {
            let mut row = serde_json::Map::new();
            row.insert(
                "connection_id".to_owned(),
                serde_json::Value::String(connection_id.to_string()),
            );
            row.insert(
                "peer_address".to_owned(),
                serde_json::Value::String(metadata.peer_addr.to_string()),
            );
            row.insert(
                "local_address".to_owned(),
                serde_json::Value::String(metadata.local_addr.to_string()),
            );
            let state_str = match transaction_state {
                crate::control::server::shared::session::TransactionState::Idle => "idle",
                crate::control::server::shared::session::TransactionState::InBlock => {
                    "in_transaction"
                }
                crate::control::server::shared::session::TransactionState::Failed => "failed",
            };
            row.insert(
                "transaction_state".to_owned(),
                serde_json::Value::String(state_str.to_owned()),
            );
            rows.push(row);
        }
        return Some(Ok(vec![DdlResult::Rows(
            crate::control::server::response_shape::types::ShapedRows::text_rows(
                vec![
                    "connection_id".to_owned(),
                    "peer_address".to_owned(),
                    "local_address".to_owned(),
                    "transaction_state".to_owned(),
                ],
                rows,
            ),
        )]));
    }
    if let Some(r) =
        string_introspection::try_string(state, identity, sql, &upper, database_id, read_only).await
    {
        return Some(r);
    }

    // Parse errors surface as a typed `DdlError` here, with the SQLSTATE the
    // planner path gives the same `SqlError` (`UnsupportedConstraint` is
    // `0A000`, a parse error `42601`) and the parser's own `Display` text as
    // the message. This is the sole parse-error gate for the DDL router; the
    // GRAPH / MATCH / SHOW GRAPH STATS prefixed inputs reach their parse
    // error through this arm.
    //
    // Non-DDL statements (`None`) include the temporal / audit query functions:
    // `SELECT <FUNC>(...)` calls that never parse into a typed DDL AST. The
    // `None` branch recognizes them from the parsed SQL statement. A
    // non-match returns `None`, so the caller falls through to the SQL planner.
    let stmt = match nodedb_sql::ddl_ast::parse(sql) {
        Some(Ok(stmt)) => stmt,
        // The SQLSTATE the planner path renders for the same error, so a
        // parse refusal answers one class wherever it is raised.
        Some(Err(e)) => return Some(Err(DdlError::from_sql_error(e, identity.tenant_id))),
        None => {
            // Only a statement that can open with COPY, INSERT, or UPSERT is
            // tokenized for the routing checks below. A plain query skips the
            // tokenizer, whose cost grows with the statement's length.
            if may_lead_with_write_or_copy(&upper) {
                // Bulk import: a `COPY … FROM STDIN` whose relation is more than
                // one name, such as `COPY tenant_restore(1) FROM STDIN` on a
                // transport with no COPY stream. The file-path form parses into
                // `MiscStmt::CopyFromFile` and a one-name STDIN form into
                // `MiscStmt::CopyFromStdin`, both handled by the typed arms, so
                // neither reaches this arm.
                let tokens = RouteTokens::new(sql);
                if is_copy_from(&tokens) {
                    if read_only {
                        return Some(Err(read_only_ddl_error("COPY")));
                    }
                    let parts: Vec<&str> = sql.split_whitespace().collect();
                    return Some(bulk::copy_from(state, identity, &parts).await);
                }

                // INSERT INTO x { } — object literal syntax; intercept for
                // trigger/sequence handling. It runs after the typed-AST parse
                // gate, in the `None` branch.
                if is_object_literal_write(&tokens, "INSERT") {
                    if read_only {
                        return Some(Err(read_only_ddl_error("INSERT")));
                    }
                    if let Some(result) =
                        collection::insert_document(state, identity, database_id, sql, txn_ctx)
                            .await
                    {
                        return Some(
                            sync_wait::confirmed_unless_staged(state, database_id, txn_ctx, result)
                                .await,
                        );
                    }
                }

                // UPSERT INTO — same as INSERT but merges into existing document
                // if it exists. Handles both (cols) VALUES (vals) and { } object
                // literal forms.
                if is_upsert_values(&tokens) || is_object_literal_write(&tokens, "UPSERT") {
                    if read_only {
                        return Some(Err(read_only_ddl_error("UPSERT")));
                    }
                    if let Some(result) =
                        collection::upsert_document(state, identity, database_id, sql, txn_ctx)
                            .await
                    {
                        return Some(
                            sync_wait::confirmed_unless_staged(state, database_id, txn_ctx, result)
                                .await,
                        );
                    }
                }
            }

            return query_functions::try_dispatch(state, identity, database_id, sql).await;
        }
    };

    if read_only && let Some(command) = stmt_write_command(&stmt) {
        return Some(Err(read_only_ddl_error(command)));
    }

    // `MATCH` pattern queries parse into `GraphStmt::MatchQuery`, the body with
    // its `AS OF` clauses split off. The `match_ops` handler compiles the body
    // with the graph pattern compiler, so it is dispatched here from the typed
    // arm. It must precede the general graph dispatch below, which does not
    // own `MatchQuery`.
    if let NodedbStatement::Graph(GraphStmt::MatchQuery { body, temporal }) = &stmt {
        // A MATCH inside a transaction block reads the block's snapshot.
        let temporal = match crate::control::server::graph_dispatch::block_graph_temporal(
            state, txn_ctx, *temporal,
        )
        .await
        {
            Ok(temporal) => temporal,
            Err(e) => return Some(Err(DdlError::from_error(&e))),
        };
        // Read-your-own-writes: a MATCH inside an explicit transaction must
        // observe the session's staged edge writes/deletes, so resolve the
        // active `TxnId` (idle sessions → `None`, an autocommit read) and hand
        // it to the MATCH handler for the Data-Plane overlay merge — mirroring
        // the single-hop `GRAPH NEIGHBORS` path.
        let (txn_id, _) = txn_ctx.sessions.txn_identity(txn_ctx.session_id);
        let read = crate::control::server::graph_dispatch::GraphRead {
            txn_id,
            linearizable: txn_ctx.linearizable_reads(),
            // `match_query` pins the statement's own cut.
            scope: nodedb_physical::physical_plan::GraphReadScope::default(),
        };
        return Some(
            match_ops::match_query(state, identity, database_id, body, &temporal, read).await,
        );
    }

    // Graph-overlay statements (GRAPH INSERT/DELETE EDGE, GRAPH LABEL/UNLABEL,
    // GRAPH TRAVERSE/NEIGHBORS/PATH, GRAPH ALGO, GRAPH RAG FUSION, SHOW GRAPH
    // STATS) parse into typed `GraphStmt` variants. `dispatch_graph` returns `Some` for the
    // graph-overlay variants and `None` otherwise.
    if let NodedbStatement::Graph(graph) = &stmt {
        let writes = graph_stmt_writes(graph);
        // The graph-overlay handlers thread the session's transaction context
        // through `txn_ctx`: single-hop reads (Neighbors/Hop) resolve the
        // active `TxnId` for read-your-own-writes overlay merge, and edge
        // writes (`GRAPH DELETE EDGE`) stage into the per-transaction
        // `GraphTxnOverlay` through the neutral gate when `InBlock`.
        let result = graph_ops::dispatch_graph(state, identity, database_id, stmt, txn_ctx).await?;
        return Some(if writes {
            sync_wait::confirmed_unless_staged(state, database_id, txn_ctx, result).await
        } else {
            result
        });
    }

    if let Some(r) = typed_misc::try_typed(state, identity, sql, database_id, &stmt, txn_ctx).await
    {
        return Some(r);
    }
    if let Some(r) = typed_streamview::try_typed(state, identity, sql, database_id, &stmt).await {
        return Some(r);
    }
    if let Some(r) = typed_collection::try_typed(state, identity, sql, database_id, &stmt).await {
        return Some(r);
    }
    if let Some(r) = typed_policy::try_typed(state, identity, sql, database_id, &stmt).await {
        return Some(r);
    }
    if let Some(r) = typed_auth::try_typed(state, identity, sql, database_id, &stmt).await {
        return Some(r);
    }
    if let Some(r) = typed_automation::try_typed(state, identity, sql, database_id, &stmt).await {
        return Some(r);
    }
    if let Some(r) = typed_database::try_typed(state, identity, sql, database_id, &stmt).await {
        return Some(r);
    }

    None
}

/// Whether `sql` is a router-owned write or bulk copy outside
/// `ddl_ast::parse` (`COPY ... FROM`, object-literal `INSERT`/`UPSERT`,
/// `UPSERT ... VALUES`).
pub(super) fn is_router_write_or_copy(sql: &str, upper: &str) -> bool {
    if !may_lead_with_write_or_copy(upper) {
        return false;
    }
    let tokens = RouteTokens::new(sql);
    is_copy_from(&tokens)
        || is_object_literal_write(&tokens, "INSERT")
        || is_upsert_values(&tokens)
        || is_object_literal_write(&tokens, "UPSERT")
}

/// Whether a graph statement writes, and so waits for a sync mirror.
fn graph_stmt_writes(stmt: &GraphStmt) -> bool {
    match stmt {
        GraphStmt::GraphInsertEdge { .. }
        | GraphStmt::GraphDeleteEdge { .. }
        | GraphStmt::GraphSetLabels { .. } => true,
        GraphStmt::GraphTraverse { .. }
        | GraphStmt::GraphNeighbors { .. }
        | GraphStmt::GraphPath { .. }
        | GraphStmt::GraphAlgo { .. }
        | GraphStmt::MatchQuery { .. }
        | GraphStmt::GraphRagFusion { .. }
        | GraphStmt::ShowGraphStats { .. } => false,
    }
}

/// Whether a statement, upper-cased, can open with `COPY`, `INSERT`, or
/// `UPSERT` once comments are skipped. A leading comment answers `true`: the
/// routing tokens skip it, so the first word is not known without them.
fn may_lead_with_write_or_copy(upper: &str) -> bool {
    let head = upper.trim_start();
    if head.starts_with("--") || head.starts_with("/*") {
        return true;
    }
    let word_end = head
        .find(|c: char| !c.is_ascii_alphanumeric() && c != '_')
        .unwrap_or(head.len());
    matches!(&head[..word_end], "COPY" | "INSERT" | "UPSERT")
}

/// `COPY <collection> FROM ...`: the clause follows the collection name.
fn is_copy_from(tokens: &RouteTokens) -> bool {
    tokens.leads_with(&["COPY"]) && tokens.phrase_at(tokens.skip_name(1), &["FROM"])
}

/// `<verb> INTO <collection> { ... }` or `[{ ... }, ...]`, the object-literal
/// write form.
fn is_object_literal_write(tokens: &RouteTokens, verb: &str) -> bool {
    tokens.leads_with(&[verb, "INTO"])
        && (tokens.phrase_at(tokens.skip_name(2), &["{"])
            || tokens.phrase_at(tokens.skip_name(2), &["["]))
}

/// `UPSERT INTO <collection> [(columns)] VALUES (...)`.
fn is_upsert_values(tokens: &RouteTokens) -> bool {
    tokens.leads_with(&["UPSERT", "INTO"]) && tokens.has_word_from(tokens.skip_name(2), "VALUES")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_a_possible_write_or_copy_is_tokenized() {
        assert!(may_lead_with_write_or_copy("INSERT INTO T { ID: 1 }"));
        assert!(may_lead_with_write_or_copy(
            "  UPSERT INTO T (A) VALUES (1)"
        ));
        assert!(may_lead_with_write_or_copy("COPY T FROM STDIN"));
        assert!(may_lead_with_write_or_copy(
            "-- NOTE\nINSERT INTO T { ID: 1 }"
        ));
        assert!(may_lead_with_write_or_copy("/* NOTE */ COPY T FROM STDIN"));
        assert!(!may_lead_with_write_or_copy("SELECT * FROM T"));
        assert!(!may_lead_with_write_or_copy("INSERTED"));
        assert!(!may_lead_with_write_or_copy("COPYRIGHT"));
        assert!(!may_lead_with_write_or_copy(""));
    }

    #[test]
    fn copy_from_is_routed_on_the_clause_after_the_collection() {
        assert!(is_copy_from(&RouteTokens::new("COPY orders FROM STDIN")));
        assert!(!is_copy_from(&RouteTokens::new(
            "COPY (SELECT 'x FROM y') TO STDOUT"
        )));
    }

    #[test]
    fn object_literal_writes_are_routed_on_the_brace_after_the_collection() {
        let insert = RouteTokens::new("INSERT INTO docs { id: 'a' }");
        assert!(is_object_literal_write(&insert, "INSERT"));
        assert!(!is_object_literal_write(&insert, "UPSERT"));
        // A brace inside a literal is data.
        assert!(!is_object_literal_write(
            &RouteTokens::new("INSERT INTO docs (body) VALUES ('{ }')"),
            "INSERT"
        ));
        assert!(is_object_literal_write(
            &RouteTokens::new("upsert into docs {id: 'a'}"),
            "UPSERT"
        ));
        assert!(is_object_literal_write(
            &RouteTokens::new("INSERT INTO docs [{ id: 'a' }, { id: 'b' }]"),
            "INSERT"
        ));
        assert!(is_object_literal_write(
            &RouteTokens::new("UPSERT INTO docs [{ id: 'a' }, { id: 'b' }]"),
            "UPSERT"
        ));
    }

    #[test]
    fn upsert_values_is_routed_on_a_top_level_values_clause() {
        assert!(is_upsert_values(&RouteTokens::new(
            "UPSERT INTO docs (id, n) VALUES ('a', 1)"
        )));
        // `VALUES` inside a string literal is data.
        assert!(!is_upsert_values(&RouteTokens::new(
            "UPSERT INTO docs SELECT 'VALUES' AS id"
        )));
    }
}
