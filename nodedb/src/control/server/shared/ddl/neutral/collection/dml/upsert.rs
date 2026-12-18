// SPDX-License-Identifier: BUSL-1.1

//! UPSERT INTO dispatch for schemaless and KV collections.
//!
//! The result type is [`DdlError`] / [`DdlResult`].

use std::collections::HashMap;

use nodedb_types::DatabaseId;

use crate::control::security::identity::AuthenticatedIdentity;
use crate::control::server::shared::ddl::result::{DdlError, DdlResult};
use crate::control::server::shared::session::DmlTxnCtx;
use crate::control::state::SharedState;

use super::parse::ParsedInsert;
#[cfg(test)]
use super::parse::parse_write_statement;
use super::parse::{
    authorize_write_target, fields_to_upsert_sqls, parse_write_statement_with_encoding,
    plan_and_dispatch,
};
use crate::control::trigger::statement_txn::{fires_joined_body, in_block, with_statement_txn};
use crate::control::trigger::{DmlEvent, TriggerScope};

/// UPSERT INTO <collection> (col1, col2, ...) VALUES (val1, val2, ...), ...
///
/// Same parsing as INSERT but dispatches the `Upsert` plan variant:
/// if a document with the given ID exists, its fields are merged. Every row
/// rides one rebuilt statement, so the rows commit together.
pub async fn upsert_document(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    database_id: DatabaseId,
    sql: &str,
    txn_ctx: &DmlTxnCtx<'_>,
) -> Option<Result<Vec<DdlResult>, DdlError>> {
    let client_encoding = txn_ctx
        .sessions
        .get_parameter(txn_ctx.session_id, "client_encoding")
        .unwrap_or_else(|| "UTF8".to_owned());
    let parsed = match parse_write_statement_with_encoding(
        state,
        identity,
        database_id,
        sql,
        "UPSERT INTO ",
        &client_encoding,
    )? {
        Ok(p) => p,
        Err(e) => return Some(Err(e)),
    };

    if let Err(error) = authorize_write_target(state, identity, database_id, &parsed.coll_name) {
        return Some(Err(error));
    }

    // A write that fires a BEFORE, INSTEAD OF or SYNC AFTER body runs in its
    // statement's transaction together with the bodies. An UPSERT fires the
    // INSERT family before its probe and either family after it.
    let scope = TriggerScope {
        database_id,
        tenant_id: identity.tenant_id,
    };
    let implicit = !in_block(txn_ctx)
        && (parsed.has_heterogeneous_keys()
            || [DmlEvent::Insert, DmlEvent::Update]
                .into_iter()
                .any(|event| fires_joined_body(state, scope, &parsed.coll_name, event)));
    Some(
        with_statement_txn(
            state,
            identity,
            txn_ctx,
            implicit,
            async |ctx: &DmlTxnCtx<'_>| {
                upsert_parsed(state, identity, database_id, &parsed, ctx).await
            },
        )
        .await,
    )
}

/// Upsert every parsed row as one statement on the statement's transaction
/// `txn_ctx`.
///
/// The write takes the shared transaction route with its triggers: the route
/// reads the row the upsert finds, fires the INSERT or the UPDATE family's
/// INSTEAD OF and BEFORE bodies to match, checks the NEW row the BEFORE
/// bodies left against the CHECK constraints, and fires the matching SYNC
/// AFTER bodies once the write staged.
async fn upsert_parsed(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    database_id: DatabaseId,
    parsed: &ParsedInsert,
    txn_ctx: &DmlTxnCtx<'_>,
) -> Result<Vec<DdlResult>, DdlError> {
    let tenant_id = identity.tenant_id;
    let scope = TriggerScope {
        database_id,
        tenant_id,
    };
    let fires_row_body = [DmlEvent::Insert, DmlEvent::Update]
        .into_iter()
        .any(|event| fires_joined_body(state, scope, &parsed.coll_name, event));
    let rows: Vec<HashMap<String, nodedb_types::Value>> =
        parsed.rows.iter().map(|row| row.fields.clone()).collect();

    // Enforce CHECK constraints on every row. The route checks a write that
    // fires a row body, after its BEFORE bodies. Typeguards are enforced on
    // the Data Plane, on the body every write form stores.
    let catalog = state.credentials.catalog();
    if let Some(coll_def) = catalog
        .get_collection(database_id, tenant_id.as_u64(), &parsed.coll_name)
        .map_err(|e| DdlError::from_error_in_context("read collection metadata", &e))?
    {
        // Subquery CHECK constraints (Control Plane enforcement). Simple
        // CHECKs run on the Data Plane against the actual post-image.
        if !fires_row_body && coll_def.check_constraints.iter().any(|c| c.has_subquery) {
            for fields in &rows {
                crate::control::server::shared::check_constraint::enforce_check_constraints(
                    state,
                    identity,
                    database_id,
                    &coll_def.check_constraints,
                    fields,
                )
                .await?;
            }
        }

        // Validate enum-typed columns against the custom type registry.
        for fields in &rows {
            for (field_name, type_name) in &coll_def.fields {
                let Some(nodedb_types::Value::String(label)) = fields.get(field_name.as_str())
                else {
                    continue;
                };
                if let Err(msg) = state.custom_type_registry.validate_enum_label(
                    database_id.as_u64(),
                    tenant_id.as_u64(),
                    type_name,
                    label,
                ) {
                    return Err(ddl_err("22P02", msg));
                }
            }
        }
    }

    // Build SQL per run of matching keys and route through nodedb-sql →
    // EngineRules → sql_plan_convert. Multi-batch writes outside an open block
    // run in an implicit transaction so every batch commits or rolls back
    // together; multi-batch RETURNING is refused before any write runs.
    let mut statements = fields_to_upsert_sqls(&parsed.coll_name, &rows)
        .map_err(|error| DdlError::from_sql_error(error, tenant_id))?;
    if statements.len() > 1 && parsed.returning_clause.is_some() {
        return Err(ddl_err(
            "0A000",
            "UPSERT with RETURNING needs every object literal to name the same keys",
        ));
    }
    if let Some(ref columns) = parsed.returning_clause {
        for upsert_sql in &mut statements {
            upsert_sql.push_str(" RETURNING ");
            upsert_sql.push_str(columns);
        }
    }
    let mut returned_rows = Vec::new();
    for upsert_sql in &statements {
        returned_rows.extend(
            plan_and_dispatch(
                state,
                identity,
                tenant_id,
                database_id,
                upsert_sql,
                txn_ctx,
                // The route fires the write's row bodies for the family
                // the row it finds makes the upsert.
                true,
            )
            .await?,
        );
    }

    if !returned_rows.is_empty() {
        return Ok(returned_rows);
    }

    // An upsert without RETURNING writes every row it names: carry that
    // count rather than a bare tag.
    Ok(vec![DdlResult::Status {
        command: "UPSERT".to_string(),
        rows_affected: Some(rows.len() as u64),
    }])
}

/// Build a [`DdlError`] from an ANSI SQLSTATE code and a message.
fn ddl_err(sqlstate: &str, message: impl Into<String>) -> DdlError {
    DdlError::new(sqlstate, message)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn test_state() -> (tempfile::TempDir, std::sync::Arc<SharedState>) {
        let dir = tempfile::tempdir().expect("create test directory");
        let wal = std::sync::Arc::new(
            crate::wal::WalManager::open_for_testing(&dir.path().join("test.wal"))
                .expect("open WAL"),
        );
        let (dispatcher, _data_sides) = crate::bridge::dispatch::Dispatcher::new(1, 64);
        let state = SharedState::new(dispatcher, wal).expect("construct state");
        crate::bootstrap::state_wiring::install_gateway(&state).expect("install gateway");
        (dir, state)
    }

    fn test_identity() -> AuthenticatedIdentity {
        AuthenticatedIdentity::new_internal_service(
            1,
            "upsert-test",
            nodedb_types::TenantId::new(1),
            Vec::new(),
            true,
            None,
            AuthenticatedIdentity::default_database_set(true),
        )
    }

    #[tokio::test]
    async fn heterogeneous_upsert_with_returning_is_refused() {
        let (_dir, state) = test_state();
        let identity = test_identity();
        let sessions = crate::control::server::shared::session::SessionStore::new();
        let addr: std::net::SocketAddr = "127.0.0.1:5433".parse().expect("socket addr");
        sessions.ensure_session(addr);
        let txn_ctx = DmlTxnCtx {
            sessions: &sessions,
            session_id: addr.into(),
        };
        let err = super::upsert_document(
            &state,
            &identity,
            DatabaseId::DEFAULT,
            "UPSERT INTO t [{ id: 'a', x: 1 }, { id: 'b', y: 2 }] RETURNING id",
            &txn_ctx,
        )
        .await
        .expect("recognized as object-literal upsert")
        .expect_err("heterogeneous RETURNING must fail");
        assert_eq!(err.sqlstate, "0A000");
        assert!(err.message.contains("same keys"), "{}", err.message);
    }

    #[test]
    fn heterogeneous_upsert_splits_omitting_unmentioned_fields() {
        let (_dir, state) = test_state();
        let identity = test_identity();
        let parsed = super::parse_write_statement(
            &state,
            &identity,
            DatabaseId::DEFAULT,
            "UPSERT INTO t [{ id: 'a', x: 1 }, { id: 'b', y: 2 }]",
            "UPSERT INTO ",
        )
        .expect("recognized")
        .expect("parses");
        let rows: Vec<HashMap<String, nodedb_types::Value>> =
            parsed.rows.into_iter().map(|r| r.fields).collect();
        let sqls = super::fields_to_upsert_sqls("t", &rows).expect("renders");
        assert_eq!(sqls.len(), 2);
        assert!(
            !sqls[0].contains("\"y\"") && !sqls[0].contains("NULL"),
            "{}",
            sqls[0]
        );
        assert!(
            !sqls[1].contains("\"x\"") && !sqls[1].contains("NULL"),
            "{}",
            sqls[1]
        );

        struct SchemalessCatalog;
        impl nodedb_sql::SqlCatalog for SchemalessCatalog {
            fn get_collection(
                &self,
                _: DatabaseId,
                name: &str,
            ) -> Result<Option<nodedb_sql::types::CollectionInfo>, nodedb_sql::SqlCatalogError>
            {
                if name != "t" {
                    return Ok(None);
                }
                Ok(Some(nodedb_sql::types::CollectionInfo {
                    name: "t".into(),
                    engine: nodedb_sql::types::EngineType::DocumentSchemaless,
                    columns: Vec::new(),
                    primary_key: Some("id".into()),
                    has_auto_tier: false,
                    indexes: Vec::new(),
                    bitemporal: false,
                    primary: nodedb_types::PrimaryEngine::Document,
                    vector_primary: None,
                    partition_strategy: nodedb_types::PartitionStrategy::CollectionHomed,
                    open_schema: nodedb_sql::types::CollectionInfo::open_schema_for(
                        nodedb_sql::types::EngineType::DocumentSchemaless,
                    ),
                    text_indexes: None,
                    vector_indexes: None,
                }))
            }
        }

        let first_plans = nodedb_sql::plan_sql(&sqls[0], &SchemalessCatalog).expect("plans");
        let nodedb_sql::types::SqlPlan::Upsert(ref up) = first_plans[0] else {
            panic!("expected Upsert plan");
        };
        assert_eq!(
            up.rows[0],
            vec![
                (
                    "id".to_string(),
                    nodedb_sql::types::SqlValue::String("a".into())
                ),
                ("x".to_string(), nodedb_sql::types::SqlValue::Int(1)),
            ]
        );
    }

    #[test]
    fn upsert_sql_plans_mixed_case_keyword_and_space_collection_names() {
        struct QuotedCatalog;
        impl nodedb_sql::SqlCatalog for QuotedCatalog {
            fn get_collection(
                &self,
                _: DatabaseId,
                name: &str,
            ) -> Result<Option<nodedb_sql::types::CollectionInfo>, nodedb_sql::SqlCatalogError>
            {
                if !matches!(name, "MixedCase" | "select" | "my coll" | "a\"b") {
                    return Ok(None);
                }
                Ok(Some(nodedb_sql::types::CollectionInfo {
                    name: name.into(),
                    engine: nodedb_sql::types::EngineType::DocumentSchemaless,
                    columns: Vec::new(),
                    primary_key: Some("id".into()),
                    has_auto_tier: false,
                    indexes: Vec::new(),
                    bitemporal: false,
                    primary: nodedb_types::PrimaryEngine::Document,
                    vector_primary: None,
                    partition_strategy: nodedb_types::PartitionStrategy::CollectionHomed,
                    open_schema: nodedb_sql::types::CollectionInfo::open_schema_for(
                        nodedb_sql::types::EngineType::DocumentSchemaless,
                    ),
                    text_indexes: None,
                    vector_indexes: None,
                }))
            }
        }

        let (_dir, state) = test_state();
        let identity = test_identity();
        for (raw_token, expected_name) in [
            ("\"MixedCase\"", "MixedCase"),
            ("\"select\"", "select"),
            ("\"my coll\"", "my coll"),
        ] {
            let parsed = super::parse_write_statement(
                &state,
                &identity,
                DatabaseId::DEFAULT,
                &format!("UPSERT INTO {raw_token} {{ id: 'r1', val: 7 }}"),
                "UPSERT INTO ",
            )
            .expect("recognized")
            .expect("parses");
            assert_eq!(parsed.coll_name, expected_name);
            let rows: Vec<HashMap<String, nodedb_types::Value>> =
                parsed.rows.into_iter().map(|r| r.fields).collect();
            let sqls = super::fields_to_upsert_sqls(&parsed.coll_name, &rows).expect("renders");
            let plans = nodedb_sql::plan_sql(&sqls[0], &QuotedCatalog).expect("plans");
            let nodedb_sql::types::SqlPlan::Upsert(ref up) = plans[0] else {
                panic!("expected Upsert plan");
            };
            assert_eq!(up.collection, expected_name);
        }

        // A doubled quote inside a quoted name reaches the planner as one name,
        // which the planner refuses as an invalid identifier.
        let parsed = super::parse_write_statement(
            &state,
            &identity,
            DatabaseId::DEFAULT,
            "UPSERT INTO \"a\"\"b\" { id: 'r1', val: 7 }",
            "UPSERT INTO ",
        )
        .expect("recognized")
        .expect("parses");
        assert_eq!(parsed.coll_name, "a\"b");
        let rows: Vec<HashMap<String, nodedb_types::Value>> =
            parsed.rows.into_iter().map(|r| r.fields).collect();
        let sqls = super::fields_to_upsert_sqls(&parsed.coll_name, &rows).expect("renders");
        let refusal = nodedb_sql::plan_sql(&sqls[0], &QuotedCatalog).expect_err("refused");
        assert!(
            matches!(refusal, nodedb_sql::SqlError::InvalidIdentifier { ref name, .. } if name == "a\"b"),
            "{refusal:?}"
        );
    }
}
