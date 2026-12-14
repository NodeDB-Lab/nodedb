// SPDX-License-Identifier: BUSL-1.1

//! INSERT INTO dispatch for schemaless, KV, and columnar collections.
//!
//! The result type is [`DdlError`] / [`DdlResult`].

use std::collections::HashMap;

use nodedb_types::DatabaseId;

use crate::control::security::identity::AuthenticatedIdentity;
use crate::control::server::shared::ddl::result::{DdlError, DdlResult};
use crate::control::server::shared::session::{DmlTxnCtx, PendingFieldInference};
use crate::control::state::SharedState;

use super::indexed_vector_fields::indexed_vector_fields;
use super::insert_row::prepare_insert_row;
use super::insert_vectors::{RowVectorCtx, insert_row_vectors};
#[cfg(test)]
use super::parse::parse_write_statement;
use super::parse::{ParsedInsert, extract_vector_fields};
use super::parse::{
    authorize_write_target, parse_write_statement_with_encoding, plan_and_dispatch,
    rows_to_insert_sqls,
};
use super::triggers::{
    fire_before_triggers, fire_instead_triggers, fire_sync_after_statement_triggers,
    fire_sync_after_triggers,
};
use crate::control::trigger::statement_txn::{fires_joined_body, in_block, with_statement_txn};
use crate::control::trigger::{DmlEvent, SyncFire, TriggerScope};

/// INSERT INTO <collection> { ... } or [{ ... }, { ... }]
pub async fn insert_document(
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
        "INSERT INTO ",
        &client_encoding,
    )? {
        Ok(p) => p,
        Err(e) => return Some(Err(e)),
    };

    if let Err(error) = authorize_write_target(state, identity, database_id, &parsed.coll_name) {
        return Some(Err(error));
    }

    // A heterogeneous object-literal write (which splits into several batches),
    // a write with a separate vector insert, or a write that fires a BEFORE, INSTEAD OF or SYNC AFTER body runs in
    // an implicit transaction so all batches and bodies commit or roll back
    // atomically.
    // A row with a vector the document write does not index takes a second
    // write, which must commit or roll back with the row.
    let needs_vector_write = match has_unindexed_vector(state, identity, database_id, &parsed) {
        Ok(found) => found,
        Err(error) => return Some(Err(error)),
    };
    let implicit = !in_block(txn_ctx)
        && (parsed.has_heterogeneous_keys()
            || needs_vector_write
            || fires_joined_body(
                state,
                TriggerScope {
                    database_id,
                    tenant_id: identity.tenant_id,
                },
                &parsed.coll_name,
                DmlEvent::Insert,
            ));
    Some(
        with_statement_txn(
            state,
            identity,
            txn_ctx,
            implicit,
            async |ctx: &DmlTxnCtx<'_>| {
                insert_parsed(state, identity, database_id, &parsed, ctx).await
            },
        )
        .await,
    )
}

/// Whether any row of `parsed` holds a vector field that needs its own
/// vector insert after the document write.
fn has_unindexed_vector(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    database_id: DatabaseId,
    parsed: &ParsedInsert,
) -> Result<bool, DdlError> {
    let indexed = indexed_vector_fields(
        state,
        database_id,
        identity.tenant_id.as_u64(),
        &parsed.coll_name,
        parsed.collection_type.as_ref(),
    )?;
    Ok(parsed.rows.iter().any(|row| {
        extract_vector_fields(&row.fields)
            .into_iter()
            .any(|(field, _)| !indexed.contains(&field))
    }))
}

/// One row the statement writes, after its pre-write work.
struct PreparedRow<'a> {
    doc_id: &'a str,
    fields: HashMap<String, nodedb_types::Value>,
}

/// Each row runs its INSTEAD OF and BEFORE bodies, sequence defaults, CHECK
/// constraints and enum labels in row order. Consecutive rows with matching
/// keys go out as one INSERT batch; heterogeneous batches outside a transaction
/// block run in an implicit transaction so every batch commits or rolls back
/// together. Each written row then fires its SYNC AFTER bodies and writes its
/// uncovered vectors.
async fn insert_parsed(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    database_id: DatabaseId,
    parsed: &ParsedInsert,
    txn_ctx: &DmlTxnCtx<'_>,
) -> Result<Vec<DdlResult>, DdlError> {
    let tenant_id = identity.tenant_id;
    let coll_name = parsed.coll_name.as_str();
    let fire = SyncFire {
        state,
        identity,
        scope: TriggerScope {
            database_id,
            tenant_id,
        },
        cascade_depth: 0,
        txn: txn_ctx,
    };

    // An INSTEAD OF body stands in for its row, which counts as processed.
    let mut replaced = 0u64;
    let mut prepared: Vec<PreparedRow<'_>> = Vec::with_capacity(parsed.rows.len());
    for row in &parsed.rows {
        if fire_instead_triggers(fire, coll_name, &row.fields).await? {
            replaced += 1;
            continue;
        }
        let fields = fire_before_triggers(fire, coll_name, &row.fields).await?;
        let fields = prepare_insert_row(state, identity, database_id, coll_name, fields).await?;
        prepared.push(PreparedRow {
            doc_id: &row.doc_id,
            fields,
        });
    }
    if prepared.is_empty() {
        if replaced > 0 {
            fire_sync_after_statement_triggers(fire, coll_name).await?;
        }
        return Ok(vec![insert_status(replaced)]);
    }

    // Build SQL per run of matching keys and route through nodedb-sql →
    // sql_plan_convert, so every engine-type decision stays in EngineRules.
    // The statement is REBUILT from the rows, so a single-batch `RETURNING`
    // list must be re-attached here; multi-batch RETURNING is refused up front
    // before any write runs.
    let rows: Vec<HashMap<String, nodedb_types::Value>> =
        prepared.iter().map(|row| row.fields.clone()).collect();
    let mut statements = rows_to_insert_sqls(coll_name, &rows)
        .map_err(|error| DdlError::from_sql_error(error, tenant_id))?;
    if statements.len() > 1 && parsed.returning_clause.is_some() {
        return Err(DdlError::new(
            "0A000",
            "INSERT with RETURNING needs every object literal to name the same keys",
        ));
    }
    if let Some(ref columns) = parsed.returning_clause {
        for insert_sql in &mut statements {
            insert_sql.push_str(" RETURNING ");
            insert_sql.push_str(columns);
        }
    }

    let inferred_fields = parsed
        .collection_type
        .as_ref()
        .is_none_or(|ct| ct.is_schemaless())
        .then(|| inferred_field_types(&rows));
    let indexed = indexed_vector_fields(
        state,
        database_id,
        tenant_id.as_u64(),
        coll_name,
        parsed.collection_type.as_ref(),
    )?;
    let mut returned_rows = Vec::new();
    for insert_sql in &statements {
        returned_rows.extend(
            plan_and_dispatch(
                state,
                identity,
                tenant_id,
                database_id,
                insert_sql,
                txn_ctx,
                // The statement fires its INSTEAD OF, BEFORE and SYNC
                // AFTER bodies around this write itself.
                false,
            )
            .await?,
        );
    }

    // Track field names in catalog for schemaless collections. Learned
    // fields are part of the replicated descriptor, so they go out
    // through the metadata path with a stamped version; inside a
    // transaction the merge is deferred to COMMIT.
    if let Some(ref fields) = inferred_fields {
        let pending = PendingFieldInference {
            database_id,
            tenant_id: tenant_id.as_u64(),
            collection: parsed.coll_name.clone(),
            fields: fields.clone(),
        };
        if let Some(pending) = txn_ctx
            .sessions
            .defer_field_inference(txn_ctx.session_id, pending)
        {
            crate::control::catalog_entry::merge_collection_fields_replicated(
                state,
                pending.database_id,
                pending.tenant_id,
                &pending.collection,
                None,
                &pending.fields,
            )
            .await
            .map_err(|e| DdlError::from_error_in_context("record inferred schema fields", &e))?;
        }
    }

    let batch_fire = SyncFire {
        state,
        identity,
        scope: TriggerScope {
            database_id,
            tenant_id,
        },
        cascade_depth: 0,
        txn: txn_ctx,
    };
    let vectors = RowVectorCtx {
        state,
        identity,
        database_id,
        coll_name,
        indexed: &indexed,
        txn_ctx,
    };
    for row in &prepared {
        fire_sync_after_triggers(batch_fire, coll_name, &row.fields).await?;
        insert_row_vectors(&vectors, row.doc_id, &row.fields).await?;
    }
    fire_sync_after_statement_triggers(batch_fire, coll_name).await?;

    if !returned_rows.is_empty() {
        return Ok(returned_rows);
    }
    // A plain INSERT writes every row it names or fails the statement. The
    // Postgres `INSERT <oid> <rows>` tag needs a real count, not a bare
    // `INSERT` (which real `psql` cannot parse).
    Ok(vec![insert_status(replaced + prepared.len() as u64)])
}

fn insert_status(rows_affected: u64) -> DdlResult {
    DdlResult::Status {
        command: "INSERT".to_string(),
        rows_affected: Some(rows_affected),
    }
}

/// The `(field, "any")` pairs the written rows contribute to the
/// collection's inferred projection, one pair per field name. `id` is the
/// document key, never a projected column.
///
/// A schemaless field has no declared type. Each row holds its own value
/// kind, so the first row's kind types nothing: an inferred field is `any`,
/// the type an untyped `DEFINE FIELD` records. The planner reads `any` as no
/// plan-time type, and the Data Plane re-types no `any` field.
fn inferred_field_types(rows: &[HashMap<String, nodedb_types::Value>]) -> Vec<(String, String)> {
    let mut seen = std::collections::HashSet::new();
    let mut inferred = Vec::new();
    for fields in rows {
        for name in fields.keys() {
            if name.as_str() == "id" || !seen.insert(name.clone()) {
                continue;
            }
            inferred.push((
                name.clone(),
                nodedb_types::columnar::UNTYPED_DECLARED_TYPE.to_string(),
            ));
        }
    }
    inferred
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn extract_vector_fields_keeps_named_numeric_arrays() {
        let fields = std::collections::HashMap::from([
            (
                "embedding".to_string(),
                nodedb_types::Value::Array(vec![
                    nodedb_types::Value::Float(1.0),
                    nodedb_types::Value::Integer(2),
                    nodedb_types::Value::Decimal("3.5".parse().expect("decimal")),
                ]),
            ),
            (
                "tags".to_string(),
                nodedb_types::Value::Array(vec![nodedb_types::Value::String("rust".into())]),
            ),
        ]);

        let vectors = extract_vector_fields(&fields);

        assert_eq!(
            vectors,
            vec![("embedding".to_string(), vec![1.0, 2.0, 3.5])]
        );
    }

    #[test]
    fn inferred_fields_take_each_name_once_across_rows() {
        let first = std::collections::HashMap::from([
            ("id".to_string(), nodedb_types::Value::String("a".into())),
            ("n".to_string(), nodedb_types::Value::Integer(1)),
        ]);
        let second = std::collections::HashMap::from([
            ("n".to_string(), nodedb_types::Value::Integer(2)),
            ("tag".to_string(), nodedb_types::Value::String("x".into())),
        ]);
        let mut inferred = inferred_field_types(&[first, second]);
        inferred.sort();
        assert_eq!(
            inferred,
            vec![
                ("n".to_string(), "any".to_string()),
                ("tag".to_string(), "any".to_string()),
            ]
        );
    }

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
            "insert-test",
            nodedb_types::TenantId::new(1),
            Vec::new(),
            true,
            None,
            AuthenticatedIdentity::default_database_set(true),
        )
    }

    #[tokio::test]
    async fn heterogeneous_insert_with_returning_is_refused() {
        let (_dir, state) = test_state();
        let identity = test_identity();
        let sessions = crate::control::server::shared::session::SessionStore::new();
        let addr: std::net::SocketAddr = "127.0.0.1:5432".parse().expect("socket addr");
        sessions.ensure_session(addr);
        let txn_ctx = DmlTxnCtx {
            sessions: &sessions,
            session_id: addr.into(),
        };
        let err = super::insert_document(
            &state,
            &identity,
            DatabaseId::DEFAULT,
            "INSERT INTO t [{ id: 'a', n: 1 }, { id: 'b' }] RETURNING id",
            &txn_ctx,
        )
        .await
        .expect("recognized as object-literal insert")
        .expect_err("heterogeneous RETURNING must fail");
        assert_eq!(err.sqlstate, "0A000");
        assert!(err.message.contains("same keys"), "{}", err.message);
    }

    struct DefaultCatalog;

    impl nodedb_sql::SqlCatalog for DefaultCatalog {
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
                engine: nodedb_sql::types::EngineType::DocumentStrict,
                columns: vec![
                    nodedb_sql::types::ColumnInfo {
                        name: "id".into(),
                        data_type: nodedb_sql::types::SqlDataType::String,
                        nullable: false,
                        is_primary_key: true,
                        default: None,
                        raw_type: None,
                        int_width: None,
                        float_width: None,
                    },
                    nodedb_sql::types::ColumnInfo {
                        name: "tag".into(),
                        data_type: nodedb_sql::types::SqlDataType::String,
                        nullable: true,
                        is_primary_key: false,
                        default: Some("'pending'".into()),
                        raw_type: None,
                        int_width: None,
                        float_width: None,
                    },
                ],
                primary_key: Some("id".into()),
                has_auto_tier: false,
                indexes: Vec::new(),
                bitemporal: false,
                primary: nodedb_types::PrimaryEngine::Document,
                vector_primary: None,
                partition_strategy: nodedb_types::PartitionStrategy::CollectionHomed,
                open_schema: nodedb_sql::types::CollectionInfo::open_schema_for(
                    nodedb_sql::types::EngineType::DocumentStrict,
                ),
                text_indexes: None,
                vector_indexes: None,
            }))
        }
    }

    #[test]
    fn heterogeneous_insert_batches_preserve_omitted_defaults_when_planned() {
        let (_dir, state) = test_state();
        let identity = test_identity();
        let parsed = super::parse_write_statement(
            &state,
            &identity,
            DatabaseId::DEFAULT,
            "INSERT INTO t [{ id: 'a', tag: 'custom' }, { id: 'b' }]",
            "INSERT INTO ",
        )
        .expect("recognized")
        .expect("parses");
        let rows: Vec<HashMap<String, nodedb_types::Value>> =
            parsed.rows.into_iter().map(|r| r.fields).collect();
        let sqls = super::rows_to_insert_sqls("t", &rows).expect("renders");
        assert_eq!(sqls.len(), 2);

        let second_plans = nodedb_sql::plan_sql(&sqls[1], &DefaultCatalog).expect("plans");
        let nodedb_sql::types::SqlPlan::Insert(ref ins) = second_plans[0] else {
            panic!("expected Insert plan");
        };
        assert_eq!(
            ins.rows[0],
            vec![
                (
                    "id".to_string(),
                    nodedb_sql::types::SqlValue::String("b".into())
                ),
                (
                    "tag".to_string(),
                    nodedb_sql::types::SqlValue::String("pending".into())
                ),
            ]
        );
    }

    #[test]
    fn write_sql_plans_mixed_case_keyword_and_space_collection_names() {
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
                &format!("INSERT INTO {raw_token} {{ id: 'r1', val: 7 }}"),
                "INSERT INTO ",
            )
            .expect("recognized")
            .expect("parses");
            assert_eq!(parsed.coll_name, expected_name);
            let rows: Vec<HashMap<String, nodedb_types::Value>> =
                parsed.rows.into_iter().map(|r| r.fields).collect();
            let sqls = super::rows_to_insert_sqls(&parsed.coll_name, &rows).expect("renders");
            let plans = nodedb_sql::plan_sql(&sqls[0], &QuotedCatalog).expect("plans");
            let nodedb_sql::types::SqlPlan::Insert(ref ins) = plans[0] else {
                panic!("expected Insert plan");
            };
            assert_eq!(ins.collection, expected_name);
        }

        // A doubled quote inside a quoted name reaches the planner as one name,
        // which the planner refuses as an invalid identifier.
        let parsed = super::parse_write_statement(
            &state,
            &identity,
            DatabaseId::DEFAULT,
            "INSERT INTO \"a\"\"b\" { id: 'r1', val: 7 }",
            "INSERT INTO ",
        )
        .expect("recognized")
        .expect("parses");
        assert_eq!(parsed.coll_name, "a\"b");
        let rows: Vec<HashMap<String, nodedb_types::Value>> =
            parsed.rows.into_iter().map(|r| r.fields).collect();
        let sqls = super::rows_to_insert_sqls(&parsed.coll_name, &rows).expect("renders");
        let refusal = nodedb_sql::plan_sql(&sqls[0], &QuotedCatalog).expect_err("refused");
        assert!(
            matches!(refusal, nodedb_sql::SqlError::InvalidIdentifier { ref name, .. } if name == "a\"b"),
            "{refusal:?}"
        );
    }
}
