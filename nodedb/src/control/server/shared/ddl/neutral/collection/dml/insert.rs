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
#[path = "insert_tests.rs"]
mod tests;
