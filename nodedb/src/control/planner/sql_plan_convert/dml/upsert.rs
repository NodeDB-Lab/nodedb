// SPDX-License-Identifier: BUSL-1.1

//! `UPSERT` / `INSERT ... ON CONFLICT DO UPDATE` lowering.
//!
//! Split from `insert.rs`, which lowers plain `INSERT`. The two share the row
//! identity helper there (`resolve_doc_identity_with_declared`) so a row's
//! surrogate is derived identically whichever statement wrote it.

use nodedb_sql::types::{SqlExpr, SqlValue, ValidInterval, ValidIntervalAssign, WriteRoute};

use crate::bridge::envelope::PhysicalPlan;
use crate::types::TenantId;
use nodedb_physical::physical_plan::ColumnarInsertIntent;
use nodedb_physical::physical_plan::*;

use super::super::convert::ConvertContext;
use super::super::value::{assignments_to_update_values, document_row_body, rows_to_msgpack_array};
use super::insert::{
    KeyParts, build_schema_bytes, columnar_row_surrogates, composite_key_columns,
    declared_primary_key_name, doc_identity_keys, is_auto_rowid_pk, key_parts,
    resolve_doc_identity_with_declared, schema_key_columns,
};
use super::key_assignment::check_assignments_keep_key;
use nodedb_physical::physical_task::{PhysicalTask, PostSetOp};

/// Bundled arguments for [`convert_upsert`].
pub(in super::super) struct ConvertUpsertArgs<'a> {
    pub collection: &'a str,
    /// The lowering these rows take, decided by `nodedb-sql`.
    pub route: WriteRoute,
    /// Rows with every declared DEFAULT already materialized and every
    /// literal coerced to its declared column type by the planner.
    pub rows: &'a [Vec<(String, SqlValue)>],
    /// The valid interval each row names, one entry per row. A document row
    /// carries it on its op. A columnar-family row already holds it as cells.
    pub valid_time: &'a [Option<ValidInterval>],
    pub column_schema: &'a [(String, String)],
    pub on_conflict_updates: &'a [(String, SqlExpr)],
    /// The valid-time change of `DO UPDATE SET`. A document op carries it.
    /// A columnar-family route already holds it in `on_conflict_updates`.
    pub on_conflict_valid_time: ValidIntervalAssign,
    pub primary_key: &'a str,
    pub tenant_id: TenantId,
    pub ctx: &'a ConvertContext,
}

pub(in super::super) fn convert_upsert(
    args: ConvertUpsertArgs<'_>,
) -> crate::Result<Vec<PhysicalTask>> {
    let ConvertUpsertArgs {
        collection,
        route,
        rows,
        valid_time,
        column_schema,
        on_conflict_updates,
        on_conflict_valid_time,
        primary_key,
        tenant_id,
        ctx,
    } = args;
    // The name the user wrote, for refusal messages.
    let user_collection = collection;
    let key = ctx.collection_key(collection);
    let coll_qualified = super::super::convert::db_qualified(ctx.database_id, collection);
    let qualified_collection = nodedb_types::QualifiedCollection::new(ctx.database_id, collection);
    let collection = coll_qualified.as_str();
    let vshard = key.vshard();
    let mut tasks = Vec::new();

    // Detect CRDT document collections once, in the same catalog read as the
    // write checks. An explicit `ON CONFLICT DO UPDATE SET ...` cannot be
    // honored: CRDT conflict resolution IS the LWW full-replace `DocUpsert`
    // performs, so a caller-supplied merge clause has no place to run. Reject
    // rather than silently ignore it. The rows' own intervals ride on the op.
    let gates = super::balanced_gate::document_collection_write_gates(ctx, key)?;
    // A write that supplies a generated column is refused, in its rows and
    // in its `ON CONFLICT DO UPDATE SET` targets.
    super::write_checks::refuse_generated_cells(user_collection, &gates.generated, rows)?;
    super::write_checks::check_not_null_rows(ctx, user_collection, rows)?;
    super::write_checks::check_not_null_assignments(ctx, user_collection, on_conflict_updates)?;
    crate::control::security::catalog::collection_generated::refuse_generated_write(
        user_collection,
        &gates.generated,
        on_conflict_updates.iter().map(|(name, _)| name.as_str()),
    )?;
    let is_crdt = gates.crdt;
    gates.refuse_balanced_crdt("UPSERT", user_collection)?;
    let row_valid_times = match route {
        WriteRoute::Document => {
            super::valid_time::document_row_intervals(user_collection, rows.len(), valid_time)?
        }
        WriteRoute::ColumnarFamily => Vec::new(),
    };
    let on_conflict_change = super::valid_time::document_change(&on_conflict_valid_time);
    // A `DO UPDATE SET` that names only valid-time columns still runs as an
    // update, so a CRDT collection refuses it as it refuses field assignments.
    let conflict_assigns = UpsertValidTime {
        row: None,
        on_conflict: on_conflict_change,
    }
    .conflict_assigns(!on_conflict_updates.is_empty());
    if is_crdt && conflict_assigns {
        return Err(crate::Error::BadRequest {
            detail: format!(
                "UPSERT with ON CONFLICT DO UPDATE on CRDT collection '{collection}' is not \
                 supported; CRDT documents converge via last-writer-wins full replace"
            ),
        });
    }

    let on_conflict_values = if on_conflict_updates.is_empty() {
        Vec::new()
    } else {
        assignments_to_update_values(on_conflict_updates)?
    };

    let mut columnar_rows: Vec<&Vec<(String, SqlValue)>> = Vec::new();

    // One catalog read for the whole statement, mirroring `convert_insert`.
    // `_rowid` carries no declaration, so it skips the read.
    let declared_pk = if is_auto_rowid_pk(primary_key) {
        None
    } else {
        declared_primary_key_name(ctx, key)?
    };

    // A multi-row document upsert lowers to ONE `BatchUpsert` page: one
    // Data-Plane request and one replicated write for the statement, its
    // rows judged as `Upsert` judges each. A single row stays an `Upsert`. A
    // CRDT collection converges row by row through `DocUpsert`.
    let paged = !is_crdt && rows.len() > 1 && matches!(route, WriteRoute::Document);
    let mut page_documents: Vec<(String, Vec<u8>)> = Vec::new();
    let mut page_surrogates: Vec<nodedb_types::Surrogate> = Vec::new();
    let mut page_valid_times: Vec<Option<ValidTimeBounds>> = Vec::new();

    for (index, row) in rows.iter().enumerate() {
        match route {
            WriteRoute::Document => {
                let bounds = row_valid_times.get(index).copied().ok_or_else(|| {
                    crate::Error::from(ValidTimeRowMissing {
                        index,
                        carried: row_valid_times.len(),
                    })
                })?;
                let value_bytes =
                    document_row_body(row, declared_pk.as_deref().unwrap_or(primary_key))?;
                let (doc_id, surrogate) = resolve_doc_identity_with_declared(
                    ctx,
                    key,
                    primary_key,
                    declared_pk.as_deref(),
                    row,
                )?;
                // The conflicting row stays stored under `doc_id`. Skip during
                // Metadata/Describe because `doc_id` may be a zero placeholder
                // for a `NULL` parameter.
                if !ctx.is_metadata() {
                    check_assignments_keep_key(
                        collection,
                        declared_pk.as_deref().unwrap_or(primary_key),
                        on_conflict_updates,
                        &doc_id,
                    )?;
                }
                if paged {
                    page_documents.push((doc_id, value_bytes));
                    page_surrogates.push(surrogate);
                    page_valid_times.push(bounds);
                    continue;
                }
                let plan = if is_crdt {
                    PhysicalPlan::Crdt(CrdtOp::DocUpsert {
                        collection: qualified_collection.clone(),
                        document_id: doc_id,
                        fields: super::crdt_gate::row_to_fields_body(row)?,
                        surrogate,
                        partial: false,
                        verb: CrdtWriteVerb::Upsert,
                        // A CRDT upsert merges the row whether or not the key
                        // exists. Its interval replaces the stored one, and
                        // a row that names none keeps it.
                        valid_time: UpsertValidTime {
                            row: bounds,
                            on_conflict: ValidTimeChange::default(),
                        }
                        .on_conflict(false),
                        returning: None,
                        rls_filters: Vec::new(),
                    })
                } else {
                    PhysicalPlan::Document(DocumentOp::Upsert {
                        collection: qualified_collection.clone(),
                        document_id: doc_id,
                        value: value_bytes,
                        on_conflict_updates: on_conflict_values.clone(),
                        surrogate,
                        // Filled in by the RLS injection pass, which runs after
                        // conversion.
                        rls_write_check: nodedb_types::RlsWriteCheck::pending_injection(),
                        rls_filters: Vec::new(),
                        // Filled in by the protocol layer's RETURNING injection.
                        returning: None,
                        // Filled by the materialized-sum resolution pass.
                        resolved_sum_targets: Vec::new(),
                        valid_time: bounds,
                        on_conflict_valid_time: on_conflict_change,
                    })
                };
                tasks.push(PhysicalTask {
                    tenant_id,
                    vshard_id: vshard,
                    database_id: ctx.database_id,
                    plan,
                    post_set_op: PostSetOp::None,
                    txn_id: None,
                });
            }
            WriteRoute::ColumnarFamily => {
                columnar_rows.push(row);
            }
        }
    }

    if !page_documents.is_empty() {
        tasks.push(PhysicalTask {
            tenant_id,
            vshard_id: vshard,
            database_id: ctx.database_id,
            plan: PhysicalPlan::Document(DocumentOp::BatchUpsert {
                collection: qualified_collection.clone(),
                documents: page_documents,
                surrogates: page_surrogates,
                on_conflict_updates: on_conflict_values.clone(),
                // Filled in by the RLS injection pass, which runs after
                // conversion.
                rls_write_check: nodedb_types::RlsWriteCheck::pending_injection(),
                rls_filters: Vec::new(),
                // Filled in by the protocol layer's RETURNING injection.
                returning: None,
                // Filled by the materialized-sum resolution pass.
                resolved_sum_targets: Vec::new(),
                valid_times: page_valid_times,
                on_conflict_valid_time: on_conflict_change,
            }),
            post_set_op: PostSetOp::None,
            txn_id: None,
        });
    }

    if !columnar_rows.is_empty() {
        // A columnar row's key is read from its merged values, and the write
        // deletes only the row stored under that key. A merge that moves the
        // key leaves the conflicting row in place and inserts a second row
        // under the conflicting row's surrogate. An assignment to the key
        // column must name the key it keeps. A row that names no key mints a
        // fresh one, so it never conflicts.
        let composite_key = composite_key_columns(ctx, key)?;
        if !ctx.is_metadata() {
            if composite_key.is_empty() {
                let key_column = declared_pk.as_deref().unwrap_or(primary_key);
                for doc_id in doc_identity_keys(primary_key, declared_pk.as_deref(), &columnar_rows)
                {
                    check_assignments_keep_key(
                        collection,
                        key_column,
                        on_conflict_updates,
                        &doc_id,
                    )?;
                }
            } else {
                // A composite key is kept only when every key column keeps its part.
                for row in &columnar_rows {
                    if let KeyParts::Present(parts) = key_parts(row, &composite_key) {
                        for (column, part) in composite_key.iter().zip(&parts) {
                            check_assignments_keep_key(
                                collection,
                                column,
                                on_conflict_updates,
                                part,
                            )?;
                        }
                    }
                }
            }
        }
        let payload = rows_to_msgpack_array(&columnar_rows)?;
        let surrogates = columnar_row_surrogates(
            ctx,
            key,
            &columnar_rows,
            primary_key,
            declared_pk.as_deref(),
            &composite_key,
        )?;
        let schema_bytes = build_schema_bytes(
            column_schema,
            &schema_key_columns(declared_pk.as_deref(), &composite_key),
            primary_key,
        );
        tasks.push(PhysicalTask {
            tenant_id,
            vshard_id: vshard,
            database_id: ctx.database_id,
            plan: PhysicalPlan::Columnar(ColumnarOp::Insert {
                collection: qualified_collection,
                payload,
                format: "msgpack".into(),
                intent: ColumnarInsertIntent::Put,
                on_conflict_updates: on_conflict_values,
                surrogates,
                schema_bytes,
                provenance: None,
                wal_lsn: None,
                system_from: None,
                restored_versions: Vec::new(),
                rls_write_check: nodedb_types::RlsWriteCheck::pending_injection(),
                // Filled by the later `inject_returning_spec` / row-level-security
                // passes — see the plain-insert site above.
                returning: None,
                rls_filters: Vec::new(),
            }),
            post_set_op: PostSetOp::None,
            txn_id: None,
        });
    }

    Ok(tasks)
}
