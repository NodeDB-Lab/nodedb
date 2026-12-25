// SPDX-License-Identifier: BUSL-1.1

use nodedb_physical::physical_plan::{ValidTimeBounds, row_valid_time};
use nodedb_sql::types::{SqlValue, ValidInterval, WriteRoute};
use nodedb_types::Surrogate;

use crate::bridge::envelope::PhysicalPlan;
use crate::types::TenantId;
use nodedb_physical::physical_plan::*;

use super::super::super::convert::ConvertContext;
use super::super::super::value::{document_row_body, rows_to_msgpack_array};
use nodedb_physical::physical_task::{PhysicalTask, PostSetOp};

use super::composite_identity::{composite_key_columns, schema_key_columns};
use super::identity::{
    columnar_row_surrogates, declared_primary_key_name, is_auto_rowid_pk,
    resolve_doc_identity_with_declared,
};
use super::schema::build_schema_bytes;

/// Bundled arguments for [`convert_insert`].
pub(in super::super::super) struct ConvertInsertArgs<'a> {
    pub collection: &'a str,
    /// The lowering these rows take, decided by `nodedb-sql`.
    pub route: WriteRoute,
    /// Rows with every declared DEFAULT already materialized and every
    /// literal coerced to its declared column type by the planner.
    pub rows: &'a [Vec<(String, SqlValue)>],
    /// The valid interval of each row, one entry per row. A document row
    /// carries it on its op. A columnar-family row already holds it as
    /// cells, so this route reads none of it.
    pub valid_time: &'a [Option<ValidInterval>],
    pub column_schema: &'a [(String, String)],
    pub if_absent: bool,
    pub primary_key: &'a str,
    pub tenant_id: TenantId,
    pub ctx: &'a ConvertContext,
}

pub(in super::super::super) fn convert_insert(
    args: ConvertInsertArgs<'_>,
) -> crate::Result<Vec<PhysicalTask>> {
    let ConvertInsertArgs {
        collection,
        route,
        rows,
        valid_time,
        column_schema,
        if_absent,
        primary_key,
        tenant_id,
        ctx,
    } = args;
    // The name the user wrote, for refusal messages.
    let user_collection = collection;
    let key = ctx.collection_key(collection);
    let coll_qualified = super::super::super::convert::db_qualified(ctx.database_id, collection);
    let qualified_collection = nodedb_types::QualifiedCollection::new(ctx.database_id, collection);
    let collection = coll_qualified.as_str();
    let vshard = key.vshard();
    let mut tasks = Vec::new();
    let mut columnar_rows: Vec<&Vec<(String, SqlValue)>> = Vec::new();

    // Both INSERT routing gates, read from the catalog once for the whole
    // statement (never re-hit per row).
    //
    // `IF NOT EXISTS` (ON CONFLICT DO NOTHING → `if_absent`) cannot be honored by
    // `CrdtOp::DocUpsert`, which is an unconditional LWW full-replace: reject.
    let gates = super::super::balanced_gate::document_collection_write_gates(ctx, key)?;
    // A row that supplies a generated column is refused: the engine computes
    // it on every write.
    super::super::write_checks::refuse_generated_cells(user_collection, &gates.generated, rows)?;
    super::super::write_checks::check_not_null_rows(ctx, user_collection, rows)?;
    let is_crdt = gates.crdt;
    gates.refuse_balanced_crdt("INSERT", user_collection)?;
    let row_valid_times = match route {
        WriteRoute::Document => {
            super::super::valid_time::document_row_bounds(user_collection, rows.len(), valid_time)?
        }
        WriteRoute::ColumnarFamily => Vec::new(),
    };
    // A CRDT row carries its interval beside the body. A row that names
    // none keeps the stored interval, and a fresh row stores all time.
    let crdt_valid_times = match (route, is_crdt) {
        (WriteRoute::Document, true) => super::super::valid_time::document_row_intervals(
            user_collection,
            rows.len(),
            valid_time,
        )?,
        (WriteRoute::Document, false) | (WriteRoute::ColumnarFamily, _) => Vec::new(),
    };
    if is_crdt && if_absent {
        return Err(crate::Error::BadRequest {
            detail: format!(
                "INSERT ... IF NOT EXISTS on CRDT collection '{collection}' is not supported; \
                 CRDT documents converge via last-writer-wins full replace"
            ),
        });
    }

    // A balanced collection's rows are judged as a set, so the statement lowers
    // to ONE page whatever its row count — see `balanced_gate`. Balanced
    // collections with `crdt=true` are refused above so the check is never skipped.
    let is_balanced = gates.balanced;
    // `ON CONFLICT DO NOTHING` skips rows whose key already exists, and which
    // rows those are is decided per row at apply time. A journal that silently
    // loses one leg that way is exactly the unbalanced state the constraint
    // exists to refuse, so the combination is rejected rather than
    // half-honored.
    if is_balanced && if_absent {
        return Err(crate::Error::BadRequest {
            detail: format!(
                "INSERT ... IF NOT EXISTS on BALANCED collection '{collection}' is not \
                 supported; a row skipped on conflict would leave its journal unbalanced"
            ),
        });
    }
    // A multi-row document INSERT lowers to ONE `BatchInsert` page: one
    // Data-Plane request and one commit for the statement, its rows judged
    // as `PointInsert` judges each (a duplicate key refused, or skipped under
    // `ON CONFLICT DO NOTHING`). One task per row costs a round trip and a
    // commit per row. A single-row INSERT stays a `PointInsert`. A CRDT
    // collection converges row by row through `DocUpsert`.
    let paged =
        is_balanced || (!is_crdt && rows.len() > 1 && matches!(route, WriteRoute::Document));
    // Rows of a paged INSERT, accumulated across the loop below and emitted
    // as one `BatchInsert` task after it.
    let mut page_documents: Vec<(String, Vec<u8>)> = Vec::new();
    let mut page_surrogates: Vec<Surrogate> = Vec::new();
    let mut page_valid_times: Vec<ValidTimeBounds> = Vec::new();

    // One catalog read for the whole statement. `_rowid` carries no
    // declaration, so it skips the read.
    let declared_pk = if is_auto_rowid_pk(primary_key) {
        None
    } else {
        declared_primary_key_name(ctx, key)?
    };

    for (index, row) in rows.iter().enumerate() {
        match route {
            WriteRoute::ColumnarFamily => {
                columnar_rows.push(row);
            }
            WriteRoute::Document => {
                let bounds = row_valid_time(&row_valid_times, index)?;
                let value_bytes =
                    document_row_body(row, declared_pk.as_deref().unwrap_or(primary_key))?;
                let (doc_id, surrogate) = resolve_doc_identity_with_declared(
                    ctx,
                    key,
                    primary_key,
                    declared_pk.as_deref(),
                    row,
                )?;
                // One page for the whole statement. The rows of a balanced
                // INSERT are judged together, so they must not be split across
                // one task — one boundary — per row.
                if paged {
                    page_documents.push((doc_id, value_bytes));
                    page_surrogates.push(surrogate);
                    page_valid_times.push(bounds);
                    continue;
                }
                let plan = if is_crdt {
                    let valid_time = crdt_valid_times
                        .get(index)
                        .copied()
                        .ok_or(ValidTimeRowMissing {
                            index,
                            carried: crdt_valid_times.len(),
                        })?
                        .map(ValidTimeChange::replace_with)
                        .unwrap_or_default();
                    PhysicalPlan::Crdt(CrdtOp::DocUpsert {
                        collection: qualified_collection.clone(),
                        document_id: doc_id,
                        fields: super::super::crdt_gate::row_to_fields_body(row)?,
                        surrogate,
                        partial: false,
                        verb: CrdtWriteVerb::Insert,
                        valid_time,
                        returning: None,
                        rls_filters: Vec::new(),
                    })
                } else {
                    PhysicalPlan::Document(DocumentOp::PointInsert {
                        collection: qualified_collection.clone(),
                        document_id: doc_id,
                        value: value_bytes,
                        if_absent,
                        surrogate,
                        // Both filled in after conversion: the RETURNING spec
                        // by the protocol layer's injection pass, the read
                        // filter by the RLS injection pass.
                        returning: None,
                        rls_filters: Vec::new(),
                        // Filled by the materialized-sum resolution pass,
                        // which runs after conversion (it needs the catalog
                        // and, in cluster mode, a routed lookup).
                        resolved_sum_targets: Vec::new(),
                        deferred_sum_targets: Vec::new(),
                        rls_write_check: nodedb_types::RlsWriteCheck::pending_injection(),
                        valid_time: bounds,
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
        }
    }

    if !page_documents.is_empty() {
        tasks.push(super::super::balanced_gate::balanced_batch_task(
            super::super::balanced_gate::BalancedBatch {
                // The already-qualified target: qualifying the qualified name
                // a second time names no collection outside `default`.
                collection: &qualified_collection,
                tenant_id,
                vshard,
                documents: page_documents,
                surrogates: page_surrogates,
                if_absent,
                valid_times: page_valid_times,
            },
            ctx.database_id,
        ));
    }

    if !columnar_rows.is_empty() {
        let gen_specs = super::super::write_checks::generated_specs_for(ctx, user_collection)?;
        let materialized_columnar: Vec<Vec<(String, SqlValue)>> = if gen_specs.is_empty() {
            Vec::new()
        } else {
            columnar_rows
                .iter()
                .map(|row| {
                    super::super::write_checks::materialize_generated_row(
                        user_collection,
                        &gen_specs,
                        row,
                    )
                })
                .collect::<crate::Result<_>>()?
        };
        let payload = if gen_specs.is_empty() {
            rows_to_msgpack_array(&columnar_rows)?
        } else {
            let refs: Vec<&Vec<(String, SqlValue)>> = materialized_columnar.iter().collect();
            rows_to_msgpack_array(&refs)?
        };
        // `ON CONFLICT DO NOTHING` means skip, not refuse: `if_absent` keeps
        // `InsertIfAbsent` regardless of the declared key. A declared
        // `PRIMARY KEY` means uniqueness on every column: refuse a duplicate.
        // With no declared key, rows are minted, so there is no key to
        // enforce.
        // A composite key is declared too, on every key column.
        let composite_key = composite_key_columns(ctx, key)?;
        let intent = if if_absent {
            ColumnarInsertIntent::InsertIfAbsent
        } else if declared_pk.is_some() || !composite_key.is_empty() {
            ColumnarInsertIntent::InsertUnique
        } else {
            ColumnarInsertIntent::Insert
        };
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
                collection: qualified_collection.clone(),
                payload,
                format: "msgpack".into(),
                intent,
                on_conflict_updates: Vec::new(),
                surrogates,
                schema_bytes,
                provenance: None,
                wal_lsn: None,
                system_from: None,
                restored_versions: Vec::new(),
                rls_write_check: nodedb_types::RlsWriteCheck::pending_injection(),
                // Both slots are filled by later passes over the built plan —
                // `inject_returning_spec` from the statement's RETURNING list,
                // and the row-level-security injector from the collection's read
                // policy. Filling either here will duplicate a decision that
                // has one owner.
                returning: None,
                rls_filters: Vec::new(),
            }),
            post_set_op: PostSetOp::None,
            txn_id: None,
        });
    }

    Ok(tasks)
}

#[cfg(test)]
#[path = "convert_tests.rs"]
mod tests;
