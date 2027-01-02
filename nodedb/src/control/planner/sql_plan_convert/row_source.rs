// SPDX-License-Identifier: BUSL-1.1

//! Lower the source SELECT of an orchestrated write (`INSERT ... SELECT`,
//! `MERGE`, `UPDATE ... FROM`) to the relation the Control Plane reads.

use nodedb_sql::types::{EngineType, SqlExpr, SqlPlan, SqlValue};
use nodedb_types::SystemTimeScope;

use crate::bridge::envelope::PhysicalPlan;
use crate::types::TenantId;
use nodedb_physical::physical_plan::{
    DocumentOp, DocumentPageSource, QuerySource, RowSource, SideRows,
};
use nodedb_physical::physical_task::{PhysicalTask, PostSetOp};

use super::body::convert_body_to_single_plan;
use super::convert::ConvertContext;

/// How the copied rows map onto the target's columns.
#[derive(Clone, Copy)]
pub(super) struct ColumnMaps<'a> {
    /// `(target_column, expression)` over a stored source row, for a source
    /// read as stored rows. Empty passes each row through.
    pub stored: &'a [(String, SqlExpr)],
    /// `(target_column, output_column)` over a SELECT output row, for a
    /// source read as a query. Empty passes each row through.
    pub output: &'a [(String, String)],
}

impl ColumnMaps<'_> {
    /// No mapping: every source row passes through unchanged.
    pub(super) const PASSTHROUGH: ColumnMaps<'static> = ColumnMaps {
        stored: &[],
        output: &[],
    };
}

/// Lower a source SELECT to the relation the Control Plane reads.
///
/// A plain document scan (schemaless or strict, no ordering, DISTINCT,
/// window, or valid-time scope, and not `AS OF SYSTEM TIME NULL`) reads as
/// [`RowSource::DocumentPages`]: a stable paged scan whose WHERE, offset,
/// limit, and stored-row column map the Control Plane applies per page.
/// Every other SELECT reads as [`RowSource::Query`]: the normal converter
/// lowers it, so its engine, ordering, distinct, windows, joins, `AS OF`,
/// and read policies follow the normal pipeline.
///
/// `paged_writer` names the collection a paged copy writes into while it
/// still reads. A scan of that same collection reads as a query instead, so
/// the whole source is read before the first row lands and the copy never
/// reads its own output.
pub(super) fn lower_row_source(
    source: &SqlPlan,
    maps: ColumnMaps<'_>,
    paged_writer: Option<&str>,
    tenant_id: TenantId,
    ctx: &ConvertContext,
) -> crate::Result<RowSource> {
    if let SqlPlan::Scan {
        collection,
        engine: EngineType::DocumentSchemaless | EngineType::DocumentStrict,
        filters,
        projection,
        sort_keys,
        limit,
        offset,
        distinct,
        window_functions,
        temporal,
        ..
    } = source
        && (!maps.stored.is_empty()
            || !projection.iter().any(|p| {
                matches!(
                    p,
                    nodedb_sql::types::Projection::Computed { .. }
                        | nodedb_sql::types::Projection::CpComputed { .. }
                )
            }))
        && paged_writer != Some(collection.as_str())
        && sort_keys.is_empty()
        && !*distinct
        && window_functions.is_empty()
        && matches!(temporal.valid_time, nodedb_sql::ValidTime::Any)
    {
        let system_time = match temporal.system_time {
            scope @ (SystemTimeScope::Current
            | SystemTimeScope::AsOf(_)
            | SystemTimeScope::Pinned { .. }
            | SystemTimeScope::TxnSnapshot { .. }) => Some(scope),
            SystemTimeScope::AllVersions => None,
        };
        if let Some(system_time) = system_time {
            return Ok(RowSource::DocumentPages(DocumentPageSource {
                collection: nodedb_types::QualifiedCollection::new(ctx.database_id, collection),
                filters: super::filter::serialize_filters(filters)?,
                rls_filters: Vec::new(),
                system_time,
                offset: *offset,
                limit: *limit,
                column_map: super::aggregate::serialize_column_map(maps.stored)?,
            }));
        }
    }
    // A sequence accessor in the SELECT list is evaluated by the session's
    // response stage, which a source read does not pass through. Refuse it
    // rather than write NULL under its column.
    if let SqlPlan::Scan { projection, .. } = source
        && nodedb_sql::types::plan::projection_is_cp_computed(projection)
    {
        return Err(crate::Error::PlanError {
            detail: "a sequence function in the SELECT list of a write's source is not \
                     supported; call it in the VALUES of a separate INSERT"
                .into(),
        });
    }
    let output_map: Vec<(String, SqlExpr)> = maps
        .output
        .iter()
        .map(|(target, output)| {
            (
                target.clone(),
                SqlExpr::Column {
                    table: None,
                    name: output.clone(),
                },
            )
        })
        .collect();
    Ok(RowSource::Query(QuerySource {
        plan: Box::new(convert_body_to_single_plan(source, tenant_id, ctx)?),
        column_map: super::aggregate::serialize_column_map(&output_map)?,
        // A mapped row is read by the output keys of the SELECT itself.
        rows: if maps.output.is_empty() {
            SideRows::Derived
        } else {
            SideRows::Plain
        },
    }))
}

/// Lower `SqlPlan::InsertSelect` to its `DocumentOp::InsertSelect` task.
///
/// `column_map` binds each target column over a stored source row, and
/// `source_columns` pairs each target column with a SELECT output column.
/// The source relation decides which one shapes the rows.
pub(super) fn convert_insert_select(
    target: &str,
    source: &SqlPlan,
    maps: ColumnMaps<'_>,
    tenant_id: TenantId,
    ctx: &ConvertContext,
) -> crate::Result<Vec<PhysicalTask>> {
    let bare_target = target;
    let target_key = nodedb_types::CollectionKey::from_bare(ctx.database_id, target);
    let target_qualified = super::convert::db_qualified(ctx.database_id, target);
    let qualified_target = nodedb_types::QualifiedCollection::new(ctx.database_id, target);
    let target = target_qualified.as_str();

    // A declared PRIMARY KEY implies NOT NULL. A literal `SELECT NULL` into
    // the pk column is knowable at plan time, before any row is scanned
    // (during Execute, never Metadata/Describe where `$N` arrives as `NULL`).
    if !ctx.is_metadata()
        && let Some(declared) = super::dml::declared_primary_key_name(ctx, target_key)?
        && maps.stored.iter().any(|(field, expr)| {
            field == &declared && matches!(expr, SqlExpr::Literal(SqlValue::Null))
        })
    {
        return Err(crate::Error::RejectedConstraint {
            collection: target.to_string(),
            constraint: "not_null".to_string(),
            detail: format!("primary key '{declared}' cannot be set to NULL"),
        });
    }

    // A target column the engine computes on every write cannot take a
    // selected value.
    let gates = super::dml::document_collection_write_gates(ctx, target_key)?;
    crate::control::security::catalog::collection_generated::refuse_generated_write(
        target,
        &gates.generated,
        maps.output.iter().map(|(field, _)| field.as_str()),
    )?;

    Ok(vec![PhysicalTask {
        tenant_id,
        vshard_id: target_key.vshard(),
        database_id: ctx.database_id,
        plan: PhysicalPlan::Document(DocumentOp::InsertSelect {
            target_collection: qualified_target,
            source: lower_row_source(source, maps, Some(bare_target), tenant_id, ctx)?,
            // Filled by the statement's `RETURNING` attach step.
            returning: None,
            // Filled by RLS injection.
            rls_filters: Vec::new(),
        }),
        post_set_op: PostSetOp::None,
        txn_id: None,
    }])
}

#[cfg(test)]
#[path = "row_source_tests.rs"]
mod tests;
