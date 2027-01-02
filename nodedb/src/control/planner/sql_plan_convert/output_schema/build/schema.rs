// SPDX-License-Identifier: BUSL-1.1

//! Derives the planner-authoritative [`OutputSchema`] from a compiled
//! `SqlPlan` list, threaded into response shaping so the pgwire encoder can
//! advertise correct RowDescription type OIDs.
//!
//! A read plan announces its projection. A write plan announces the columns
//! its `RETURNING` clause projects, and nothing when it carries none — see
//! [`build_returning_schema`](super::super::returning::build_returning_schema).

use std::collections::HashMap;

use nodedb_sql::SqlError;
use nodedb_sql::catalog::SqlCatalog;
use nodedb_sql::types::query::Projection;
use nodedb_sql::types::{
    CtePlan, DocumentIndexLookupPlan, HybridSearchPlan, HybridSearchTriplePlan, InsertPlan,
    KvInsertPlan, LateralLoopPlan, LateralTopKPlan, MergePlan, RangeScanPlan, RecursiveScanPlan,
    RecursiveValuePlan, SqlPlan, TextSearchPlan, TimeseriesIngestPlan, TimeseriesScanPlan,
    UpsertPlan, VectorPrimaryDeletePlan, VectorPrimaryInsertPlan, VectorPrimaryUpdatePlan,
};

use crate::control::planner::computed_row_key::is_merged_body;
use crate::control::planner::sql_plan_convert::aggregate::has_star;
use crate::control::planner::sql_plan_convert::output_schema_types::ColumnTypes;
use crate::control::server::response_shape::schema::{
    OutputColumn, OutputSchema, sql_data_type_to_ddl_col_type_with_width,
};
use crate::control::server::response_shape::types::DdlColType;

use super::super::alias_keys::key_by_alias;
use super::super::columns::{column_types_for, schema_from_star_sides};
use super::super::cte_types::{CatalogRef, CteTypesCatalog};
use super::super::lateral_star::{LateralInner, lateral_star_sides};
use super::super::returning::build_returning_schema;
use super::aggregate::{AggregateShape, aggregate_schema, timeseries_group_schema};
use super::constant::constant_schema;
use super::set_operation::set_operation_schema;
use super::window::{body_types, type_window_columns};

/// Derives the planner-authoritative output schema of a compiled plan list.
///
/// A read plan announces the columns its projection names. A write plan
/// announces the columns `returning` projects: the clause is stripped from the
/// statement text before planning, so the plan itself carries no column list
/// and the caller supplies the projection resolved against the target. `None`
/// means the statement carries no `RETURNING` clause, and a write then
/// announces nothing.
///
/// A catalog lookup error is returned. A schema derived past one names the
/// wrong identity column and the wrong types.
pub fn build_output_schema<C: SqlCatalog + ?Sized>(
    plans: &[SqlPlan],
    catalog: &C,
    database_id: nodedb_types::DatabaseId,
    returning: Option<&[Projection]>,
) -> Result<OutputSchema, SqlError> {
    let Some(plan) = plans.first() else {
        return Ok(OutputSchema::default());
    };

    Ok(match plan {
        // A grouped, bucketed, or aggregating timeseries scan announces its
        // SELECT-list columns in SELECT-list order, under their aliases, typed
        // as the generic aggregate types them. An ungrouped aggregate takes
        // this arm too: the raw-scan arm below announces no column for it.
        SqlPlan::TimeseriesScan(scan)
            if !scan.group_by.is_empty()
                || !scan.aggregates.is_empty()
                || scan.bucket_interval_ms > 0 =>
        {
            timeseries_group_schema(catalog, database_id, scan)?
        }
        SqlPlan::Scan {
            collection,
            projection,
            window_functions,
            temporal,
            ..
        } => {
            let has_star = projection
                .iter()
                .any(|p| matches!(p, Projection::Star | Projection::QualifiedStar(_)));
            let mut schema = super::whole_row::collection_star_for_scope(
                collection,
                projection,
                catalog,
                database_id,
                temporal.system_time.is_all_versions(),
                !has_star,
            )?;
            if !window_functions.is_empty() {
                let types = column_types_for(catalog, database_id, collection)?;
                type_window_columns(&mut schema, projection, window_functions, types, false);
            }
            schema
        }
        SqlPlan::DocumentIndexLookup(DocumentIndexLookupPlan {
            collection,
            projection,
            window_functions,
            ..
        }) if !window_functions.is_empty() => {
            let has_star = has_star(projection);
            let mut schema = super::whole_row::collection_star_for_scope(
                collection,
                projection,
                catalog,
                database_id,
                false,
                !has_star,
            )?;
            let types = column_types_for(catalog, database_id, collection)?;
            type_window_columns(&mut schema, projection, window_functions, types, false);
            schema
        }
        SqlPlan::DocumentIndexLookup(DocumentIndexLookupPlan {
            collection,
            projection,
            ..
        })
        | SqlPlan::SpatialScan {
            collection,
            projection,
            ..
        }
        | SqlPlan::TimeseriesScan(TimeseriesScanPlan {
            collection,
            projection,
            ..
        })
        | SqlPlan::RangeScan(RangeScanPlan {
            collection,
            projection,
            ..
        }) => {
            let has_star = projection
                .iter()
                .any(|p| matches!(p, Projection::Star | Projection::QualifiedStar(_)));
            super::whole_row::collection_star_for_scope(
                collection,
                projection,
                catalog,
                database_id,
                false,
                !has_star,
            )?
        }
        SqlPlan::PointGet {
            collection,
            projection,
            ..
        } => super::whole_row::collection_star(collection, projection, catalog, database_id)?,
        SqlPlan::RecursiveScan(RecursiveScanPlan {
            collection,
            projection,
            ..
        }) => {
            let mut schema =
                super::whole_row::collection_star(collection, projection, catalog, database_id)?;
            // The recursion writes each listed column under its output name.
            if !has_star(projection) {
                for column in &mut schema.columns {
                    column.lookup_key.clone_from(&column.display_name);
                }
            }
            schema
        }
        SqlPlan::VectorSearch {
            collection,
            projection,
            ..
        }
        | SqlPlan::MultiVectorSearch {
            collection,
            projection,
            ..
        }
        | SqlPlan::SparseSearch {
            collection,
            projection,
            ..
        }
        | SqlPlan::TextSearch(TextSearchPlan {
            collection,
            projection,
            ..
        })
        | SqlPlan::HybridSearch(HybridSearchPlan {
            collection,
            projection,
            ..
        })
        | SqlPlan::HybridSearchTriple(HybridSearchTriplePlan {
            collection,
            projection,
            ..
        }) => {
            // A star over a closed relation expands into its storage order.
            super::whole_row::collection_star(collection, projection, catalog, database_id)?
        }
        SqlPlan::Join {
            left,
            right,
            join_type,
            projection,
            ..
        } => {
            // Each projected column resolves against the catalog of the side
            // it came from, keyed on the qualified name the join executor
            // emits (`orders.ts`). A bare name two sides declare differently
            // cannot be attributed and stays `Text`. A star expands side by
            // side, left first, when every side is closed. Otherwise its
            // columns come from the rows, and a qualified star reads only the
            // keys its qualifier prefixes.
            let types =
                super::super::join_types::join_column_types(left, right, catalog, database_id)?;
            // A semi or anti join's star lists its left side alone.
            let sides = super::super::join_types::join_star_sides(
                left,
                right,
                *join_type,
                catalog,
                database_id,
            )?
            .unwrap_or_default();
            // A star read from a semi join's rows leads with the left
            // relation's key, as a star over that relation alone does.
            let schema = OutputSchema {
                declared_key: super::super::join_types::join_identity(
                    left,
                    *join_type,
                    catalog,
                    database_id,
                )?,
                ..schema_from_star_sides(projection, ColumnTypes::join(&types), &sides, false)
            };
            // The join writes a renamed column under its alias. A join with a
            // star keeps its merged rows as they are and writes none.
            if has_star(projection) {
                schema
            } else {
                key_by_alias(schema, projection, true)
            }
        }
        SqlPlan::ConstantResult {
            columns,
            values,
            cast_types,
            ..
        } => constant_schema(columns, values, cast_types),
        SqlPlan::Aggregate {
            input,
            group_by,
            group_by_aliases,
            output_order,
            aggregates,
            ..
        } => aggregate_schema(
            catalog,
            database_id,
            AggregateShape {
                input,
                group_by,
                group_by_aliases,
                output_order,
                aggregates,
            },
        )?,
        SqlPlan::Union { inputs, .. } => {
            set_operation_schema(&CatalogRef(catalog), inputs.iter(), database_id)?
        }
        SqlPlan::Intersect { left, right, .. } | SqlPlan::Except { left, right, .. } => {
            set_operation_schema(
                &CatalogRef(catalog),
                [left.as_ref(), right.as_ref()].into_iter(),
                database_id,
            )?
        }
        SqlPlan::RecursiveValue(RecursiveValuePlan { columns, .. }) => OutputSchema {
            columns: columns
                .iter()
                .map(|name| OutputColumn {
                    display_name: name.clone(),
                    lookup_key: name.clone(),
                    ty: DdlColType::Text,
                })
                .collect(),
            is_star: false,
            star: Default::default(),
            cp_computed: Vec::new(),
            declared_key: None,
        },
        // The outer query determines the final projected shape. It reads each
        // definition by name, and each name resolves to the columns its body
        // announces, so a column read through a CTE or a derived table keeps
        // the body's type.
        SqlPlan::Cte(CtePlan { definitions, outer }) => {
            let stored = CatalogRef(catalog);
            let overlay = CteTypesCatalog::build(&stored, definitions, database_id)?;
            let schema = build_output_schema(
                std::slice::from_ref(outer.as_ref()),
                &overlay,
                database_id,
                returning,
            )?;
            // An outer query that runs as a body unchanged reads each column
            // under the key the body's rows carry it.
            overlay.read_through(outer, schema)
        }
        // A post-processor's projected shape is its outer projection over the
        // body's announced columns. An empty projection (SELECT *) inherits
        // the body's columns. A body that keeps every field under no SELECT
        // list announces the columns a star over it announces.
        SqlPlan::Subquery {
            input,
            projection,
            window_functions,
            ..
        } => {
            let body = match super::whole_row::whole_row_schema(input, catalog, database_id)? {
                Some(body) => body,
                None => build_output_schema(
                    std::slice::from_ref(input.as_ref()),
                    catalog,
                    database_id,
                    returning,
                )?,
            };
            if projection.is_empty() {
                body
            } else {
                // The rows of a join body keep their table prefix.
                let qualified = is_merged_body(input);
                let types = if window_functions.is_empty() {
                    HashMap::new()
                } else {
                    body_types(&body)
                };
                let mut schema = key_by_alias(
                    super::tail_star::tail_schema(projection, body, qualified),
                    projection,
                    qualified,
                );
                type_window_columns(&mut schema, projection, window_functions, types, qualified);
                schema
            }
        }
        // No single source collection spans both outer and inner rows, so
        // every named field stays `Text`. A star expands side by side, outer
        // first, when both sides are closed. Otherwise its columns come from
        // the rows, and a qualified star reads only its qualifier's keys.
        SqlPlan::LateralTopK(LateralTopKPlan {
            outer,
            outer_alias,
            inner_collection,
            inner_projection,
            lateral_alias,
            projection,
            ..
        }) => {
            let sides = lateral_star_sides(
                outer,
                outer_alias.as_deref(),
                Some(LateralInner {
                    collection: inner_collection,
                    projection: inner_projection,
                }),
                lateral_alias,
                catalog,
                database_id,
            )?
            .unwrap_or_default();
            schema_from_star_sides(
                projection,
                ColumnTypes::single(&HashMap::new()),
                &sides,
                false,
            )
        }
        SqlPlan::LateralLoop(LateralLoopPlan {
            outer,
            outer_alias,
            inner,
            lateral_alias,
            projection,
            ..
        }) => {
            let sides = lateral_star_sides(
                outer,
                outer_alias.as_deref(),
                LateralInner::of_loop(inner),
                lateral_alias,
                catalog,
                database_id,
            )?
            .unwrap_or_default();
            schema_from_star_sides(
                projection,
                ColumnTypes::single(&HashMap::new()),
                &sides,
                false,
            )
        }
        // A cell read announces the columns its rows carry: every dim, then
        // the requested attrs, each typed from the array schema.
        SqlPlan::ArraySlice(slice) => {
            let view = array_view(catalog, &slice.name)?;
            array_columns_schema(&nodedb_sql::resolver::array_tvf::array_slice_columns(
                &view, slice,
            ))
        }
        // A write announces exactly what its `RETURNING` clause projects, from
        // the target collection's declared columns. `RETURNING` is a
        // projection, so it is typed like one: a `SELECT ts, host, v` and an
        // `INSERT ... RETURNING ts, host, v` announce the same three types and
        // render the same stored row identically.
        SqlPlan::Insert(InsertPlan { collection, .. })
        | SqlPlan::KvInsert(KvInsertPlan { collection, .. })
        | SqlPlan::Upsert(UpsertPlan { collection, .. })
        | SqlPlan::Update { collection, .. }
        | SqlPlan::UpdateFrom { collection, .. }
        | SqlPlan::Delete { collection, .. }
        | SqlPlan::TimeseriesIngest(TimeseriesIngestPlan { collection, .. })
        | SqlPlan::VectorPrimaryInsert(VectorPrimaryInsertPlan { collection, .. })
        | SqlPlan::VectorPrimaryDelete(VectorPrimaryDeletePlan { collection, .. })
        | SqlPlan::VectorPrimaryUpdate(VectorPrimaryUpdatePlan { collection, .. }) => {
            build_returning_schema(returning, collection, catalog, database_id)?
        }
        // Same rule, for the two writes that name their target `target`.
        SqlPlan::Merge(MergePlan { target, .. }) | SqlPlan::InsertSelect { target, .. } => {
            build_returning_schema(returning, target, catalog, database_id)?
        }
        // No rows to shape. `TRUNCATE`, index DDL, and the whole `CREATE ARRAY`
        // family answer with a command tag; the array DML ops answer with an
        // affected count, and `inject_returning_spec` attaches no spec to them,
        // so announcing columns for one would hold a count payload to a row
        // shape it does not have.
        SqlPlan::Truncate { .. }
        | SqlPlan::VectorPrimaryTruncate { .. }
        | SqlPlan::CreateArray { .. }
        | SqlPlan::DropArray { .. }
        | SqlPlan::AlterArray { .. }
        | SqlPlan::InsertArray { .. }
        | SqlPlan::DeleteArray { .. }
        | SqlPlan::CreateIndex { .. }
        | SqlPlan::DropIndex { .. }
        | SqlPlan::ArrayFlush { .. }
        | SqlPlan::ArrayCompact { .. } => OutputSchema::default(),
        // An aggregate announces `group`, typed as its group dim the way a
        // slice types that dim, then `result`, typed by the reducer. A
        // temporal aggregate ends with a summary row, so it also announces
        // the row's `truncated_before_horizon` flag.
        SqlPlan::ArrayAgg(agg) => {
            let view = array_view(catalog, &agg.name)?;
            array_columns_schema(&nodedb_sql::resolver::array_tvf::array_agg_row_columns(
                &view, agg,
            )?)
        }
        // `ArrayElementwise` compiles to `ClusterArrayOp::Elementwise`, which
        // `describe_plan` classifies as `PlanKind::MultiRow`. `MultiRow`
        // responses are shaped by `shape_generic_rows` ->
        // `shape_decoded_rows`, which derives column names from the decoded
        // payload when the schema is empty.
        SqlPlan::ArrayElementwise { .. } => OutputSchema::default(),
    })
}

/// The array `name` names, or the unknown-table error a plan over a dropped
/// array reports.
fn array_view<C: SqlCatalog + ?Sized>(
    catalog: &C,
    name: &str,
) -> Result<nodedb_sql::types::ArrayCatalogView, SqlError> {
    catalog
        .lookup_array(name)
        .ok_or_else(|| SqlError::UnknownTable {
            name: name.to_string(),
        })
}

/// One output column per relation column, in order, under its own name and
/// its wire type. A narrow attr announces its own width: `int2`, `int4`, or
/// `float4`.
fn array_columns_schema(columns: &[nodedb_sql::types::ColumnInfo]) -> OutputSchema {
    OutputSchema {
        columns: columns
            .iter()
            .map(|column| OutputColumn {
                display_name: column.name.clone(),
                lookup_key: column.name.clone(),
                ty: sql_data_type_to_ddl_col_type_with_width(
                    &column.data_type,
                    column.int_width,
                    column.float_width,
                ),
            })
            .collect(),
        is_star: false,
        star: Default::default(),
        cp_computed: Vec::new(),
        declared_key: None,
    }
}

#[cfg(test)]
#[path = "schema_tests.rs"]
mod tests;
