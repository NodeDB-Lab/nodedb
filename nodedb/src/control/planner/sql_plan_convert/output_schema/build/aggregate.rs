// SPDX-License-Identifier: BUSL-1.1

//! Aggregate output ordering and catalog-derived types.

use super::super::columns::{column_types_for, group_by_key_column};
use crate::control::planner::sql_plan_convert::lateral::collection_name_from_plan;
use crate::control::planner::sql_plan_convert::output_schema_types::{
    ColumnTypes, infer_aggregate_type, infer_aggregate_type_scoped, time_bucket_type,
};
use crate::control::server::response_shape::schema::{OutputColumn, OutputSchema};
use crate::control::server::response_shape::types::DdlColType;
use nodedb_sql::SqlError;
use nodedb_sql::catalog::SqlCatalog;
use nodedb_sql::types::query::{AggOutputSlot, AggregateExpr};
use nodedb_sql::types::{RangeScanPlan, SqlPlan, TimeseriesAggOutput, TimeseriesScanPlan};
use nodedb_sql::types_expr::SqlExpr;
use std::collections::HashMap;

/// The schema of an aggregating timeseries scan, grouped, bucketed, or not.
///
/// Columns follow the plan's recorded SELECT-list order, under their
/// SELECT-list names. The scan writes each group row under those names, so
/// each column reads its own name. Each column is typed exactly as
/// [`aggregate_schema`] types the generic aggregate.
///
/// A plan with no recorded order falls back to the encoder's own order and
/// keys: `bucket`, each GROUP BY column, then each aggregate's canonical key.
pub(super) fn timeseries_group_schema<C: SqlCatalog + ?Sized>(
    catalog: &C,
    database_id: nodedb_types::DatabaseId,
    scan: &TimeseriesScanPlan,
) -> Result<OutputSchema, SqlError> {
    let types = column_types_for(catalog, database_id, &scan.collection)?;
    let renamed = !scan.output.is_empty();
    let fallback;
    let output: &[TimeseriesAggOutput] = if renamed {
        &scan.output
    } else {
        fallback = encoder_order(scan);
        &fallback
    };
    let mut columns = Vec::with_capacity(output.len());
    for slot in output {
        let Some((key, name)) = slot.key_and_name(&scan.aggregates) else {
            continue;
        };
        let ty = match slot {
            // The bucket renders in the kind of the column it buckets.
            TimeseriesAggOutput::Bucket { source, .. } => {
                time_bucket_type(source.as_deref().and_then(|s| types.get(s).copied()))
            }
            TimeseriesAggOutput::GroupColumn { name, .. } => {
                types.get(name).copied().unwrap_or(DdlColType::Text)
            }
            TimeseriesAggOutput::Aggregate(index) => {
                scan.aggregates.get(*index).map_or(DdlColType::Text, |agg| {
                    gap_filled_type(scan, agg, infer_aggregate_type(agg, &types))
                })
            }
        };
        columns.push(OutputColumn {
            lookup_key: if renamed { name.clone() } else { key },
            display_name: name,
            ty,
        });
    }
    Ok(OutputSchema {
        columns,
        is_star: false,
        star: Default::default(),
        cp_computed: Vec::new(),
        declared_key: None,
    })
}

///The type of aggregate `agg` of `scan`, typed `ty`, when its buckets are
/// gap-filled.
///
/// A `prev`, `linear` or literal fill writes the neighbouring buckets' AVG,
/// or the literal, into each value aggregate of a filled bucket. Over an
/// integer column that AVG is a numeric, so an integer-typed value
/// aggregate is `Numeric`: an integer cell renders as valid `numeric` text
/// too. A count stays a count. A `null` fill, or none, keeps `ty`.
fn gap_filled_type(scan: &TimeseriesScanPlan, agg: &AggregateExpr, ty: DdlColType) -> DdlColType {
    if matches!(agg.function.as_str(), "count" | "approx_count_distinct") {
        return ty;
    }
    use crate::engine::timeseries::gap_fill::GapFillStrategy;
    let fills_values = matches!(
        GapFillStrategy::parse(&scan.gap_fill),
        Some(GapFillStrategy::Prev | GapFillStrategy::Linear | GapFillStrategy::Literal(_))
    );
    match ty {
        DdlColType::Int2 | DdlColType::Int4 | DdlColType::Int8 if fills_values => {
            DdlColType::Numeric
        }
        other => other,
    }
}

/// The columns a native grouped timeseries scan encodes, in its own order:
/// the bucket, each GROUP BY column, then each aggregate.
fn encoder_order(scan: &TimeseriesScanPlan) -> Vec<TimeseriesAggOutput> {
    let bucket = (scan.bucket_interval_ms > 0).then_some(TimeseriesAggOutput::Bucket {
        alias: None,
        source: None,
    });
    let groups = scan
        .group_by
        .iter()
        .map(|name| TimeseriesAggOutput::GroupColumn {
            name: name.clone(),
            alias: None,
        });
    let aggregates = (0..scan.aggregates.len()).map(TimeseriesAggOutput::Aggregate);
    bucket.into_iter().chain(groups).chain(aggregates).collect()
}

/// The collection whose catalog types the aggregate's input columns.
///
/// A timeseries, range, or spatial scan feeds the generic aggregate whenever
/// the native grouped scan cannot compute the query, and its rows carry the
/// collection's types.
fn aggregate_input_collection(input: &SqlPlan) -> Option<String> {
    match input {
        SqlPlan::TimeseriesScan(TimeseriesScanPlan { collection, .. })
        | SqlPlan::RangeScan(RangeScanPlan { collection, .. })
        | SqlPlan::SpatialScan { collection, .. } => Some(collection.clone()),
        other => collection_name_from_plan(other),
    }
}

/// Catalog column types for an aggregate's input plan plus whether qualified
/// lookups must stay strict (join inputs).
fn aggregate_input_types<C: SqlCatalog + ?Sized>(
    input: &SqlPlan,
    catalog: &C,
    database_id: nodedb_types::DatabaseId,
) -> Result<(HashMap<String, DdlColType>, bool), SqlError> {
    if let Some(collection) = aggregate_input_collection(input) {
        return Ok((column_types_for(catalog, database_id, &collection)?, false));
    }
    match input {
        SqlPlan::Join { left, right, .. } => Ok((
            super::super::join_types::join_column_types(left, right, catalog, database_id)?,
            true,
        )),
        SqlPlan::Subquery {
            input, projection, ..
        } if projection.is_empty() => aggregate_input_types(input, catalog, database_id),
        _ => Ok((HashMap::new(), false)),
    }
}

/// The fields of an `SqlPlan::Aggregate` that shape its output.
pub(super) struct AggregateShape<'a> {
    pub input: &'a SqlPlan,
    pub group_by: &'a [SqlExpr],
    pub group_by_aliases: &'a [Option<String>],
    pub output_order: &'a [AggOutputSlot],
    pub aggregates: &'a [AggregateExpr],
}

/// The schema of an `SqlPlan::Aggregate`, in SELECT-list order.
pub(super) fn aggregate_schema<C: SqlCatalog + ?Sized>(
    catalog: &C,
    database_id: nodedb_types::DatabaseId,
    shape: AggregateShape<'_>,
) -> Result<OutputSchema, SqlError> {
    let AggregateShape {
        input,
        group_by,
        group_by_aliases,
        output_order,
        aggregates,
    } = shape;
    // Catalog types of the aggregate's underlying columns, resolved from
    // the input plan's single source collection when it has one (Scan /
    // point-get / timeseries-scan style). GROUP BY bare keys and
    // MIN/MAX/SUM/AVG argument columns are typed against this; anything
    // unresolvable stays Text.
    let (types, strict_qualified) = aggregate_input_types(input, catalog, database_id)?;
    let col_types = ColumnTypes::new(&types, strict_qualified);
    // Derives the `OutputColumn` for one GROUP BY key: `group_by_aliases`
    // is parallel to `group_by` when populated, but may be empty when the
    // plan was built without a projection in scope — treat a
    // missing/`None` entry as "no alias".
    // Each key's row key is decided by the rule the aggregate's rename
    // applies, so an alias another cell already holds reads its row name.
    let row_names = nodedb_sql::planner::agg_naming::group_key_row_names(group_by);
    let aggregate_names: Vec<&str> = aggregates.iter().map(|agg| agg.alias.as_str()).collect();
    let final_names = nodedb_sql::planner::agg_naming::group_key_final_names(
        &row_names,
        group_by_aliases,
        &aggregate_names,
    );
    let key_column = |index: usize| {
        group_by
            .get(index)
            .zip(final_names.get(index))
            .map(|(key, final_name)| {
                let alias = group_by_aliases.get(index).and_then(|a| a.as_deref());
                group_by_key_column(key, index, alias, final_name, &types)
            })
    };
    // Derives the `OutputColumn` for one aggregate. `AggregateExpr::alias`
    // is always populated by the planner: either the user's explicit
    // alias, or (for unnamed projections) the lowercased unparsed
    // expression text — e.g. `count(*)` — matching this module's own
    // lowercasing of non-column expressions. So the alias is already the
    // canonical name; no separate derivation needed. The result type is
    // inferred conservatively (COUNT -> Int8, MIN/MAX preserve the input
    // column type, SUM of a float -> Float8, AVG of a float -> Float8 and of
    // anything else -> Numeric, else Text).
    let agg_column = |index: usize| {
        aggregates.get(index).map(|agg| OutputColumn {
            display_name: agg.alias.clone(),
            lookup_key: nodedb_sql::planner::agg_naming::aggregate_final_name(
                &agg.alias,
                &row_names,
                &final_names,
            ),
            ty: infer_aggregate_type_scoped(agg, col_types),
        })
    };
    let mut columns = Vec::with_capacity(group_by.len() + aggregates.len());
    if output_order.is_empty() {
        // Built without a projection in scope: fall back to
        // group-keys-first, then aggregates.
        for index in 0..group_by.len() {
            columns.extend(key_column(index));
        }
        for index in 0..aggregates.len() {
            columns.extend(agg_column(index));
        }
    } else {
        // Emit columns in the recorded SELECT-list order.
        for slot in output_order {
            match slot {
                AggOutputSlot::GroupKey(index) => columns.extend(key_column(*index)),
                AggOutputSlot::Aggregate(index) => columns.extend(agg_column(*index)),
            }
        }
    }
    Ok(OutputSchema {
        columns,
        is_star: false,
        star: Default::default(),
        cp_computed: Vec::new(),
        declared_key: None,
    })
}

#[cfg(test)]
#[path = "aggregate_tests.rs"]
mod tests;
