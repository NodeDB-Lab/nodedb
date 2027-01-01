// SPDX-License-Identifier: BUSL-1.1

//! The columns of a read that keeps every field.
//!
//! A read with no SELECT list emits every stored field. The planner builds
//! one under a tail that ranks or filters whole rows, as `DISTINCT ON` does.
//! The read announces no column of its own. A tail's star over it takes the
//! columns a star over the same read announces, so it keeps their declared
//! order instead of reading the order from the rows.

use std::collections::HashMap;

use nodedb_sql::SqlError;
use nodedb_sql::catalog::SqlCatalog;
use nodedb_sql::types::query::Projection;
use nodedb_sql::types::{
    DocumentIndexLookupPlan, JoinType, LateralLoopPlan, LateralTopKPlan, RangeScanPlan, SqlPlan,
    TimeseriesScanPlan,
};

use crate::control::planner::sql_plan_convert::output_schema_types::ColumnTypes;
use crate::control::server::response_shape::schema::OutputSchema;

use super::super::columns::{StarSide, column_types_for, declared_key_for, schema_from_star_sides};
use super::super::lateral_star::{LateralInner, lateral_star_sides};

/// The schema a star over `plan` announces, when `plan` keeps every field
/// under an empty SELECT list. `None` for any other plan.
pub(in crate::control::planner::sql_plan_convert::output_schema) fn whole_row_schema<
    C: SqlCatalog + ?Sized,
>(
    plan: &SqlPlan,
    catalog: &C,
    database_id: nodedb_types::DatabaseId,
) -> Result<Option<OutputSchema>, SqlError> {
    let star = [Projection::Star];
    if let SqlPlan::Scan {
        collection,
        projection,
        temporal,
        ..
    } = plan
        && projection.is_empty()
    {
        return collection_star_for_scope(
            collection,
            &star,
            catalog,
            database_id,
            temporal.system_time.is_all_versions(),
            false,
        )
        .map(Some);
    }
    if let SqlPlan::DocumentIndexLookup(DocumentIndexLookupPlan {
        collection,
        projection,
        ..
    })
    | SqlPlan::SpatialScan {
        collection,
        projection,
        ..
    }
    | SqlPlan::PointGet {
        collection,
        projection,
        ..
    }
    | SqlPlan::RangeScan(RangeScanPlan {
        collection,
        projection,
        ..
    }) = plan
        && projection.is_empty()
    {
        return collection_star(collection, &star, catalog, database_id).map(Some);
    }
    // A raw timeseries read emits stored rows. A grouped one emits groups.
    if let SqlPlan::TimeseriesScan(TimeseriesScanPlan {
        collection,
        projection,
        aggregates,
        group_by,
        bucket_interval_ms,
        ..
    }) = plan
        && projection.is_empty()
        && aggregates.is_empty()
        && group_by.is_empty()
        && *bucket_interval_ms == 0
    {
        return collection_star(collection, &star, catalog, database_id).map(Some);
    }
    if let SqlPlan::Join {
        left,
        right,
        join_type,
        projection,
        ..
    } = plan
        && projection.is_empty()
    {
        if matches!(join_type, JoinType::ScalarCross | JoinType::ScalarLeft)
            && let Some(agg_schema) = scalar_outer_aggregate_schema(left, catalog, database_id)?
        {
            return Ok(Some(agg_schema));
        }
        let types = super::super::join_types::join_column_types(left, right, catalog, database_id)?;
        let sides = super::super::join_types::join_star_sides(
            left,
            right,
            *join_type,
            catalog,
            database_id,
        )?
        .unwrap_or_default();
        // A star read from a semi join's rows leads with the left relation's
        // key, as a star over that relation alone does.
        return Ok(Some(OutputSchema {
            declared_key: super::super::join_types::join_identity(
                left,
                *join_type,
                catalog,
                database_id,
            )?,
            ..schema_from_star_sides(&star, ColumnTypes::join(&types), &sides, false)
        }));
    }
    if let SqlPlan::LateralTopK(LateralTopKPlan {
        outer,
        outer_alias,
        inner_collection,
        inner_projection,
        lateral_alias,
        projection,
        ..
    }) = plan
        && projection.is_empty()
    {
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
        return Ok(Some(schema_from_star_sides(
            &star,
            ColumnTypes::single(&HashMap::new()),
            &sides,
            false,
        )));
    }
    if let SqlPlan::LateralLoop(LateralLoopPlan {
        outer,
        outer_alias,
        inner,
        lateral_alias,
        projection,
        ..
    }) = plan
        && projection.is_empty()
    {
        let sides = lateral_star_sides(
            outer,
            outer_alias.as_deref(),
            LateralInner::of_loop(inner),
            lateral_alias,
            catalog,
            database_id,
        )?
        .unwrap_or_default();
        return Ok(Some(schema_from_star_sides(
            &star,
            ColumnTypes::single(&HashMap::new()),
            &sides,
            false,
        )));
    }
    Ok(None)
}

/// The schema a star over the collection `collection` announces.
pub(super) fn collection_star<C: SqlCatalog + ?Sized>(
    collection: &str,
    projection: &[Projection],
    catalog: &C,
    database_id: nodedb_types::DatabaseId,
) -> Result<OutputSchema, SqlError> {
    collection_star_for_scope(collection, projection, catalog, database_id, false, false)
}

/// The schema a star over `collection` announces, appending audit columns when
/// `all_versions` is true for a `document_strict` scan.
pub(super) fn collection_star_for_scope<C: SqlCatalog + ?Sized>(
    collection: &str,
    projection: &[Projection],
    catalog: &C,
    database_id: nodedb_types::DatabaseId,
    all_versions: bool,
    emits_computed_aliases: bool,
) -> Result<OutputSchema, SqlError> {
    let types = column_types_for(catalog, database_id, collection)?;
    let side = StarSide::for_collection_scope(catalog, database_id, collection, all_versions)?;
    Ok(OutputSchema {
        declared_key: declared_key_for(catalog, database_id, collection)?,
        ..schema_from_star_sides(
            projection,
            ColumnTypes::single(&types),
            std::slice::from_ref(&side),
            emits_computed_aliases,
        )
    })
}

/// Output schema of a scalar-joined aggregate body so stacked `HAVING` and
/// `SELECT`-list scalar joins above an `Aggregate` or grouped `TimeseriesScan`
/// preserve column types when projected through an outer `Subquery` tail.
fn scalar_outer_aggregate_schema<C: SqlCatalog + ?Sized>(
    plan: &SqlPlan,
    catalog: &C,
    database_id: nodedb_types::DatabaseId,
) -> Result<Option<OutputSchema>, SqlError> {
    match plan {
        SqlPlan::Join {
            left,
            join_type: JoinType::ScalarCross | JoinType::ScalarLeft,
            projection,
            ..
        } if projection.is_empty() => scalar_outer_aggregate_schema(left, catalog, database_id),
        SqlPlan::Aggregate {
            input,
            group_by,
            group_by_aliases,
            aggregates,
            ..
        } => super::aggregate::aggregate_schema(
            catalog,
            database_id,
            super::aggregate::AggregateShape {
                input,
                group_by,
                group_by_aliases,
                output_order: &[],
                aggregates,
            },
        )
        .map(Some),
        SqlPlan::TimeseriesScan(scan)
            if !scan.group_by.is_empty()
                || !scan.aggregates.is_empty()
                || scan.bucket_interval_ms > 0 =>
        {
            super::aggregate::timeseries_group_schema(catalog, database_id, scan).map(Some)
        }
        _ => Ok(None),
    }
}
