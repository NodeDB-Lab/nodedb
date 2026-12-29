// SPDX-License-Identifier: BUSL-1.1

//! The relations a `*` over a join's merged rows expands into.
//!
//! Each side lists its columns under the key the merged row carries:
//! `<alias>.<column>`, else `<collection>.<column>`. Each column displays
//! its bare name. A qualified star reaches a side by its alias or its
//! collection name.

use nodedb_sql::SqlError;
use nodedb_sql::catalog::SqlCatalog;
use nodedb_sql::types::{
    CtePlan, DocumentIndexLookupPlan, HybridSearchPlan, HybridSearchTriplePlan, LateralLoopPlan,
    LateralTopKPlan, Projection, RangeScanPlan, RecursiveScanPlan, SqlPlan, TextSearchPlan,
    TimeseriesScanPlan,
};

use crate::control::server::response_shape::schema::OutputColumn;

use super::super::aggregate::has_star;
use super::build::build_output_schema;
use super::columns::{StarSide, storage_columns_for_scope};
use super::cte_types::CteTypesCatalog;
use super::join_types::{emits_right_rows, relation_read};
use super::lateral_star::{LateralInner, projected_side};

/// Push the closed stored leaves of one join side onto `out`. Returns false
/// when the side holds any other leaf.
pub(super) fn collect_star_sides(
    plan: &SqlPlan,
    catalog: &dyn SqlCatalog,
    database_id: nodedb_types::DatabaseId,
    out: &mut Vec<StarSide>,
) -> Result<bool, SqlError> {
    let (collection, alias, projection, all_versions): (
        &String,
        Option<&str>,
        &[Projection],
        bool,
    ) = match plan {
        SqlPlan::Join {
            left,
            right,
            join_type,
            ..
        } => {
            let left_closed = collect_star_sides(left, catalog, database_id, out)?;
            if !emits_right_rows(*join_type) {
                return Ok(left_closed);
            }
            return Ok(left_closed && collect_star_sides(right, catalog, database_id, out)?);
        }
        SqlPlan::Scan {
            collection,
            alias,
            projection,
            temporal,
            ..
        } => (
            collection,
            alias.as_deref(),
            projection,
            temporal.system_time.is_all_versions(),
        ),
        SqlPlan::PointGet {
            collection,
            alias,
            projection,
            ..
        }
        | SqlPlan::DocumentIndexLookup(DocumentIndexLookupPlan {
            collection,
            alias,
            projection,
            ..
        }) => (collection, alias.as_deref(), projection, false),
        SqlPlan::TimeseriesScan(TimeseriesScanPlan {
            collection, alias, ..
        }) => (collection, alias.as_deref(), &[], false),
        SqlPlan::RangeScan(RangeScanPlan { collection, .. })
        | SqlPlan::SpatialScan { collection, .. }
        | SqlPlan::VectorSearch { collection, .. }
        | SqlPlan::MultiVectorSearch { collection, .. }
        | SqlPlan::SparseSearch { collection, .. }
        | SqlPlan::TextSearch(TextSearchPlan { collection, .. })
        | SqlPlan::HybridSearch(HybridSearchPlan { collection, .. })
        | SqlPlan::HybridSearchTriple(HybridSearchTriplePlan { collection, .. }) => {
            (collection, None, &[], false)
        }
        SqlPlan::RecursiveScan(RecursiveScanPlan {
            collection,
            projection,
            ..
        }) if has_star(projection) => (collection, None, &[], false),
        // A derived table or CTE plans to `SqlPlan::Cte` whose outer node
        // scans the definition under its FROM-clause alias. Derive the side's
        // ordered bare column list from the definition body's output schema.
        SqlPlan::Cte(CtePlan { definitions, outer }) => {
            let overlay = CteTypesCatalog::build(catalog, definitions, database_id)?;
            return collect_cte_star_sides(outer, definitions, &overlay, database_id, out);
        }
        // A bare subquery or aggregate carries no FROM-clause alias of its own.
        SqlPlan::ConstantResult { .. }
        | SqlPlan::Insert { .. }
        | SqlPlan::KvInsert { .. }
        | SqlPlan::Upsert { .. }
        | SqlPlan::InsertSelect { .. }
        | SqlPlan::Update { .. }
        | SqlPlan::UpdateFrom { .. }
        | SqlPlan::Delete { .. }
        | SqlPlan::Truncate { .. }
        | SqlPlan::VectorPrimaryTruncate { .. }
        | SqlPlan::Aggregate { .. }
        | SqlPlan::TimeseriesIngest { .. }
        | SqlPlan::Union { .. }
        | SqlPlan::Intersect { .. }
        | SqlPlan::Except { .. }
        | SqlPlan::RecursiveScan(_)
        | SqlPlan::RecursiveValue { .. }
        | SqlPlan::Subquery { .. }
        | SqlPlan::CreateArray { .. }
        | SqlPlan::DropArray { .. }
        | SqlPlan::AlterArray { .. }
        | SqlPlan::InsertArray { .. }
        | SqlPlan::DeleteArray { .. }
        | SqlPlan::ArraySlice { .. }
        | SqlPlan::ArrayAgg { .. }
        | SqlPlan::ArrayElementwise { .. }
        | SqlPlan::ArrayFlush { .. }
        | SqlPlan::ArrayCompact { .. }
        | SqlPlan::Merge { .. }
        | SqlPlan::LateralTopK { .. }
        | SqlPlan::LateralLoop { .. }
        | SqlPlan::VectorPrimaryInsert { .. }
        | SqlPlan::VectorPrimaryDelete { .. }
        | SqlPlan::VectorPrimaryUpdate { .. }
        | SqlPlan::CreateIndex { .. }
        | SqlPlan::DropIndex { .. } => return Ok(false),
    };
    // A side that narrows its columns, as the inner side of a LATERAL join
    // rewritten to a join does, lists only those columns.
    let side = if projection.is_empty() {
        stored_side_for_scope(catalog, database_id, collection, alias, all_versions)?
    } else {
        super::lateral_star::projected_side(
            &super::lateral_star::LateralInner {
                collection,
                projection,
            },
            alias.unwrap_or(collection),
            catalog,
            database_id,
        )?
    };
    match side {
        Some(side) => {
            out.push(side);
            Ok(true)
        }
        None => Ok(false),
    }
}

/// The star side of the stored relation `collection`, read under `alias`,
/// or `None` when the relation accepts undeclared columns.
///
/// Each storage column reads the key a merged row carries it under:
/// `<alias>.<column>`, else `<collection>.<column>`. It displays its bare
/// name. A qualified star reaches the side by its alias or its collection
/// name. A catalog lookup error is returned.
pub(super) fn stored_side(
    catalog: &dyn SqlCatalog,
    database_id: nodedb_types::DatabaseId,
    collection: &str,
    alias: Option<&str>,
) -> Result<Option<StarSide>, SqlError> {
    stored_side_for_scope(catalog, database_id, collection, alias, false)
}

fn stored_side_for_scope(
    catalog: &dyn SqlCatalog,
    database_id: nodedb_types::DatabaseId,
    collection: &str,
    alias: Option<&str>,
    all_versions: bool,
) -> Result<Option<StarSide>, SqlError> {
    let Some(columns) = storage_columns_for_scope(catalog, database_id, collection, all_versions)?
    else {
        return Ok(None);
    };
    let qualifier = alias.unwrap_or(collection);
    let columns = columns
        .into_iter()
        .map(|column| OutputColumn {
            lookup_key: format!("{qualifier}.{}", column.lookup_key),
            ..column
        })
        .collect();
    // Per SQL standard, an explicit alias hides the underlying table name.
    let names = vec![qualifier.to_string()];
    Ok(Some(StarSide {
        names,
        qualifier: Some(qualifier.to_string()),
        unlisted_keys: true,
        columns,
        closed: true,
    }))
}

/// Push the star sides of a `SqlPlan::Cte`'s outer query, resolving any scan
/// that names a definition in `definitions` to that definition body's ordered
/// output schema under the outer scan's alias.
fn collect_cte_star_sides(
    outer: &SqlPlan,
    definitions: &[(String, SqlPlan)],
    overlay: &CteTypesCatalog<'_>,
    database_id: nodedb_types::DatabaseId,
    out: &mut Vec<StarSide>,
) -> Result<bool, SqlError> {
    match outer {
        SqlPlan::Join {
            left,
            right,
            join_type,
            ..
        } => {
            let left_closed = collect_cte_star_sides(left, definitions, overlay, database_id, out)?;
            if !emits_right_rows(*join_type) {
                return Ok(left_closed);
            }
            Ok(left_closed
                && collect_cte_star_sides(right, definitions, overlay, database_id, out)?)
        }
        SqlPlan::Scan {
            collection,
            alias,
            projection,
            ..
        } => {
            if let Some((_, body)) = definitions.iter().find(|(name, _)| name == collection) {
                let body_schema =
                    build_output_schema(std::slice::from_ref(body), overlay, database_id, None)?;
                if body_schema.columns.is_empty()
                    || (body_schema.is_star && !body_schema.star.expanded)
                {
                    return Ok(false);
                }
                let qualifier = alias.as_deref().unwrap_or(collection.as_str());
                let keeps_all = projection.is_empty()
                    || projection
                        .iter()
                        .all(|p| matches!(p, Projection::Star | Projection::QualifiedStar(_)));
                let columns: Vec<OutputColumn> = if keeps_all {
                    body_schema
                        .columns
                        .into_iter()
                        .map(|col| OutputColumn {
                            lookup_key: format!("{qualifier}.{}", col.display_name),
                            ..col
                        })
                        .collect()
                } else {
                    let mut cols = Vec::new();
                    for p in projection {
                        let name = match p {
                            Projection::Column(q) => q.rsplit('.').next().unwrap_or(q.as_str()),
                            Projection::Computed { alias, .. }
                            | Projection::CpComputed { alias, .. } => alias.as_str(),
                            Projection::Star | Projection::QualifiedStar(_) => continue,
                        };
                        if let Some(col) =
                            body_schema.columns.iter().find(|c| c.display_name == name)
                        {
                            cols.push(OutputColumn {
                                lookup_key: format!("{qualifier}.{}", col.display_name),
                                ..col.clone()
                            });
                        }
                    }
                    cols
                };
                out.push(StarSide {
                    names: vec![qualifier.to_string()],
                    qualifier: Some(qualifier.to_string()),
                    unlisted_keys: false,
                    columns,
                    closed: true,
                });
                return Ok(true);
            }
            collect_star_sides(outer, overlay, database_id, out)
        }
        SqlPlan::Cte(CtePlan {
            definitions: inner_defs,
            outer: inner_outer,
        }) => {
            let inner_overlay = CteTypesCatalog::build(overlay, inner_defs, database_id)?;
            collect_cte_star_sides(inner_outer, inner_defs, &inner_overlay, database_id, out)
        }
        _ => collect_star_sides(outer, overlay, database_id, out),
    }
}

/// The side of a read of one relation that accepts undeclared columns, or
/// `None` for any other plan.
///
/// Its star reads its columns from the rows, so the side is not closed. It
/// still reaches only the keys `<alias>.<column>` and shows their bare
/// names, as a star over that relation alone does.
pub(super) fn open_relation_side(
    plan: &SqlPlan,
    catalog: &dyn SqlCatalog,
    database_id: nodedb_types::DatabaseId,
) -> Result<Option<StarSide>, SqlError> {
    let Some((collection, alias)) = relation_read(plan) else {
        return Ok(None);
    };
    open_side(catalog, database_id, collection, alias).map(Some)
}

/// The open star side of `collection`, read under `alias`. Its columns are
/// the relation's declared columns, and its star reaches every key under
/// its qualifier.
fn open_side(
    catalog: &dyn SqlCatalog,
    database_id: nodedb_types::DatabaseId,
    collection: &str,
    alias: Option<&str>,
) -> Result<StarSide, SqlError> {
    let qualifier = alias.unwrap_or(collection);
    let columns = super::columns::ordered_columns_for(catalog, database_id, collection)?
        .into_iter()
        .map(|column| OutputColumn {
            lookup_key: format!("{qualifier}.{}", column.lookup_key),
            ..column
        })
        .collect();
    // Per SQL standard, an explicit alias hides the underlying table name.
    let names = vec![qualifier.to_string()];
    Ok(StarSide {
        names,
        qualifier: Some(qualifier.to_string()),
        unlisted_keys: true,
        columns,
        closed: false,
    })
}

/// The star side of `collection` read under `alias`: closed when the
/// relation accepts no undeclared column, else open.
fn relation_side(
    catalog: &dyn SqlCatalog,
    database_id: nodedb_types::DatabaseId,
    collection: &str,
    alias: Option<&str>,
) -> Result<StarSide, SqlError> {
    match stored_side(catalog, database_id, collection, alias)? {
        Some(side) => Ok(side),
        None => open_side(catalog, database_id, collection, alias),
    }
}

/// The sides of the outer rows a scalar cross join reads, left first, or
/// `None` when a side reads no single relation.
///
/// The join attaches the scalar's value to each outer row, so the star
/// lists these sides and never the value. A side that accepts undeclared
/// columns still bounds the star to the keys under its qualifier.
pub(super) fn outer_star_sides(
    plan: &SqlPlan,
    catalog: &dyn SqlCatalog,
    database_id: nodedb_types::DatabaseId,
) -> Result<Option<Vec<StarSide>>, SqlError> {
    let mut sides = Vec::new();
    Ok(push_outer_sides(plan, catalog, database_id, &mut sides)?.then_some(sides))
}

/// Push the sides of the rows `plan` emits onto `out`. Returns false when a
/// side reads no single relation.
fn push_outer_sides(
    plan: &SqlPlan,
    catalog: &dyn SqlCatalog,
    database_id: nodedb_types::DatabaseId,
    out: &mut Vec<StarSide>,
) -> Result<bool, SqlError> {
    if let SqlPlan::Join {
        left,
        right,
        join_type,
        ..
    } = plan
    {
        if !push_outer_sides(left, catalog, database_id, out)? {
            return Ok(false);
        }
        if !emits_right_rows(*join_type) {
            return Ok(true);
        }
        return push_outer_sides(right, catalog, database_id, out);
    }
    if let SqlPlan::LateralTopK(LateralTopKPlan {
        outer,
        outer_alias,
        inner_collection,
        inner_projection,
        lateral_alias,
        ..
    }) = plan
    {
        let inner = LateralInner {
            collection: inner_collection,
            projection: inner_projection,
        };
        let lateral = LateralRows {
            outer,
            outer_alias: outer_alias.as_deref(),
            inner: Some(inner),
            lateral_alias,
        };
        return push_lateral_sides(lateral, catalog, database_id, out);
    }
    if let SqlPlan::LateralLoop(LateralLoopPlan {
        outer,
        outer_alias,
        inner,
        lateral_alias,
        ..
    }) = plan
    {
        let lateral = LateralRows {
            outer,
            outer_alias: outer_alias.as_deref(),
            inner: LateralInner::of_loop(inner),
            lateral_alias,
        };
        return push_lateral_sides(lateral, catalog, database_id, out);
    }
    if collect_star_sides(plan, catalog, database_id, out)? {
        return Ok(true);
    }
    match open_relation_side(plan, catalog, database_id)? {
        Some(side) => {
            out.push(side);
            Ok(true)
        }
        None => Ok(false),
    }
}

/// The two sides of a LATERAL join's rows.
struct LateralRows<'a> {
    outer: &'a SqlPlan,
    outer_alias: Option<&'a str>,
    inner: Option<LateralInner<'a>>,
    lateral_alias: &'a str,
}

/// Push the outer side, then the inner side, of a LATERAL join's rows.
///
/// A read of one relation as the outer side writes its keys under the
/// outer alias, else the collection name. Any other outer plan writes the
/// keys its own rows carry. The inner side writes its keys under the
/// lateral alias.
fn push_lateral_sides(
    lateral: LateralRows<'_>,
    catalog: &dyn SqlCatalog,
    database_id: nodedb_types::DatabaseId,
    out: &mut Vec<StarSide>,
) -> Result<bool, SqlError> {
    let LateralRows {
        outer,
        outer_alias,
        inner,
        lateral_alias,
    } = lateral;
    if let Some(collection) = super::super::lateral::collection_name_from_plan(outer) {
        let alias = outer_alias.unwrap_or(collection.as_str());
        out.push(relation_side(
            catalog,
            database_id,
            &collection,
            Some(alias),
        )?);
    } else if !push_outer_sides(outer, catalog, database_id, out)? {
        return Ok(false);
    }
    let Some(inner) = inner else {
        return Ok(false);
    };
    let side = match projected_side(&inner, lateral_alias, catalog, database_id)? {
        Some(side) => side,
        None => open_side(catalog, database_id, inner.collection, Some(lateral_alias))?,
    };
    out.push(side);
    Ok(true)
}
