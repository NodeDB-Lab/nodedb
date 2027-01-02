// SPDX-License-Identifier: BUSL-1.1

//! The column positions of each set-operation branch.
//!
//! `UNION`, `INTERSECT` and `EXCEPT` compare rows by column position. Each
//! branch's positions are the row keys of its output columns in SELECT-list
//! order, read from the same output schema the response announces.
//!
//! A `*` expands into its source's declared column order when that order is
//! known:
//!
//! - A collection that accepts no undeclared column (strict, columnar,
//!   timeseries, KV, continuous aggregate) expands into its declared columns.
//! - A derived table or CTE expands into its body's output columns, when the
//!   body's own positions are known by this same rule.
//! - A `*` or `t.*` over a join expands into the columns of each side it
//!   reaches, when every such side accepts no undeclared column.
//!
//! A `*` over a schemaless source has no positional order: its rows carry
//! whatever fields were stored. Such a branch declares no positions, and the
//! merge compares by column name instead (see `set_op_merge::row_key`). A `*`
//! over any other source with no single declared order counts as schemaless
//! too.

use std::borrow::Cow;

use nodedb_sql::SqlError;
use nodedb_sql::catalog::{SqlCatalog, SqlCatalogError};
use nodedb_sql::types::{
    CollectionInfo, CtePlan, DocumentIndexLookupPlan, HybridSearchPlan, HybridSearchTriplePlan,
    JoinType, RangeScanPlan, RecursiveScanPlan, SqlPlan, TextSearchPlan, TimeseriesScanPlan,
};

use super::build::{build_output_schema, whole_row_schema};
use super::cte_types::{CteTypesCatalog, runnable_branch};
use crate::control::planner::computed_row_key::computed_display_name;
use crate::control::server::response_shape::schema::{CpComputedColumn, OutputSchema};

/// A catalog that resolves no collection, for a converter that holds no
/// catalog. Every `*` it sees is schemaless.
pub struct NoCollectionCatalog;

impl SqlCatalog for NoCollectionCatalog {
    fn get_collection(
        &self,
        _database_id: nodedb_types::DatabaseId,
        _name: &str,
    ) -> Result<Option<CollectionInfo>, SqlCatalogError> {
        Ok(None)
    }
}

/// What a set operation reads from one of its branches.
pub struct SetOpBranch<'p> {
    /// The branch as it runs.
    pub plan: Cow<'p, SqlPlan>,
    /// The row keys of the output columns in position order. Empty for a
    /// branch whose `*` reads a schemaless source: it declares no positions.
    pub columns: Vec<String>,
    /// The columns the SELECT list names beside a `*` with no positions.
    pub beside_star: Vec<String>,
    /// The Control-Plane computed columns of the SELECT list, in its order.
    pub computed: Vec<CpComputedColumn>,
    /// What a branch shows that returns the whole rows of a join with a
    /// schemaless side. Those rows keep each field under `relation.column`.
    /// `None` for every other branch.
    pub join_sides: Option<JoinRows>,
}

/// The whole rows of a join, as a branch shows them. Two branches pair when
/// these are equal.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct JoinRows {
    /// The joined relations in SELECT-list order.
    sides: Vec<String>,
    /// The row keys of the computed entries beside the stars, in order.
    beside: Vec<String>,
}

/// `branch` as a set operation reads it. A catalog lookup error is returned.
///
/// A star of one schemaless join side beside a column of the same name is
/// refused: with no positions the operation pairs such rows by name, and one
/// name holds one of the two values. A branch of stars alone over every side
/// keeps its rows, and [`check_join_sides`] decides if the branches pair.
pub fn set_op_branch<'p>(
    branch: &'p SqlPlan,
    catalog: &dyn SqlCatalog,
    database_id: nodedb_types::DatabaseId,
) -> Result<SetOpBranch<'p>, SqlError> {
    let (plan, schema) = runnable_branch(catalog, branch, database_id)?;
    let ordered = positions_known(branch, &schema, catalog, database_id)?;
    let join_sides = if !ordered && !holds_one_name_per_column(&plan, &schema) {
        Some(whole_join_sides(&plan, &schema).ok_or_else(unpaired_join_star)?)
    } else {
        None
    };
    let (columns, beside_star) = if ordered {
        let keys = schema.columns.into_iter().map(|c| c.lookup_key);
        (keys.collect(), Vec::new())
    } else {
        let starred = |index: &usize| schema.star.spans.iter().any(|s| s.columns.contains(index));
        let named = schema.columns.iter().enumerate();
        let named = named.filter(|(index, _)| !starred(index));
        (
            Vec::new(),
            named.map(|(_, c)| c.lookup_key.clone()).collect(),
        )
    };
    Ok(SetOpBranch {
        plan,
        columns,
        beside_star,
        computed: schema.cp_computed,
        join_sides,
    })
}

fn unpaired_join_star() -> SqlError {
    SqlError::FeatureNotSupported {
        detail: "a UNION, INTERSECT or EXCEPT branch selects `t.*` of a schemaless relation \
                 beside another column of the same name. List the columns by name"
            .into(),
    }
}

/// The joined relations `plan` shows, and the computed entries beside them.
/// `None` unless its stars show every joined relation once.
///
/// With every relation shown, the rows hold no column that the branch leaves
/// out. An entry beside the stars has a key of its own, so it is computed and
/// shares its name with no column of a star.
fn whole_join_sides(plan: &SqlPlan, schema: &OutputSchema) -> Option<JoinRows> {
    let starred = |index: &usize| {
        let mut spans = schema.star.spans.iter();
        spans.any(|span| span.columns.contains(index))
    };
    let (shown, entries): (Vec<_>, Vec<_>) = schema
        .columns
        .iter()
        .enumerate()
        .partition(|(index, _)| starred(index));
    let mut beside: Vec<String> = Vec::with_capacity(entries.len());
    for (_, entry) in entries {
        let name = &entry.display_name;
        let taken = shown.iter().any(|(_, column)| column.display_name == *name)
            || beside.contains(&entry.lookup_key);
        // A computed entry is keyed by its alias, or by the internal key that
        // shows it. A renamed column is keyed by its source.
        if taken || computed_display_name(&entry.lookup_key) != name.as_str() {
            return None;
        }
        beside.push(entry.lookup_key.clone());
    }
    let sides = schema.star.spans.iter().flat_map(|span| &span.sides);
    let sides: Vec<String> = sides
        .map(|side| side.qualifier.clone())
        .collect::<Option<_>>()?;
    let each_once = sides
        .iter()
        .enumerate()
        .all(|(index, side)| !sides[..index].contains(side));
    (each_once && joined_relations(plan) == Some(sides.len())).then_some(JoinRows { sides, beside })
}

/// How many relations of a FROM clause `plan` joins. `None` when the join
/// reads a subquery of another clause, or a LATERAL one.
fn joined_relations(plan: &SqlPlan) -> Option<usize> {
    match plan {
        SqlPlan::Join {
            left,
            right,
            join_type:
                JoinType::Inner | JoinType::Left | JoinType::Right | JoinType::Full | JoinType::Cross,
            ..
        } => Some(joined_relations(left)? + joined_relations(right)?),
        SqlPlan::Join { .. } | SqlPlan::LateralTopK(_) | SqlPlan::LateralLoop(_) => None,
        SqlPlan::Subquery { input, .. } if matches!(**input, SqlPlan::Join { .. }) => {
            joined_relations(input)
        }
        _ => Some(1),
    }
}

/// Refuse branches that return whole join rows and do not pair.
///
/// Such rows pair by `relation.column`, so every branch shows the same
/// relations in the same order. `nested` refuses the rows for a reader that
/// takes them by key and has no name for the relation: a tail of the operation
/// itself, or another set operation.
pub fn check_join_sides(sides: &[Option<JoinRows>], nested: bool) -> Result<(), SqlError> {
    if sides.iter().all(Option::is_none) {
        return Ok(());
    }
    let pairs = sides.iter().all(|other| other == &sides[0]);
    if nested || !pairs {
        return Err(unpaired_join_star());
    }
    Ok(())
}

/// Whether the columns of `schema`, the schema of `branch`, stand in SELECT
/// list order. A `*` over a schemaless source has no order.
pub(super) fn positions_known(
    branch: &SqlPlan,
    schema: &OutputSchema,
    catalog: &dyn SqlCatalog,
    database_id: nodedb_types::DatabaseId,
) -> Result<bool, SqlError> {
    Ok(!schema.is_star
        || schema.star.expanded
        || star_order_known(branch, catalog, database_id, &[])?)
}

/// Whether the rows of `plan`, a branch over a join, key each output column
/// by its own name. A branch over one relation always does.
fn holds_one_name_per_column(plan: &SqlPlan, schema: &OutputSchema) -> bool {
    let joined = match plan {
        SqlPlan::Join { .. } => true,
        SqlPlan::Subquery { input, .. } => matches!(input.as_ref(), SqlPlan::Join { .. }),
        _ => false,
    };
    !joined
        || schema
            .columns
            .iter()
            .all(|c| c.lookup_key == c.display_name)
}

/// Whether the `*` of `plan` expands into a known column order. `ctes`
/// holds, for each CTE definition in scope, whether its body's order is
/// known.
fn star_order_known(
    plan: &SqlPlan,
    catalog: &dyn SqlCatalog,
    database_id: nodedb_types::DatabaseId,
    ctes: &[(String, bool)],
) -> Result<bool, SqlError> {
    if let Some(collection) = star_source(plan) {
        if let Some((_, known)) = ctes.iter().rev().find(|(name, _)| name == collection) {
            return Ok(*known);
        }
        return Ok(catalog
            .get_collection(database_id, collection)?
            .is_some_and(|info| !info.open_schema && !info.columns.is_empty()));
    }
    match plan {
        // A derived table's `*` reads its body's announced columns.
        SqlPlan::Subquery { input, .. } => body_order_known(input, catalog, database_id, ctes),
        SqlPlan::Cte(CtePlan { definitions, outer }) => {
            let mut scope = ctes.to_vec();
            for (index, (name, body)) in definitions.iter().enumerate() {
                // A definition reads only the definitions before it.
                let earlier = CteTypesCatalog::build(catalog, &definitions[..index], database_id)?;
                let known = body_order_known(body, &earlier, database_id, &scope)?;
                scope.push((name.clone(), known));
            }
            let overlay = CteTypesCatalog::build(catalog, definitions, database_id)?;
            star_order_known(outer, &overlay, database_id, &scope)
        }
        // A set operation announces its first branch's columns.
        SqlPlan::Union { inputs, .. } => match inputs.first() {
            Some(first) => star_order_known(first, catalog, database_id, ctes),
            None => Ok(false),
        },
        SqlPlan::Intersect { left, .. } | SqlPlan::Except { left, .. } => {
            star_order_known(left, catalog, database_id, ctes)
        }
        // No other plan has a declared column order for a `*` to expand into.
        // A join's comes from its schema's star layout.
        _ => Ok(false),
    }
}

/// Whether every column of `body`'s output has a known position. A read with
/// no SELECT list keeps every stored field, as a star over its source does.
fn body_order_known(
    body: &SqlPlan,
    catalog: &dyn SqlCatalog,
    database_id: nodedb_types::DatabaseId,
    ctes: &[(String, bool)],
) -> Result<bool, SqlError> {
    if let Some(rows) = whole_row_schema(body, catalog, database_id)? {
        return Ok(rows.star.expanded || star_order_known(body, catalog, database_id, ctes)?);
    }
    let schema = build_output_schema(std::slice::from_ref(body), catalog, database_id, None)?;
    Ok(!schema.is_star || star_order_known(body, catalog, database_id, ctes)?)
}

/// The collection a single-relation read plan's `*` expands against.
pub(super) fn star_source(plan: &SqlPlan) -> Option<&str> {
    match plan {
        SqlPlan::Scan { collection, .. }
        | SqlPlan::DocumentIndexLookup(DocumentIndexLookupPlan { collection, .. })
        | SqlPlan::SpatialScan { collection, .. }
        | SqlPlan::TimeseriesScan(TimeseriesScanPlan { collection, .. })
        | SqlPlan::PointGet { collection, .. }
        | SqlPlan::RangeScan(RangeScanPlan { collection, .. })
        | SqlPlan::RecursiveScan(RecursiveScanPlan { collection, .. })
        | SqlPlan::VectorSearch { collection, .. }
        | SqlPlan::MultiVectorSearch { collection, .. }
        | SqlPlan::SparseSearch { collection, .. }
        | SqlPlan::TextSearch(TextSearchPlan { collection, .. })
        | SqlPlan::HybridSearch(HybridSearchPlan { collection, .. })
        | SqlPlan::HybridSearchTriple(HybridSearchTriplePlan { collection, .. }) => {
            Some(collection.as_str())
        }
        _ => None,
    }
}

/// Refuse a named column beside a schemaless `*` that another branch does not
/// name. With no positions the rows pair by name, so such a column would read
/// NULL in the other branch and its value there would be lost.
///
/// `beside_star` and `columns` hold one entry per branch, in step.
pub fn check_set_op_names(
    beside_star: &[Vec<String>],
    columns: &[Vec<String>],
) -> Result<(), SqlError> {
    let bare = |key: &str| key.rsplit('.').next().unwrap_or(key).to_string();
    for name in beside_star.iter().flatten().map(|key| bare(key)) {
        if columns
            .iter()
            .any(|branch| !branch.is_empty() && branch.iter().all(|key| bare(key) != name))
        {
            return Err(SqlError::FeatureNotSupported {
                detail: format!(
                    "column '{name}' stands beside the `*` of a schemaless relation in a UNION, \
                     INTERSECT or EXCEPT, and another branch has no column of that name. List \
                     the columns of each branch by name"
                ),
            });
        }
    }
    Ok(())
}

/// Refuse branches whose declared column counts differ, as SQL does.
/// A schemaless `*` branch declares no count and is not compared.
pub fn check_set_op_arity(columns: &[Vec<String>]) -> Result<(), SqlError> {
    let mut declared = columns.iter().filter(|c| !c.is_empty()).map(Vec::len);
    let Some(first) = declared.next() else {
        return Ok(());
    };
    if declared.any(|count| count != first) {
        return Err(SqlError::Arity {
            detail: "each UNION / INTERSECT / EXCEPT query must have the same number of columns"
                .to_string(),
        });
    }
    Ok(())
}

#[cfg(test)]
#[path = "set_op_columns_tests.rs"]
mod tests;
