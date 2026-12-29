// SPDX-License-Identifier: BUSL-1.1

//! Per-side column types for a join's output schema.
//!
//! A join has no single source collection, so each projected column resolves
//! against the catalog of the side it came from. Two sides can carry the same
//! bare column name with different types, so the map is keyed on the
//! qualified name the executor emits (`orders.ts`). The bare name is added
//! too, and only while exactly one side claims it: an ambiguous bare name
//! stays `Text`, which every client parses.

use std::collections::HashMap;

use nodedb_sql::SqlError;
use nodedb_sql::catalog::SqlCatalog;
use nodedb_sql::types::{
    CtePlan, DocumentIndexLookupPlan, HybridSearchPlan, HybridSearchTriplePlan, JoinType,
    RangeScanPlan, RecursiveScanPlan, SqlPlan, TextSearchPlan, TimeseriesScanPlan,
};

use crate::control::server::response_shape::types::DdlColType;

use super::super::aggregate::has_star;
use super::columns::{StarSide, column_types_for};
use super::cte_types::{CatalogRef, CteTypesCatalog};
use super::star_sides::{collect_star_sides, open_relation_side, outer_star_sides};

/// One join side: the relation it reads, the alias qualifying its columns
/// in the merged row, and the relation's column types. `None` means the
/// columns are qualified by the relation name.
struct JoinSide {
    collection: String,
    alias: Option<String>,
    types: HashMap<String, DdlColType>,
}

/// Column types of every side of a join, keyed by qualified name.
///
/// Each side contributes `<alias>.<column>` and `<collection>.<column>` — a
/// projection can spell either — plus the bare `<column>` when no other side
/// declares that name with a different type. A catalog lookup error is
/// returned.
pub(super) fn join_column_types<C: SqlCatalog + ?Sized>(
    left: &SqlPlan,
    right: &SqlPlan,
    catalog: &C,
    database_id: nodedb_types::DatabaseId,
) -> Result<HashMap<String, DdlColType>, SqlError> {
    let stored = CatalogRef(catalog);
    let mut sides = Vec::new();
    collect_sides(left, &stored, database_id, &mut sides)?;
    collect_sides(right, &stored, database_id, &mut sides)?;

    let mut qualified: HashMap<String, DdlColType> = HashMap::new();
    // Bare names seen so far, and whether one side still owns the name. A
    // second side declaring the same name with a different type marks it
    // ambiguous, and an ambiguous bare name resolves to `Text`.
    let mut bare: HashMap<String, DdlColType> = HashMap::new();
    let mut ambiguous: Vec<String> = Vec::new();

    for side in &sides {
        for (column, ty) in &side.types {
            qualified.insert(format!("{}.{column}", side.collection), *ty);
            if let Some(alias) = &side.alias {
                qualified.insert(format!("{alias}.{column}"), *ty);
            }
            // `copied` ends the borrow on `bare` before the arms write to it.
            match bare.get(column).copied() {
                Some(seen) if seen == *ty => {}
                Some(_) => {
                    if !ambiguous.iter().any(|c| c == column) {
                        ambiguous.push(column.clone());
                    }
                }
                None => {
                    bare.insert(column.clone(), *ty);
                }
            }
        }
    }

    for column in &ambiguous {
        bare.insert(column.clone(), DdlColType::Text);
    }
    for (column, ty) in bare {
        qualified.entry(column).or_insert(ty);
    }
    Ok(qualified)
}

/// The relations a `*` over a join expands into, left first, or `None` when a
/// side is not a stored relation that accepts no undeclared column.
///
/// Each side lists its storage columns under the key the merged row carries:
/// `<alias>.<column>`, else `<collection>.<column>`. Each column displays its
/// bare name. A qualified star reaches a side by its alias or its collection
/// name. A catalog lookup error is returned.
///
/// A semi or anti join emits only its left side's rows, so its star lists
/// the left side alone. A scalar cross or scalar left join emits its outer
/// rows with the scalar's value attached, so its star lists the outer sides
/// alone.
pub(super) fn join_star_sides<C: SqlCatalog + ?Sized>(
    left: &SqlPlan,
    right: &SqlPlan,
    join_type: JoinType,
    catalog: &C,
    database_id: nodedb_types::DatabaseId,
) -> Result<Option<Vec<StarSide>>, SqlError> {
    let stored = CatalogRef(catalog);
    let mut sides = Vec::new();
    if matches!(join_type, JoinType::ScalarCross | JoinType::ScalarLeft) {
        // The outer rows, each with the scalar's value attached. The star
        // lists the outer sides and never the value.
        return outer_star_sides(left, &stored, database_id);
    }
    if !emits_right_rows(join_type) {
        // One relation's rows. A relation with no fixed column list still
        // names the keys its star reaches.
        if collect_star_sides(left, &stored, database_id, &mut sides)? {
            return Ok(Some(sides));
        }
        return Ok(open_relation_side(left, &stored, database_id)?.map(|side| vec![side]));
    }
    for plan in [left, right] {
        if !collect_star_sides(plan, &stored, database_id, &mut sides)? {
            return Ok(None);
        }
    }
    Ok(Some(sides))
}

/// The row key that leads a star over a semi or anti join's rows: the left
/// relation's declared key, under its qualifier. `None` for any other join
/// or left plan.
pub(super) fn join_identity<C: SqlCatalog + ?Sized>(
    left: &SqlPlan,
    join_type: JoinType,
    catalog: &C,
    database_id: nodedb_types::DatabaseId,
) -> Result<Option<String>, SqlError> {
    if emits_right_rows(join_type) {
        return Ok(None);
    }
    let Some((collection, alias)) = relation_read(left) else {
        return Ok(None);
    };
    let key = super::columns::declared_key_for(catalog, database_id, collection)?;
    Ok(key.map(|key| format!("{}.{key}", alias.unwrap_or(collection))))
}

/// The collection and alias a whole-row read of one relation reads.
pub(super) fn relation_read(plan: &SqlPlan) -> Option<(&str, Option<&str>)> {
    if let SqlPlan::Scan {
        collection,
        alias,
        projection,
        ..
    }
    | SqlPlan::PointGet {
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
    }) = plan
        && projection.is_empty()
    {
        return Some((collection.as_str(), alias.as_deref()));
    }
    None
}

/// Whether a join of `join_type` emits the fields of its right side. A
/// semi or anti join keeps or drops each left row and emits only its fields.
/// A scalar join's right field is the scalar's value, which the star does
/// not list.
pub(super) fn emits_right_rows(join_type: JoinType) -> bool {
    match join_type {
        JoinType::Inner | JoinType::Left | JoinType::Right | JoinType::Full | JoinType::Cross => {
            true
        }
        JoinType::Semi
        | JoinType::Anti
        | JoinType::AntiNullAware
        | JoinType::AntiNullAwareCorrelated
        | JoinType::ScalarCross
        | JoinType::ScalarLeft => false,
    }
}

/// Collect the scan-like leaves of one join side, each typed from `catalog`.
///
/// A nested join contributes both of its own sides. A CTE plan, which is
/// what a derived table plans to, contributes the leaves of its outer query,
/// typed against its definitions' output schemas. A plan shape with no
/// single source relation contributes none, so every column it projects
/// stays `Text`. A catalog lookup error is returned.
fn collect_sides(
    plan: &SqlPlan,
    catalog: &dyn SqlCatalog,
    database_id: nodedb_types::DatabaseId,
    out: &mut Vec<JoinSide>,
) -> Result<(), SqlError> {
    match plan {
        SqlPlan::Join { left, right, .. } => {
            collect_sides(left, catalog, database_id, out)?;
            collect_sides(right, catalog, database_id, out)?;
        }
        SqlPlan::Cte(CtePlan { definitions, outer }) => {
            let overlay = CteTypesCatalog::build(catalog, definitions, database_id)?;
            collect_sides(outer, &overlay, database_id, out)?;
        }
        // The read shapes that carry a FROM-clause alias.
        SqlPlan::Scan {
            collection, alias, ..
        }
        | SqlPlan::PointGet {
            collection, alias, ..
        }
        | SqlPlan::DocumentIndexLookup(DocumentIndexLookupPlan {
            collection, alias, ..
        })
        | SqlPlan::TimeseriesScan(TimeseriesScanPlan {
            collection, alias, ..
        }) => out.push(JoinSide {
            collection: collection.clone(),
            alias: alias.clone(),
            types: column_types_for(catalog, database_id, collection)?,
        }),
        // Reads over one collection that carry no alias slot: the merged row
        // qualifies their columns by the collection name.
        SqlPlan::RangeScan(RangeScanPlan { collection, .. })
        | SqlPlan::SpatialScan { collection, .. }
        | SqlPlan::VectorSearch { collection, .. }
        | SqlPlan::MultiVectorSearch { collection, .. }
        | SqlPlan::SparseSearch { collection, .. }
        | SqlPlan::TextSearch(TextSearchPlan { collection, .. })
        | SqlPlan::HybridSearch(HybridSearchPlan { collection, .. })
        | SqlPlan::HybridSearchTriple(HybridSearchTriplePlan { collection, .. }) => {
            out.push(JoinSide {
                collection: collection.clone(),
                alias: None,
                types: column_types_for(catalog, database_id, collection)?,
            })
        }
        SqlPlan::RecursiveScan(RecursiveScanPlan {
            collection,
            projection,
            ..
        }) if has_star(projection) => out.push(JoinSide {
            collection: collection.clone(),
            alias: None,
            types: column_types_for(catalog, database_id, collection)?,
        }),
        // No single source relation to attribute a column to: set
        // operations, aggregates, subquery bodies, lateral shapes, constant
        // and recursive-value rows, every write, and the whole array and
        // index DDL family.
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
        | SqlPlan::DropIndex { .. } => {}
    }
    Ok(())
}

#[cfg(test)]
#[path = "join_types_tests.rs"]
mod tests;
