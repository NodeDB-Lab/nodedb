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
    Projection, RangeScanPlan, RecursiveScanPlan, SqlPlan, TextSearchPlan, TimeseriesScanPlan,
};

use crate::control::server::response_shape::schema::OutputColumn;
use crate::control::server::response_shape::types::DdlColType;

use super::columns::{StarSide, column_types_for, storage_columns_for};
use super::cte_types::{CatalogRef, CteTypesCatalog};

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
/// the left side alone.
pub(super) fn join_star_sides<C: SqlCatalog + ?Sized>(
    left: &SqlPlan,
    right: &SqlPlan,
    join_type: JoinType,
    catalog: &C,
    database_id: nodedb_types::DatabaseId,
) -> Result<Option<Vec<StarSide>>, SqlError> {
    let stored = CatalogRef(catalog);
    let mut sides = Vec::new();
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

/// The side of a read of one relation that accepts undeclared columns, or
/// `None` for any other plan.
///
/// Its star reads its columns from the rows, so the side is not closed. It
/// still reaches only the keys `<alias>.<column>` and shows their bare
/// names, as a star over that relation alone does.
fn open_relation_side(
    plan: &SqlPlan,
    catalog: &dyn SqlCatalog,
    database_id: nodedb_types::DatabaseId,
) -> Result<Option<StarSide>, SqlError> {
    let Some((collection, alias)) = relation_read(plan) else {
        return Ok(None);
    };
    let qualifier = alias.unwrap_or(collection);
    let columns = super::columns::ordered_columns_for(catalog, database_id, collection)?
        .into_iter()
        .map(|column| OutputColumn {
            lookup_key: format!("{qualifier}.{}", column.lookup_key),
            ..column
        })
        .collect();
    let mut names = vec![collection.to_string()];
    names.extend(alias.map(str::to_string));
    Ok(Some(StarSide {
        names,
        qualifier: Some(qualifier.to_string()),
        unlisted_keys: true,
        columns,
        closed: false,
    }))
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
fn relation_read(plan: &SqlPlan) -> Option<(&str, Option<&str>)> {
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
pub(super) fn emits_right_rows(join_type: JoinType) -> bool {
    match join_type {
        JoinType::Inner | JoinType::Left | JoinType::Right | JoinType::Full | JoinType::Cross => {
            true
        }
        JoinType::Semi | JoinType::Anti | JoinType::AntiNullAware => false,
    }
}

/// Push the closed stored leaves of one join side onto `out`. Returns false
/// when the side holds any other leaf.
pub(super) fn collect_star_sides(
    plan: &SqlPlan,
    catalog: &dyn SqlCatalog,
    database_id: nodedb_types::DatabaseId,
    out: &mut Vec<StarSide>,
) -> Result<bool, SqlError> {
    let (collection, alias, projection): (&String, Option<&str>, &[Projection]) = match plan {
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
        }) => (collection, alias.as_deref(), projection),
        SqlPlan::RangeScan(RangeScanPlan { collection, .. })
        | SqlPlan::TimeseriesScan(TimeseriesScanPlan { collection, .. })
        | SqlPlan::SpatialScan { collection, .. }
        | SqlPlan::VectorSearch { collection, .. }
        | SqlPlan::MultiVectorSearch { collection, .. }
        | SqlPlan::SparseSearch { collection, .. }
        | SqlPlan::TextSearch(TextSearchPlan { collection, .. })
        | SqlPlan::HybridSearch(HybridSearchPlan { collection, .. })
        | SqlPlan::HybridSearchTriple(HybridSearchTriplePlan { collection, .. })
        | SqlPlan::RecursiveScan(RecursiveScanPlan { collection, .. }) => (collection, None, &[]),
        // A derived table's rows carry the keys its body emits, which need
        // not be the names the body announces. Every other plan reads no
        // single stored relation.
        SqlPlan::Cte(_)
        | SqlPlan::ConstantResult { .. }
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
        stored_side(catalog, database_id, collection, alias)?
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
    let Some(columns) = storage_columns_for(catalog, database_id, collection)? else {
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
    let mut names = vec![collection.to_string()];
    if let Some(alias) = alias {
        names.push(alias.to_string());
    }
    Ok(Some(StarSide {
        names,
        qualifier: Some(qualifier.to_string()),
        unlisted_keys: true,
        columns,
        closed: true,
    }))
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
        // The three read shapes that carry a FROM-clause alias.
        SqlPlan::Scan {
            collection, alias, ..
        }
        | SqlPlan::PointGet {
            collection, alias, ..
        }
        | SqlPlan::DocumentIndexLookup(DocumentIndexLookupPlan {
            collection, alias, ..
        }) => out.push(JoinSide {
            collection: collection.clone(),
            alias: alias.clone(),
            types: column_types_for(catalog, database_id, collection)?,
        }),
        // Reads over one collection that carry no alias slot: the merged row
        // qualifies their columns by the collection name.
        SqlPlan::RangeScan(RangeScanPlan { collection, .. })
        | SqlPlan::TimeseriesScan(TimeseriesScanPlan { collection, .. })
        | SqlPlan::SpatialScan { collection, .. }
        | SqlPlan::VectorSearch { collection, .. }
        | SqlPlan::MultiVectorSearch { collection, .. }
        | SqlPlan::SparseSearch { collection, .. }
        | SqlPlan::TextSearch(TextSearchPlan { collection, .. })
        | SqlPlan::HybridSearch(HybridSearchPlan { collection, .. })
        | SqlPlan::HybridSearchTriple(HybridSearchTriplePlan { collection, .. })
        | SqlPlan::RecursiveScan(RecursiveScanPlan { collection, .. }) => out.push(JoinSide {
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
mod tests {
    use super::*;
    use nodedb_sql::types::collection::ColumnInfo;
    use nodedb_sql::types::query::EngineType;
    use nodedb_sql::types_expr::SqlDataType;

    /// Two collections whose `id` columns differ in type, plus a `ts`
    /// declared only on `events`.
    struct TwoSideCatalog;

    fn column(name: &str, ty: SqlDataType) -> ColumnInfo {
        ColumnInfo {
            name: name.to_string(),
            data_type: ty,
            nullable: true,
            is_primary_key: false,
            default: None,
            raw_type: None,
            int_width: None,
            float_width: None,
        }
    }

    impl SqlCatalog for TwoSideCatalog {
        fn get_collection(
            &self,
            _database_id: nodedb_types::DatabaseId,
            name: &str,
        ) -> Result<Option<nodedb_sql::types::CollectionInfo>, nodedb_sql::catalog::SqlCatalogError>
        {
            let columns = match name {
                "events" => vec![
                    column("ts", SqlDataType::Timestamp),
                    column("id", SqlDataType::Int64),
                ],
                "hosts" => vec![column("id", SqlDataType::String)],
                _ => return Ok(None),
            };
            Ok(Some(nodedb_sql::types::CollectionInfo {
                name: name.to_string(),
                engine: EngineType::DocumentStrict,
                columns,
                primary_key: None,
                has_auto_tier: false,
                indexes: Vec::new(),
                bitemporal: false,
                primary: nodedb_types::PrimaryEngine::Document,
                vector_primary: None,
                partition_strategy: nodedb_types::PartitionStrategy::CollectionHomed,
                open_schema: nodedb_sql::types::CollectionInfo::open_schema_for(
                    EngineType::DocumentStrict,
                ),
                text_indexes: None,
            }))
        }
    }

    fn scan(collection: &str, alias: Option<&str>) -> SqlPlan {
        SqlPlan::Scan {
            collection: collection.to_string(),
            alias: alias.map(str::to_string),
            engine: EngineType::DocumentStrict,
            filters: Vec::new(),
            projection: Vec::new(),
            sort_keys: Vec::new(),
            limit: None,
            offset: 0,
            distinct: false,
            window_functions: Vec::new(),
            temporal: nodedb_sql::temporal::TemporalScope::default(),
        }
    }

    /// A column declared on one side only keeps that side's catalog type,
    /// under both its qualified and its bare name.
    #[test]
    fn a_column_unique_to_one_side_keeps_its_type() {
        let types = join_column_types(
            &scan("events", None),
            &scan("hosts", None),
            &TwoSideCatalog,
            nodedb_types::DatabaseId::DEFAULT,
        )
        .expect("types derive");
        assert_eq!(types.get("events.ts"), Some(&DdlColType::Timestamp));
        assert_eq!(types.get("ts"), Some(&DdlColType::Timestamp));
    }

    /// An alias qualifies the same columns the collection name does.
    #[test]
    fn an_alias_names_the_same_side() {
        let types = join_column_types(
            &scan("events", Some("e")),
            &scan("hosts", None),
            &TwoSideCatalog,
            nodedb_types::DatabaseId::DEFAULT,
        )
        .expect("types derive");
        assert_eq!(types.get("e.ts"), Some(&DdlColType::Timestamp));
        assert_eq!(types.get("events.ts"), Some(&DdlColType::Timestamp));
    }

    /// A bare name two sides declare with different types cannot be
    /// attributed, so it stays `Text` while the qualified names keep theirs.
    #[test]
    fn an_ambiguous_bare_name_stays_text() {
        let types = join_column_types(
            &scan("events", None),
            &scan("hosts", None),
            &TwoSideCatalog,
            nodedb_types::DatabaseId::DEFAULT,
        )
        .expect("types derive");
        assert_eq!(types.get("id"), Some(&DdlColType::Text));
        assert_eq!(types.get("events.id"), Some(&DdlColType::Int8));
        assert_eq!(types.get("hosts.id"), Some(&DdlColType::Text));
    }

    /// A derived side plans to a one-definition CTE. Its columns carry the
    /// types the body announces, under the derived alias.
    #[test]
    fn a_derived_side_takes_its_body_types() {
        let body = SqlPlan::Scan {
            collection: "events".to_string(),
            alias: None,
            engine: EngineType::DocumentStrict,
            filters: Vec::new(),
            projection: vec![
                nodedb_sql::types::query::Projection::Column("ts".to_string()),
                nodedb_sql::types::query::Projection::Computed {
                    expr: nodedb_sql::types_expr::SqlExpr::Column {
                        table: None,
                        name: "id".to_string(),
                    },
                    alias: "event_id".to_string(),
                },
            ],
            sort_keys: Vec::new(),
            limit: None,
            offset: 0,
            distinct: false,
            window_functions: Vec::new(),
            temporal: nodedb_sql::temporal::TemporalScope::default(),
        };
        let derived = SqlPlan::Cte(CtePlan {
            definitions: vec![("d".to_string(), body)],
            outer: Box::new(scan("d", Some("d"))),
        });
        let types = join_column_types(
            &scan("hosts", Some("h")),
            &derived,
            &TwoSideCatalog,
            nodedb_types::DatabaseId::DEFAULT,
        )
        .expect("types derive");
        assert_eq!(types.get("d.ts"), Some(&DdlColType::Timestamp));
        assert_eq!(types.get("d.event_id"), Some(&DdlColType::Int8));
        assert_eq!(types.get("h.id"), Some(&DdlColType::Text));
    }
}
