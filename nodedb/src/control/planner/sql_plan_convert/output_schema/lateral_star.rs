// SPDX-License-Identifier: BUSL-1.1

//! The relations a `*` over a LATERAL join expands into.
//!
//! A LATERAL row merges the outer row and one inner row. The outer side's
//! keys read `<outer alias>.<column>`, or the outer collection's name when
//! no alias names it. A key that already holds a dot, as a joined outer row
//! does, keeps its name. The inner side's keys read
//! `<lateral alias>.<column>`.

use nodedb_sql::SqlError;
use nodedb_sql::catalog::SqlCatalog;
use nodedb_sql::types::{DocumentIndexLookupPlan, Projection, SqlExpr, SqlPlan};

use crate::control::server::response_shape::schema::OutputColumn;
use crate::control::server::response_shape::types::DdlColType;

use super::columns::{StarSide, storage_columns_for};
use super::cte_types::CatalogRef;
use super::star_sides::{open_side, push_outer_sides, relation_side, stored_side};

/// What a LATERAL join's inner side reads: a stored collection, through the
/// inner SELECT list.
pub(super) struct LateralInner<'a> {
    pub collection: &'a str,
    /// The read's SELECT list. A column of the read's own relation is
    /// unqualified or qualified by the side's qualifier.
    pub projection: &'a [Projection],
}

impl<'a> LateralInner<'a> {
    /// The inner side of a loop, whose inner plan is a stored read. `None`
    /// for any other inner plan.
    pub(super) fn of_loop(plan: &'a SqlPlan) -> Option<Self> {
        if let SqlPlan::Scan {
            collection,
            projection,
            ..
        }
        | SqlPlan::PointGet {
            collection,
            projection,
            ..
        }
        | SqlPlan::DocumentIndexLookup(DocumentIndexLookupPlan {
            collection,
            projection,
            ..
        }) = plan
        {
            Some(Self {
                collection,
                projection,
            })
        } else {
            None
        }
    }
}

/// The two sides of a LATERAL join's rows.
pub(super) struct LateralRows<'a> {
    pub outer: &'a SqlPlan,
    pub outer_alias: Option<&'a str>,
    pub inner: Option<LateralInner<'a>>,
    pub lateral_alias: &'a str,
}

/// Push the outer side, then the inner side, of a LATERAL join's rows.
///
/// A read of one relation as the outer side writes its keys under the
/// outer alias, else the collection name. Any other outer plan writes the
/// keys its own rows carry. The inner side writes its keys under the
/// lateral alias. Open sides remain open while closed sides keep their
/// declared column order.
pub(super) fn push_lateral_sides(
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

/// The sides of a LATERAL join, outer first, or `None` when a side reads no
/// identifiable relation. Open sides stay open while closed sides keep their
/// declared column order. A catalog lookup error is returned.
pub(super) fn lateral_star_sides<C: SqlCatalog + ?Sized>(
    outer: &SqlPlan,
    outer_alias: Option<&str>,
    inner: Option<LateralInner<'_>>,
    lateral_alias: &str,
    catalog: &C,
    database_id: nodedb_types::DatabaseId,
) -> Result<Option<Vec<StarSide>>, SqlError> {
    let stored = CatalogRef(catalog);
    let mut sides = Vec::new();
    let lateral = LateralRows {
        outer,
        outer_alias,
        inner,
        lateral_alias,
    };
    Ok(push_lateral_sides(lateral, &stored, database_id, &mut sides)?.then_some(sides))
}

/// The side a stored read exposes through its SELECT list, its keys read
/// under `lateral_alias`.
///
/// The join reads every stored field of each row. An empty list or a star
/// keeps them all. A list of columns keeps only those, each under its output
/// name, so the side lists them and no other field. A column of another
/// relation reads its own qualified key. An evaluated entry reads the key
/// the join writes its value under, and shows its alias.
pub(super) fn projected_side(
    inner: &LateralInner<'_>,
    lateral_alias: &str,
    catalog: &dyn SqlCatalog,
    database_id: nodedb_types::DatabaseId,
) -> Result<Option<StarSide>, SqlError> {
    let keeps_every_field = inner
        .projection
        .iter()
        .all(|p| matches!(p, Projection::Star | Projection::QualifiedStar(_)));
    if keeps_every_field {
        return stored_side(catalog, database_id, inner.collection, Some(lateral_alias));
    }
    let stored = storage_columns_for(catalog, database_id, inner.collection)?.unwrap_or_default();
    let type_of = |name: &str| {
        stored
            .iter()
            .find(|c| c.display_name == name)
            .map_or(DdlColType::Text, |c| c.ty)
    };
    let mut columns = Vec::with_capacity(inner.projection.len());
    for p in inner.projection {
        let (qualifier, source, shown) = match p {
            Projection::Column(qualified) => match qualified.rsplit_once('.') {
                Some((qualifier, name)) => (Some(qualifier), name, name),
                None => (None, qualified.as_str(), qualified.as_str()),
            },
            Projection::Computed {
                expr: SqlExpr::Column { table, name },
                alias,
            } => (table.as_deref(), name.as_str(), alias.as_str()),
            Projection::Computed { alias, .. } => {
                columns.push(OutputColumn {
                    display_name: crate::control::planner::computed_row_key::computed_display_name(
                        alias,
                    )
                    .into_owned(),
                    lookup_key: format!("{lateral_alias}.{alias}"),
                    ty: DdlColType::Text,
                });
                continue;
            }
            // A star beside other entries lists no closed set of columns,
            // and the planner refuses a Control-Plane entry.
            Projection::CpComputed { .. } | Projection::Star | Projection::QualifiedStar(_) => {
                return Ok(None);
            }
        };
        let (lookup_key, ty) = match qualifier {
            Some(qualifier) if qualifier != lateral_alias => {
                (format!("{qualifier}.{source}"), DdlColType::Text)
            }
            Some(_) | None => (format!("{lateral_alias}.{source}"), type_of(source)),
        };
        columns.push(OutputColumn {
            display_name: shown.to_string(),
            lookup_key,
            ty,
        });
    }
    Ok(Some(StarSide {
        names: vec![inner.collection.to_string(), lateral_alias.to_string()],
        qualifier: Some(lateral_alias.to_string()),
        unlisted_keys: false,
        columns,
        closed: true,
    }))
}
