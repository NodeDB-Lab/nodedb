// SPDX-License-Identifier: Apache-2.0

//! The inner side of a LATERAL join that scans its collection by name.

use sqlparser::ast;

use super::inner_order::inner_order_by;
use super::inner_projection::{evaluated_reads_outer, inner_projection};
use super::subquery::{extract_inner_alias, extract_inner_collection};
use crate::error::{Result, SqlError};
use crate::resolver::columns::{ResolvedTable, TableScope};
use crate::temporal::{TemporalScope, ValidTime};
use crate::types::*;
use nodedb_types::SystemTimeScope;

/// Refuse a top-k or loop inner side the join cannot read at the statement's
/// cut.
///
/// The Data Plane runs a document scan of that side by collection name, once
/// per outer row, at the statement's system time and at no valid time.
///
/// - No collection holds a CTE's or a derived table's rows.
/// - A document scan finds no row of a collection on another engine.
/// - `AS OF VALID TIME` applies to the outer side only.
/// - `AS OF SYSTEM TIME NULL` reads every version, which is no one cut.
pub(super) fn check_by_name_inner_side(
    catalog: &dyn SqlCatalog,
    temporal: TemporalScope,
    inner_collection: &str,
) -> Result<()> {
    if catalog.is_statement_relation(inner_collection) {
        return Err(SqlError::Unsupported {
            detail: format!(
                "LATERAL reads its inner relation by collection name, and '{inner_collection}' \
                 is a CTE or derived table; name a stored collection inside LATERAL"
            ),
        });
    }
    if let Some(info) =
        catalog.resolve_relation(nodedb_types::DatabaseId::DEFAULT, inner_collection)?
    {
        match info.engine {
            EngineType::DocumentSchemaless | EngineType::DocumentStrict => {}
            EngineType::KeyValue
            | EngineType::Columnar
            | EngineType::Timeseries
            | EngineType::Spatial
            | EngineType::Array
            | EngineType::ContinuousAggregate
            | EngineType::StreamingMaterializedView => {
                return Err(SqlError::Unsupported {
                    detail: format!(
                        "LATERAL with LIMIT or a non-equality correlation scans its inner \
                         relation as documents, and '{inner_collection}' is on the {:?} engine; \
                         name a document collection inside LATERAL",
                        info.engine
                    ),
                });
            }
        }
    }
    if !matches!(temporal.valid_time, ValidTime::Any) {
        return Err(SqlError::Unsupported {
            detail: format!(
                "LATERAL on '{inner_collection}' cannot read FOR VALID_TIME / AS OF VALID TIME: \
                 the inner scan reads no valid time; filter the valid-time columns in WHERE"
            ),
        });
    }
    match temporal.system_time {
        SystemTimeScope::Current
        | SystemTimeScope::AsOf(_)
        | SystemTimeScope::Pinned { .. }
        | SystemTimeScope::TxnSnapshot { .. } => Ok(()),
        SystemTimeScope::AllVersions => Err(SqlError::Unsupported {
            detail: format!(
                "LATERAL on '{inner_collection}' cannot read AS OF SYSTEM TIME NULL: the join \
                 reads one state of each side; name a system time"
            ),
        }),
    }
}

/// Parameters for [`build_inner_scan`].
pub(super) struct InnerScanArgs<'a> {
    pub select: &'a sqlparser::ast::Select,
    pub subquery: &'a ast::Query,
    pub residual_where: Option<ast::Expr>,
    pub lateral_alias: &'a str,
    pub catalog: &'a dyn SqlCatalog,
    pub temporal: TemporalScope,
    pub outer_scope: &'a TableScope,
    /// The subquery's LIMIT. `None` reads every matching inner row, and the
    /// scan then takes no ORDER BY either.
    pub limit: Option<usize>,
}

/// The inner scan of a LATERAL join.
pub(super) struct InnerScan {
    pub plan: SqlPlan,
    /// Whether an evaluated inner entry reads an outer column.
    pub reads_outer: bool,
}

/// Build the inner `SqlPlan::Scan` for a LATERAL join.
///
/// The scan carries the residual WHERE as filters. Correlated non-equi
/// predicates survive as column-vs-column comparisons and lower to
/// runtime-bound `*Column` filters downstream. The executor binds the outer
/// operand per outer row. With a LIMIT the scan also carries the subquery's
/// ORDER BY.
pub(super) fn build_inner_scan(args: InnerScanArgs<'_>) -> Result<InnerScan> {
    let InnerScanArgs {
        select,
        subquery,
        residual_where,
        lateral_alias,
        catalog,
        temporal,
        outer_scope,
        limit,
    } = args;
    let inner_collection = extract_inner_collection(select)?;
    let inner_alias = extract_inner_alias(select)?;
    let inner_info = catalog
        .resolve_relation(nodedb_types::DatabaseId::DEFAULT, &inner_collection)?
        .ok_or_else(|| SqlError::UnknownTable {
            name: inner_collection.clone(),
        })?;
    temporal.require_bitemporal(&inner_collection, inner_info.bitemporal)?;
    // A correlated residual predicate names the outer relation, so the inner
    // scope nests inside it.
    // An alias hides the collection name, so a reference by that name reads
    // an outer relation.
    let names = [inner_alias.as_deref().unwrap_or(inner_collection.as_str())];
    let inner_scope = TableScope::single(ResolvedTable {
        name: inner_collection.clone(),
        alias: inner_alias.clone(),
        info: inner_info.clone(),
    })?
    .nested_in(outer_scope.clone());
    let filters = match &residual_where {
        Some(expr) => crate::planner::select::convert_where_to_filters_with_catalog(
            expr,
            &inner_scope,
            catalog,
        )?,
        None => Vec::new(),
    };
    // The inner SELECT list names the columns `x.*` lists. A join or loop
    // scans the inner collection by name, so it reads every stored field
    // and the list narrows only the lateral relation's columns.
    let projection = inner_projection(select, &inner_scope, &names)?;
    let sort_keys = match limit {
        Some(_) => inner_order_by(subquery, &inner_scope, &projection, &names)?,
        None => Vec::new(),
    };
    let reads_outer = evaluated_reads_outer(&projection);
    // The lateral subquery's output relation is named by the LATERAL alias, and
    // the inner table alias is private to the subquery. Downstream the scan
    // alias qualifies the inner columns on a merged join row, so it carries the
    // LATERAL alias and `x.a` resolves the way `LateralLoop` and `LateralTopK`
    // already name their inner columns.
    let plan = SqlPlan::Scan {
        collection: inner_collection,
        alias: Some(lateral_alias.to_string()),
        engine: inner_info.engine,
        filters,
        projection,
        sort_keys,
        limit,
        offset: 0,
        distinct: false,
        window_functions: Vec::new(),
        temporal,
    };
    Ok(InnerScan { plan, reads_outer })
}
