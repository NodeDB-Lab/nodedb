// SPDX-License-Identifier: Apache-2.0

//! A derived table as a JOIN side: `JOIN (SELECT ...) AS b ON ...`, on
//! either side of any join, including the FROM side of a multi-way join.
//!
//! The side is the subquery's plan, named by its alias. It is planned as a
//! one-definition CTE whose outer query is a scan of the alias:
//! `Cte { definitions: [(b, body)], outer: Scan { collection: b, alias: b } }`.
//! The scan keeps the alias, which is the qualifier of the side's columns
//! in the joined row, and the CTE lowering embeds the body's rows as the
//! join input.

use sqlparser::ast;

use crate::error::{Result, SqlError};
use crate::functions::registry::FunctionRegistry;
use crate::planner::select::body_under_column_list;
use crate::resolver::columns::TableScope;
use crate::types::*;

/// The join side a non-LATERAL derived table plans to, or `None` when
/// `factor` is not a derived table.
///
/// A derived table needs an alias, as in PostgreSQL. A reference to another
/// relation of the same FROM clause is refused when the scope is resolved,
/// before this runs.
pub(super) fn plan_derived_side(
    factor: &ast::TableFactor,
    scope: &TableScope,
    catalog: &dyn SqlCatalog,
    functions: &FunctionRegistry,
    temporal: crate::TemporalScope,
) -> Result<Option<SqlPlan>> {
    let ast::TableFactor::Derived {
        lateral: false,
        subquery,
        alias,
        ..
    } = factor
    else {
        return Ok(None);
    };
    derived_body_side(
        alias.as_ref(),
        subquery,
        scope,
        catalog,
        functions,
        temporal,
        || crate::planner::select::plan_query(subquery, catalog, functions, temporal),
    )
    .map(Some)
}

/// The join side a `RIGHT` or `FULL JOIN LATERAL` plans to. `None` when
/// `factor` is not a LATERAL derived table.
///
/// PostgreSQL takes such a subquery as a plain derived table when it reads
/// no relation before it. `left_names` are the names those relations go by.
/// A subquery that reads one is SQLSTATE `42P10`, as in PostgreSQL: the
/// combined join type must be INNER or LEFT for a LATERAL reference.
pub(super) fn plan_right_lateral_side(
    factor: &ast::TableFactor,
    scope: &TableScope,
    left_names: &[String],
    catalog: &dyn SqlCatalog,
    functions: &FunctionRegistry,
    temporal: crate::TemporalScope,
) -> Result<Option<SqlPlan>> {
    let ast::TableFactor::Derived {
        lateral: true,
        subquery,
        alias,
        ..
    } = factor
    else {
        return Ok(None);
    };
    // The body plans on its own, so a reference to a relation before it
    // fails to resolve there.
    derived_body_side(
        alias.as_ref(),
        subquery,
        scope,
        catalog,
        functions,
        temporal,
        || {
            crate::planner::select::plan_query(subquery, catalog, functions, temporal)
                .map_err(|error| refuse_lateral_reference(error, left_names, scope))
        },
    )
    .map(Some)
}

/// The refusal for a reference to a relation before a RIGHT or FULL LATERAL
/// subquery, when `error` is the failure to resolve one. Any other error
/// passes through unchanged.
///
/// A qualified reference fails as an unknown relation. A bare one fails as
/// an unknown column of the subquery's own relation. It names the earlier
/// relation that declares the column, else the one that accepts any name.
fn refuse_lateral_reference(
    error: SqlError,
    left_names: &[String],
    scope: &TableScope,
) -> SqlError {
    if let SqlError::UnknownTable { name } = &error
        && left_names.contains(name)
    {
        return lateral_reference(name);
    }
    if let SqlError::UnknownColumn { column, .. } = &error
        && let Some(name) = left_names
            .iter()
            .find(|name| scope.declared_column(Some(name.as_str()), column).is_some())
            .or_else(|| {
                left_names
                    .iter()
                    .find(|name| scope.relation_resolves(name, column))
            })
    {
        return lateral_reference(name);
    }
    error
}

/// PostgreSQL's refusal of a LATERAL reference to `table` under a RIGHT or
/// FULL join.
fn lateral_reference(table: &str) -> SqlError {
    SqlError::InvalidColumnReference {
        detail: format!("invalid reference to FROM-clause entry for table \"{table}\""),
        secondary: Some(
            "The combined JOIN type must be INNER or LEFT for a LATERAL reference.".into(),
        ),
    }
}

/// The join side the derived table named `alias` plans to. `body` plans the
/// table's `subquery`.
fn derived_body_side(
    alias: Option<&ast::TableAlias>,
    subquery: &ast::Query,
    scope: &TableScope,
    catalog: &dyn SqlCatalog,
    functions: &FunctionRegistry,
    temporal: crate::TemporalScope,
    body: impl FnOnce() -> Result<SqlPlan>,
) -> Result<SqlPlan> {
    let alias = alias.ok_or_else(|| SqlError::Unsupported {
        detail: "a subquery in a JOIN must have an alias: write JOIN (SELECT ...) AS name ON ..."
            .into(),
    })?;
    let name = crate::reserved::check_ast_identifier(&alias.name)?;
    crate::resolver::derived::check_materialized_column_aliases(
        catalog,
        &name,
        alias.columns.len(),
    )?;
    let relation = scope
        .table_by_ref(&name)
        .ok_or_else(|| SqlError::UnknownTable { name: name.clone() })?;
    let body = body()?;
    let declared: Vec<String> = alias
        .columns
        .iter()
        .map(|column| crate::reserved::check_ast_identifier(&column.name))
        .collect::<Result<_>>()?;
    let output = if declared.is_empty() {
        Vec::new()
    } else {
        crate::resolver::derived::infer_subquery_relation_and_star(
            catalog,
            &name,
            subquery,
            Some(&body),
            functions,
            temporal,
        )?
        .1
    };
    let body = body_under_column_list(body, &name, &output, &declared)?;
    Ok(SqlPlan::Cte(CtePlan {
        definitions: vec![(name.clone(), body)],
        outer: Box::new(SqlPlan::Scan {
            collection: name.clone(),
            alias: Some(name),
            engine: relation.info.engine,
            filters: Vec::new(),
            projection: Vec::new(),
            sort_keys: Vec::new(),
            limit: None,
            offset: 0,
            distinct: false,
            window_functions: Vec::new(),
            // The body carries the statement's temporal scope. The scan
            // only names the body.
            temporal: crate::TemporalScope::default(),
        }),
    }))
}
