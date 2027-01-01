// SPDX-License-Identifier: Apache-2.0

//! ARRAY_* table-valued function as a JOIN source.
//!
//! When a JOIN's left or right relation is `ARRAY_SLICE(...)` (or
//! sibling read TVFs), the planner lowers it to the corresponding
//! `SqlPlan::Array*` variant directly — bypassing catalog lookup.
//! The TVF's output rows hold one field per dim and per attr, keyed by bare
//! name. The side is a one-definition CTE over them, the shape a derived
//! side has, so the join qualifies each field by the call's alias, or by the
//! array name when the call has none.

use sqlparser::ast;

use crate::error::Result;
use crate::temporal::TemporalScope;
use crate::types::{CtePlan, EngineType, SqlCatalog, SqlPlan};

/// If `rel` is a `ARRAY_*(...)` TVF call, return the corresponding
/// `SqlPlan::Array*` node. Otherwise return `Ok(None)` so the caller
/// falls through to the named-table scan path.
pub(super) fn try_plan_relation(
    rel: &ast::TableFactor,
    catalog: &dyn SqlCatalog,
    temporal: TemporalScope,
) -> Result<Option<SqlPlan>> {
    let (name, alias) = match rel {
        ast::TableFactor::Table {
            name,
            alias,
            args: Some(_),
            ..
        } => (name, alias),
        _ => return Ok(None),
    };
    let fn_name = crate::parser::normalize::normalize_object_name_checked(name)?;
    if !is_array_tvf(&fn_name) {
        return Ok(None);
    }

    // Reuse the SELECT * FROM ARRAY_*(...) planner by wrapping the
    // single relation into a one-element TableWithJoins. Both call
    // sites need exactly the same validation (arg arity, schema
    // resolution, dim/attr name checks) — re-deriving it here would
    // duplicate that logic and let the two paths drift.
    let twj = ast::TableWithJoins {
        relation: rel.clone(),
        joins: Vec::new(),
    };
    let Some(call) = super::super::array_fn::try_plan_array_table_fn(
        std::slice::from_ref(&twj),
        catalog,
        temporal,
    )?
    else {
        return Ok(None);
    };
    let side = match alias {
        Some(alias) => crate::reserved::check_ast_identifier(&alias.name)?,
        None => call.array_name().to_string(),
    };
    Ok(Some(named_side(side, call.into_plan())))
}

/// The join side whose rows `body` emits, with its columns qualified by
/// `name`.
fn named_side(name: String, body: SqlPlan) -> SqlPlan {
    SqlPlan::Cte(CtePlan {
        definitions: vec![(name.clone(), body)],
        outer: Box::new(SqlPlan::Scan {
            collection: name.clone(),
            alias: Some(name),
            engine: EngineType::DocumentSchemaless,
            filters: Vec::new(),
            projection: Vec::new(),
            sort_keys: Vec::new(),
            limit: None,
            offset: 0,
            distinct: false,
            window_functions: Vec::new(),
            temporal: TemporalScope::default(),
        }),
    })
}

/// The array read `side` joins, when `side` is one.
pub(in crate::planner) fn array_read(side: &SqlPlan) -> &SqlPlan {
    match side {
        SqlPlan::Cte(CtePlan { definitions, .. }) => match definitions.as_slice() {
            [(_, body @ SqlPlan::ArraySlice(_))] => body,
            _ => side,
        },
        _ => side,
    }
}

fn is_array_tvf(name: &str) -> bool {
    matches!(
        name,
        "array_slice" | "array_project" | "array_agg" | "array_elementwise"
    )
}
