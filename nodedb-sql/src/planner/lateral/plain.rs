// SPDX-License-Identifier: Apache-2.0

//! A LATERAL subquery that reads no relation before it.
//!
//! LATERAL lets a subquery read the relations before it in FROM. One that
//! reads none returns the same rows for every outer row, so it is a plain
//! derived table, as in PostgreSQL. It plans as one, with every clause a
//! derived table takes: joins, GROUP BY, DISTINCT and any engine.

use std::borrow::Cow;

use sqlparser::ast::{Select, TableFactor};

use crate::functions::registry::FunctionRegistry;
use crate::planner::select::plan_query;
use crate::temporal::TemporalScope;
use crate::types::SqlCatalog;

/// `select` with each LATERAL subquery that plans on its own written as a
/// plain derived table.
///
/// A subquery that reads an earlier relation fails to resolve it here, and
/// stays LATERAL.
pub(crate) fn with_plain_laterals<'a>(
    select: &'a Select,
    catalog: &dyn SqlCatalog,
    functions: &FunctionRegistry,
    temporal: TemporalScope,
) -> Cow<'a, Select> {
    let plain = |factor: &TableFactor| {
        matches!(factor, TableFactor::Derived { lateral: true, subquery, .. }
            if plan_query(subquery, catalog, functions, temporal).is_ok())
    };
    let any_lateral = select.from.iter().any(|item| {
        std::iter::once(&item.relation)
            .chain(item.joins.iter().map(|join| &join.relation))
            .any(super::subquery::is_lateral_derived)
    });
    if !any_lateral {
        return Cow::Borrowed(select);
    }
    let mut select = Cow::Borrowed(select);
    for at in 0..select.from.len() {
        for join in 0..=select.from[at].joins.len() {
            let factor = match join.checked_sub(1) {
                None => &select.from[at].relation,
                Some(join) => &select.from[at].joins[join].relation,
            };
            if !plain(factor) {
                continue;
            }
            let item = &mut select.to_mut().from[at];
            let factor = match join.checked_sub(1) {
                None => &mut item.relation,
                Some(join) => &mut item.joins[join].relation,
            };
            if let TableFactor::Derived { lateral, .. } = factor {
                *lateral = false;
            }
        }
    }
    select
}
