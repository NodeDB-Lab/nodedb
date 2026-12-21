// SPDX-License-Identifier: BUSL-1.1

//! Source column order and the compiled output items of a response.

use std::collections::HashSet;

use nodedb_query::expr::SqlExpr;

use crate::control::server::response_shape::types::ShapedRow;
use crate::control::server::shared::returning::{ReturningColumns, ReturningItem, ReturningSpec};

pub(super) fn source_columns(declared: &[String], rows: &[ShapedRow]) -> Vec<String> {
    let mut seen = HashSet::new();
    let mut columns = Vec::new();
    for name in declared
        .iter()
        .chain(rows.iter().flat_map(|row| row.keys()))
    {
        if seen.insert(name.as_str()) {
            columns.push(name.clone());
        }
    }
    columns
}

pub(super) fn compile_items(
    spec: &ReturningSpec,
    source: &[String],
) -> crate::Result<Vec<(String, SqlExpr)>> {
    let expand_star = || {
        source
            .iter()
            .map(|name| (name.clone(), SqlExpr::Column(name.clone())))
    };
    match &spec.columns {
        ReturningColumns::Star => Ok(expand_star().collect()),
        ReturningColumns::Named(items) => {
            let mut compiled = Vec::new();
            for item in items {
                match item {
                    ReturningItem::Star => compiled.extend(expand_star()),
                    ReturningItem::Column { name, alias } => compiled.push((
                        alias.as_ref().unwrap_or(name).clone(),
                        SqlExpr::Column(name.clone()),
                    )),
                    ReturningItem::Computed { expression, name } => {
                        let expression =
                            zerompk::from_msgpack::<SqlExpr>(expression).map_err(|error| {
                                crate::Error::Codec {
                                    detail: format!(
                                        "RETURNING expression {name:?} decode: {error}"
                                    ),
                                }
                            })?;
                        compiled.push((name.clone(), expression));
                    }
                }
            }
            Ok(compiled)
        }
    }
}

#[cfg(test)]
#[path = "columns_tests.rs"]
mod tests;
