// SPDX-License-Identifier: BUSL-1.1

//! Column reads of a recursive scan.
//!
//! A CTE column holds the values its base arm and its recursive arm compute.
//! So a read of a CTE column reads every stored column either arm passes
//! through it, at any depth of the recursion.

use std::collections::{BTreeMap, BTreeSet};

use nodedb_physical::physical_plan::RecursiveStep;
use nodedb_query::expr::{ComputedColumn, SqlExpr};

use super::reads::{Clause, NodeReads, decode};

/// The parts of a recursive scan that read columns.
pub(super) struct RecursionParts<'a> {
    pub base_filters: &'a [u8],
    pub recursive_filters: &'a [u8],
    pub join_link: Option<&'a (String, String)>,
    pub step: &'a RecursiveStep,
    pub distinct: bool,
}

/// Collect every stored column the recursion reads or passes through.
pub(super) fn reads(parts: RecursionParts<'_>, out: &mut NodeReads) -> crate::Result<()> {
    let step = parts.step;
    let origins = Origins::of(step)?;
    out.filter_bytes(parts.base_filters)?;
    out.filter_bytes(parts.recursive_filters)?;
    if let Some((collection_field, working_field)) = parts.join_link {
        out.field(collection_field, Clause::JoinKey);
        for column in origins.of_cte_column(working_field) {
            out.field(&column, Clause::JoinKey);
        }
    }
    out.computed_bytes(&step.base_columns)?;

    let mut joined = NodeReads::default();
    joined.filter_bytes(&step.filters)?;
    joined.computed_bytes(&step.step_columns)?;
    for (field, clause) in joined.reads {
        for column in origins.of_joined_field(&field) {
            out.field(&column, clause);
        }
    }
    // The base arm's renames are collected above. This covers the columns
    // the recursive arm passes through.
    for (output, columns) in &origins.columns {
        for column in columns {
            if output != column {
                out.renames.push((output.clone(), column.clone()));
            }
            if parts.distinct {
                out.field(column, Clause::Distinct);
            }
        }
    }
    Ok(())
}

/// The stored columns each CTE column passes through.
struct Origins<'a> {
    step: &'a RecursiveStep,
    /// By CTE column. Empty when the recursion returns whole rows, whose
    /// columns are the stored ones.
    columns: BTreeMap<String, BTreeSet<String>>,
}

impl<'a> Origins<'a> {
    fn of(step: &'a RecursiveStep) -> crate::Result<Self> {
        let mut origins = Self {
            step,
            columns: BTreeMap::new(),
        };
        for (output, field) in plain_columns(&step.base_columns)? {
            origins.columns.entry(output).or_default().insert(field);
        }
        let passed = plain_columns(&step.step_columns)?;
        // A step column can pass a CTE column to another one, so repeat
        // until no column gains an origin.
        loop {
            let mut grew = false;
            for (output, field) in &passed {
                let found = origins.of_joined_field(field);
                let known = origins.columns.entry(output.clone()).or_default();
                for column in found {
                    grew |= known.insert(column);
                }
            }
            if !grew {
                return Ok(origins);
            }
        }
    }

    /// The stored columns behind the CTE column `name`.
    fn of_cte_column(&self, name: &str) -> Vec<String> {
        if self.step.base_columns.is_empty() {
            return vec![name.to_owned()];
        }
        self.columns
            .get(name)
            .into_iter()
            .flatten()
            .cloned()
            .collect()
    }

    /// The stored columns behind `field` of the joined row.
    fn of_joined_field(&self, field: &str) -> Vec<String> {
        match field.split_once('.') {
            Some((alias, name)) if alias == self.step.working_alias => self.of_cte_column(name),
            Some((alias, name)) if alias == self.step.collection_alias => vec![name.to_owned()],
            _ => vec![field.to_owned()],
        }
    }
}

/// The `(output, field)` pairs of the columns that only name a field.
fn plain_columns(bytes: &[u8]) -> crate::Result<Vec<(String, String)>> {
    if bytes.is_empty() {
        return Ok(Vec::new());
    }
    let columns: Vec<ComputedColumn> = decode(bytes, "computed columns")?;
    Ok(columns
        .into_iter()
        .filter_map(|column| match column.expr {
            SqlExpr::Column(field) => Some((column.alias, field)),
            _ => None,
        })
        .collect())
}

#[cfg(test)]
#[path = "recursive_tests.rs"]
mod tests;
