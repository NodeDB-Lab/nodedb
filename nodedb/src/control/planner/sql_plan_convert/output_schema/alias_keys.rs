// SPDX-License-Identifier: BUSL-1.1

//! The row key of a renamed column that the Data Plane evaluates.

use nodedb_sql::types::{Projection, SqlExpr};

use super::super::aggregate::{collides_output_alias, has_star};
use crate::control::server::response_shape::schema::OutputSchema;

/// `schema` with each renamed column of `projection` keyed by its alias.
///
/// A scan, a join and a tail write `a AS x` into the row under `x`. A stored
/// column can carry the same name as an alias, so the source name `a` can
/// hold another entry's value: `SELECT a AS b, b AS a` writes both names.
///
/// `extract_computed_columns` writes no alias beside a star, or for an alias
/// that two entries share. Those columns keep their source key.
///
/// `qualified` is the key convention of the rows, as in
/// `extract_computed_columns`.
pub(super) fn key_by_alias(
    mut schema: OutputSchema,
    projection: &[Projection],
    qualified: bool,
) -> OutputSchema {
    if has_star(projection) || schema.columns.len() != projection.len() {
        return schema;
    }
    for (column, entry) in schema.columns.iter_mut().zip(projection) {
        if let Projection::Computed {
            expr: SqlExpr::Column { .. },
            alias,
        } = entry
            && !collides_output_alias(projection, alias, qualified)
        {
            column.lookup_key.clone_from(alias);
        }
    }
    schema
}

#[cfg(test)]
mod tests {
    use super::super::columns::projection_to_column;
    use super::*;
    use crate::control::planner::sql_plan_convert::output_schema_types::ColumnTypes;

    fn renamed(column: &str, alias: &str) -> Projection {
        Projection::Computed {
            expr: SqlExpr::Column {
                table: None,
                name: column.into(),
            },
            alias: alias.into(),
        }
    }

    fn keys(projection: &[Projection]) -> Vec<String> {
        let types = std::collections::HashMap::new();
        let schema = OutputSchema {
            columns: projection
                .iter()
                .filter_map(|p| projection_to_column(p, ColumnTypes::single(&types), false))
                .collect(),
            ..OutputSchema::default()
        };
        key_by_alias(schema, projection, false)
            .columns
            .into_iter()
            .map(|c| c.lookup_key)
            .collect()
    }

    #[test]
    fn swapped_names_read_the_value_each_alias_carries() {
        assert_eq!(keys(&[renamed("a", "b"), renamed("b", "a")]), ["b", "a"]);
    }

    #[test]
    fn a_shared_alias_and_a_star_keep_the_source_key() {
        assert_eq!(keys(&[renamed("a", "x"), renamed("b", "x")]), ["a", "b"]);
        assert_eq!(keys(&[Projection::Star, renamed("a", "x")]), ["a"]);
    }
}
