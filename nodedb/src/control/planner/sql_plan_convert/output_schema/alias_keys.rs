// SPDX-License-Identifier: BUSL-1.1

//! The row key of a renamed column that the Data Plane evaluates.

use nodedb_sql::types::{Projection, SqlExpr};

use super::super::aggregate::keeps_source_key;
use crate::control::server::response_shape::schema::OutputSchema;

/// `schema` with each renamed column of `projection` keyed by its alias.
///
/// A scan, a join and a tail write `a AS x` into the row under `x`. A stored
/// column can carry the same name as an alias, so the source name `a` can
/// hold another entry's value: `SELECT a AS b, b AS a` writes both names.
///
/// `extract_computed_columns` writes no alias beside a star that keeps the
/// stored fields, or for an alias that two entries share. Those columns keep
/// their source key.
///
/// `qualified` is the key convention of the rows, as in
/// `extract_computed_columns`.
pub(super) fn key_by_alias(
    mut schema: OutputSchema,
    projection: &[Projection],
    qualified: bool,
) -> OutputSchema {
    let spans: Vec<_> = schema
        .star
        .spans
        .iter()
        .map(|span| span.columns.clone())
        .collect();
    let named =
        |entry: &&Projection| !matches!(entry, Projection::Star | Projection::QualifiedStar(_));
    // Each entry other than a star announces one column, outside every span.
    // A schema of any other shape reads its columns by their own keys.
    let in_spans: usize = spans.iter().map(|span| span.len()).sum();
    if schema.columns.len() - in_spans != projection.iter().filter(named).count() {
        return schema;
    }
    let columns = schema
        .columns
        .iter_mut()
        .enumerate()
        .filter(|(index, _)| !spans.iter().any(|span| span.contains(index)))
        .map(|(_, column)| column);
    for (column, entry) in columns.zip(projection.iter().filter(named)) {
        if let Projection::Computed {
            expr: SqlExpr::Column { .. },
            alias,
        } = entry
            && !keeps_source_key(projection, alias, qualified)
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

    /// A `t.*` over merged rows keeps qualified keys alone, so the renamed
    /// column beside it is written under its alias. Reading the source key
    /// answers NULL, because the tail drops it.
    #[test]
    fn a_qualified_star_over_merged_rows_keys_the_renamed_column_by_its_alias() {
        let projection = [Projection::QualifiedStar("t".into()), renamed("v", "w")];
        let types = std::collections::HashMap::new();
        let schema = |projection: &[Projection]| {
            super::super::columns::schema_from_star_sides(
                projection,
                ColumnTypes::single(&types),
                &[],
                false,
            )
        };
        let merged = key_by_alias(schema(&projection), &projection, true);
        assert_eq!(merged.columns[0].lookup_key, "w");
        let one_relation = key_by_alias(schema(&projection), &projection, false);
        assert_eq!(one_relation.columns[0].lookup_key, "v");
    }
}
