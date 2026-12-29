// SPDX-License-Identifier: Apache-2.0

//! Coalesced column tracking for `JOIN ... USING (...)`.
//!
//! Standard SQL coalesces the two input columns named by `USING (k)` into a
//! single unqualified output column `k`. Recording participating relations on
//! [`TableScope`] lets bare references (`SELECT k`, `WHERE k = ...`,
//! `GROUP BY k`, `ORDER BY k`) resolve without ambiguity while still rejecting
//! ambiguity when an unrelated table outside the `USING` chain also defines `k`.

use std::collections::HashMap;

use sqlparser::ast;

use crate::error::Result;
use crate::parser::normalize::normalize_object_name_checked;
use crate::resolver::column_naming::ColumnNaming;
use crate::resolver::columns::{ResolvedTable, TableScope};
use crate::types::{BinaryOp, SqlExpr};

/// Metadata for a column coalesced by one or more `JOIN ... USING` clauses.
#[derive(Debug, Clone)]
pub(crate) struct UsingBinding {
    /// Relation reference keys whose `col` was coalesced by `USING`.
    participants: Vec<String>,
    /// Canonical relation key used for single-side reads (`INNER`, `LEFT`, `RIGHT`).
    canonical: String,
    /// When a `FULL OUTER JOIN ... USING` participates, every side whose
    /// `qualifier.col` must be passed to `COALESCE(...)`.
    coalesce_sides: Option<Vec<String>>,
    /// For each relation joined after a `FULL OUTER JOIN ... USING`, by its
    /// key: the sides whose merged column the join compares with its own.
    merged_before: HashMap<String, Vec<String>>,
}

#[derive(Clone, Copy)]
enum UsingMode {
    Left,
    Right,
    FullOuter,
}

fn join_using_clause(op: &ast::JoinOperator) -> Option<(&[ast::ObjectName], UsingMode)> {
    match op {
        ast::JoinOperator::Join(ast::JoinConstraint::Using(cols))
        | ast::JoinOperator::Inner(ast::JoinConstraint::Using(cols))
        | ast::JoinOperator::Left(ast::JoinConstraint::Using(cols))
        | ast::JoinOperator::LeftOuter(ast::JoinConstraint::Using(cols)) => {
            Some((cols, UsingMode::Left))
        }
        ast::JoinOperator::Right(ast::JoinConstraint::Using(cols))
        | ast::JoinOperator::RightOuter(ast::JoinConstraint::Using(cols)) => {
            Some((cols, UsingMode::Right))
        }
        ast::JoinOperator::FullOuter(ast::JoinConstraint::Using(cols)) => {
            Some((cols, UsingMode::FullOuter))
        }
        _ => None,
    }
}

impl TableScope {
    /// Record any `JOIN ... USING (...)` column bindings introduced by `op`
    /// between `left_keys` and `right_keys`.
    pub(super) fn record_using_from_join(
        &mut self,
        left_keys: &[String],
        right_keys: &[String],
        op: &ast::JoinOperator,
    ) -> Result<()> {
        let Some((cols, mode)) = join_using_clause(op) else {
            return Ok(());
        };
        for col_obj in cols {
            let col = normalize_object_name_checked(col_obj)?;
            let left_owner = self.find_using_side_owner(left_keys, &col);
            let right_owner = self.find_using_side_owner(right_keys, &col);
            let (Some(left_key), Some(right_key)) = (left_owner, right_owner) else {
                continue;
            };
            let entry = self
                .using_columns
                .entry(col)
                .or_insert_with(|| UsingBinding {
                    participants: vec![left_key.clone()],
                    canonical: left_key.clone(),
                    coalesce_sides: None,
                    merged_before: HashMap::new(),
                });
            if let Some(sides) = &entry.coalesce_sides {
                entry.merged_before.insert(right_key.clone(), sides.clone());
            }
            if !entry.participants.contains(&left_key) {
                entry.participants.push(left_key.clone());
            }
            if !entry.participants.contains(&right_key) {
                entry.participants.push(right_key.clone());
            }
            match mode {
                UsingMode::Left => {}
                UsingMode::Right => {
                    entry.canonical = right_key;
                    entry.coalesce_sides = None;
                }
                UsingMode::FullOuter => {
                    let sides = entry
                        .coalesce_sides
                        .get_or_insert_with(|| vec![entry.canonical.clone()]);
                    if !sides.contains(&right_key) {
                        sides.push(right_key);
                    }
                }
            }
        }
        Ok(())
    }

    fn find_using_side_owner(&self, keys: &[String], col: &str) -> Option<String> {
        if let Some(existing) = self.using_columns.get(col)
            && keys.iter().any(|k| k == &existing.canonical)
        {
            return Some(existing.canonical.clone());
        }
        let mut declared = keys.iter().filter(|k| {
            self.tables
                .get(*k)
                .is_some_and(|t| t.info.columns.iter().any(|c| c.name == col))
        });
        if let Some(first) = declared.next() {
            if declared.next().is_none() {
                return Some(first.clone());
            }
            return None;
        }
        let mut accepting = keys.iter().filter(|k| {
            self.tables
                .get(*k)
                .is_some_and(|t| self.table_accepts_column(t, col))
        });
        let first = accepting.next()?;
        accepting.next().is_none().then(|| first.clone())
    }

    /// Resolve a bare `col` that matched multiple relations when all of them
    /// participate in a `JOIN ... USING` binding for `col`.
    pub(super) fn resolve_using_bare(
        &self,
        col: &str,
        candidates: &[&ResolvedTable],
    ) -> Option<&ResolvedTable> {
        let binding = self.using_columns.get(col)?;
        if candidates.iter().any(|t| {
            !binding.participants.iter().any(|p| p == t.ref_name())
                || Self::is_ambiguous_in_table(t, col)
        }) {
            return None;
        }
        self.tables.get(&binding.canonical)
    }

    /// For a bare reference to a `FULL OUTER JOIN ... USING` column over a
    /// join's merged rows, return the row qualifiers to pass to `COALESCE`.
    pub(crate) fn using_coalesce_qualifiers(&self, col: &str) -> Option<Vec<String>> {
        if self.column_naming() != ColumnNaming::JoinRow
            || self.has_output_name(col)
            || self.resolve_bare(col).is_err()
        {
            return None;
        }
        let binding = self.using_columns.get(col)?;
        let qualifiers = self.row_qualifiers(binding.coalesce_sides.as_ref()?);
        (qualifiers.len() >= 2).then_some(qualifiers)
    }

    /// The join condition of `USING (col)` for the relation `right_key`, when
    /// a `FULL OUTER JOIN ... USING` before it merged `col`: a row of one side
    /// alone holds the value in that side's column. `None` when one relation
    /// holds `col` for every row, so the column itself is the key.
    pub(crate) fn merged_using_condition(&self, right_key: &str, col: &str) -> Option<SqlExpr> {
        let sides = self.using_columns.get(col)?.merged_before.get(right_key)?;
        let column = |table: String| SqlExpr::Column {
            table: Some(table),
            name: col.to_string(),
        };
        let merged = self.row_qualifiers(sides);
        let right = self.tables.get(right_key)?.row_qualifier()?.to_owned();
        (merged.len() >= 2).then(|| SqlExpr::BinaryOp {
            left: Box::new(SqlExpr::Function {
                name: "coalesce".into(),
                args: merged.into_iter().map(column).collect(),
                distinct: false,
            }),
            op: BinaryOp::Eq,
            right: Box::new(column(right)),
        })
    }

    /// The qualifier the merged rows key each relation of `keys` by.
    fn row_qualifiers(&self, keys: &[String]) -> Vec<String> {
        keys.iter()
            .filter_map(|key| self.tables.get(key)?.row_qualifier().map(str::to_owned))
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use nodedb_types::DatabaseId;

    use crate::error::SqlError;
    use crate::types::{
        CollectionInfo, ColumnInfo, EngineType, SqlCatalog, SqlCatalogError, SqlDataType, SqlExpr,
        SqlPlan,
    };

    struct JoinCatalog;

    fn col(name: &str) -> ColumnInfo {
        ColumnInfo {
            name: name.into(),
            data_type: SqlDataType::Int64,
            nullable: true,
            is_primary_key: name == "id",
            default: None,
            raw_type: None,
            int_width: None,
            float_width: None,
        }
    }

    fn tbl(name: &str, cols: &[&str]) -> CollectionInfo {
        CollectionInfo {
            name: name.into(),
            engine: EngineType::DocumentStrict,
            columns: cols.iter().map(|c| col(c)).collect(),
            primary_key: Some("id".into()),
            has_auto_tier: false,
            indexes: Vec::new(),
            bitemporal: false,
            primary: nodedb_types::PrimaryEngine::Document,
            vector_primary: None,
            partition_strategy: nodedb_types::PartitionStrategy::CollectionHomed,
            open_schema: false,
            text_indexes: None,
            vector_indexes: None,
        }
    }

    impl SqlCatalog for JoinCatalog {
        fn get_collection(
            &self,
            _database_id: DatabaseId,
            name: &str,
        ) -> std::result::Result<Option<CollectionInfo>, SqlCatalogError> {
            match name {
                "a" => Ok(Some(tbl("a", &["id", "v"]))),
                "b" => Ok(Some(tbl("b", &["id", "w"]))),
                "c" => Ok(Some(tbl("c", &["id", "z"]))),
                _ => Ok(None),
            }
        }
    }

    #[test]
    fn join_using_allows_bare_column_in_select_where_group_and_order_by() {
        for sql in [
            "SELECT id, v, w FROM a JOIN b USING (id) ORDER BY id",
            "SELECT id, v, w FROM a LEFT JOIN b USING (id) WHERE id > 0 ORDER BY id",
            "SELECT id, v, w FROM a RIGHT JOIN b USING (id) ORDER BY id",
            "SELECT id, v, w FROM a FULL OUTER JOIN b USING (id) ORDER BY id",
            "SELECT id, count(*) FROM a JOIN b USING (id) GROUP BY id ORDER BY id",
            "SELECT id, v, w, z FROM a JOIN b USING (id) JOIN c USING (id) ORDER BY id",
        ] {
            crate::plan_sql(sql, &JoinCatalog)
                .unwrap_or_else(|err| panic!("USING query failed `{sql}`: {err:?}"));
        }
    }

    #[test]
    fn full_outer_join_using_coalesces_bare_key_in_order_by() {
        let plans = crate::plan_sql(
            "SELECT id, v, w FROM a FULL OUTER JOIN b USING (id) ORDER BY id",
            &JoinCatalog,
        )
        .expect("full outer using plans");
        let SqlPlan::Subquery { sort_keys, .. } = &plans[0] else {
            panic!("expected Subquery tail, got {:?}", plans[0]);
        };
        assert!(
            matches!(
                &sort_keys[0].expr,
                SqlExpr::Function { name, args, .. } if name == "coalesce" && args.len() == 2
            ),
            "expected COALESCE(a.id, b.id) sort key, got {:?}",
            sort_keys[0].expr
        );
    }

    fn is_coalesce_ab_id(expr: &SqlExpr) -> bool {
        matches!(
            expr,
            SqlExpr::Function { name, args, .. }
                if name == "coalesce"
                    && args.len() == 2
                    && matches!(&args[0], SqlExpr::Column { table: Some(t), name: n } if t == "a" && n == "id")
                    && matches!(&args[1], SqlExpr::Column { table: Some(t), name: n } if t == "b" && n == "id")
        )
    }

    #[test]
    fn right_join_using_reads_right_side_in_where_group_by_and_order_by() {
        let where_plan = crate::plan_sql(
            "SELECT id, v, w FROM a RIGHT JOIN b USING (id) WHERE id = 3 ORDER BY id",
            &JoinCatalog,
        )
        .expect("right join where/order plans");
        let SqlPlan::Subquery {
            input, sort_keys, ..
        } = &where_plan[0]
        else {
            panic!("expected Subquery tail, got {:?}", where_plan[0]);
        };
        assert!(
            matches!(
                &sort_keys[0].expr,
                SqlExpr::Column { table: Some(t), name } if t == "b" && name == "id"
            ),
            "expected RIGHT JOIN ORDER BY id -> b.id, got {:?}",
            sort_keys[0].expr
        );
        let SqlPlan::Join { filters, .. } = input.as_ref() else {
            panic!("expected Join input, got {:?}", input);
        };
        assert_eq!(filters.len(), 1);
        assert!(
            matches!(
                &filters[0].expr,
                crate::types::FilterExpr::Expr(SqlExpr::BinaryOp { left, .. })
                    if matches!(left.as_ref(), SqlExpr::Column { table: Some(t), name } if t == "b" && name == "id")
            ),
            "RIGHT JOIN WHERE must filter b.id, got {:?}",
            filters[0].expr
        );

        let group_plan = crate::plan_sql(
            "SELECT id, count(*) FROM a RIGHT JOIN b USING (id) GROUP BY id ORDER BY id",
            &JoinCatalog,
        )
        .expect("right join group by plans");
        let SqlPlan::Aggregate {
            group_by,
            sort_keys,
            ..
        } = &group_plan[0]
        else {
            panic!("expected Aggregate plan, got {:?}", group_plan[0]);
        };
        assert!(
            matches!(
                &group_by[0],
                SqlExpr::Column { table: Some(t), name } if t == "b" && name == "id"
            ),
            "expected RIGHT JOIN GROUP BY id -> b.id, got {:?}",
            group_by[0]
        );
        assert!(
            matches!(
                &sort_keys[0].expr,
                SqlExpr::Column { table: None, name } if name == "id"
            ),
            "expected RIGHT JOIN grouped ORDER BY id -> id, got {:?}",
            sort_keys[0].expr
        );
    }

    #[test]
    fn full_outer_join_using_coalesces_in_where_group_by_having_and_order_by() {
        let where_plan = crate::plan_sql(
            "SELECT id, v, w FROM a FULL OUTER JOIN b USING (id) WHERE id = 3 ORDER BY id",
            &JoinCatalog,
        )
        .expect("full outer where plans");
        let SqlPlan::Subquery { input, .. } = &where_plan[0] else {
            panic!("expected Subquery tail, got {:?}", where_plan[0]);
        };
        let SqlPlan::Join { filters, .. } = input.as_ref() else {
            panic!("expected Join input, got {:?}", input);
        };
        assert_eq!(filters.len(), 1);
        assert!(
            matches!(
                &filters[0].expr,
                crate::types::FilterExpr::Expr(SqlExpr::BinaryOp { left, .. })
                    if is_coalesce_ab_id(left)
            ),
            "expected FULL OUTER WHERE id = 3 to use COALESCE(a.id, b.id), got {:?}",
            filters[0]
        );

        let group_plan = crate::plan_sql(
            "SELECT id, count(*) FROM a FULL OUTER JOIN b USING (id) \
             GROUP BY id HAVING id > 1 ORDER BY id",
            &JoinCatalog,
        )
        .expect("full outer group by plans");
        let SqlPlan::Aggregate {
            group_by,
            group_by_aliases,
            having,
            sort_keys,
            ..
        } = &group_plan[0]
        else {
            panic!("expected Aggregate plan, got {:?}", group_plan[0]);
        };
        assert!(
            is_coalesce_ab_id(&group_by[0]),
            "expected GROUP BY COALESCE(a.id, b.id), got {:?}",
            group_by[0]
        );
        assert_eq!(
            group_by_aliases,
            &vec![Some("id".to_string())],
            "bare id output column keeps name 'id'"
        );
        assert_eq!(having.len(), 1);
        assert!(
            matches!(
                &having[0].expr,
                crate::types::FilterExpr::Expr(SqlExpr::BinaryOp { left, .. })
                    if matches!(left.as_ref(), SqlExpr::Column { table: None, name } if name == "group_0")
            ),
            "HAVING id must bind to group_0, got {:?}",
            having[0].expr
        );
        assert!(
            matches!(
                &sort_keys[0].expr,
                SqlExpr::Column { table: None, name } if name == "group_0"
            ),
            "ORDER BY id must read group_0, got {:?}",
            sort_keys[0].expr
        );
    }

    #[test]
    fn unrelated_third_table_with_same_column_stays_ambiguous() {
        let err = crate::plan_sql(
            "SELECT id FROM a JOIN b USING (id) JOIN c ON c.z = b.w ORDER BY id",
            &JoinCatalog,
        )
        .expect_err("unrelated c.id must still be ambiguous");
        assert!(
            matches!(err, SqlError::AmbiguousColumn { ref column } if column == "id"),
            "expected AmbiguousColumn(id), got {err:?}"
        );
    }
}
