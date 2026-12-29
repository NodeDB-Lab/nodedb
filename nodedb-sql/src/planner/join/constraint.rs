// SPDX-License-Identifier: Apache-2.0

//! ON-clause / USING-clause extraction: equi-join keys + non-equi residual.

use sqlparser::ast;

use crate::error::{Result, SqlError};
use crate::parser::normalize::normalize_ident;
use crate::planner::predicate_coerce::coerce_predicate_literals;
use crate::resolver::ColumnScope;
use crate::resolver::columns::{BareColumn, ColumnNaming, TableScope};
use crate::resolver::expr::convert_expr;
use crate::types::*;

/// (join_type, equi_keys, non-equi condition)
pub(super) type JoinSpec = (JoinType, Vec<(String, String)>, Option<SqlExpr>);

/// Extract join type, equi-join keys, and non-equi condition.
///
/// `left_ids` and `right_ids` are the scope keys of the relations on each
/// side of the join. An `ON` equality whose operands belong to opposite sides
/// becomes an oriented `(left_key, right_key)` equi-join pair; an equality
/// referencing the same side (or neither side, e.g. an outer correlation)
/// moves to the residual `condition`.
pub(super) fn extract_join_spec(
    op: &ast::JoinOperator,
    scope: &TableScope,
    left_ids: &[String],
    right_ids: &[String],
) -> Result<JoinSpec> {
    let (join_type, constraint) = match op {
        ast::JoinOperator::Inner(constraint) | ast::JoinOperator::Join(constraint) => {
            (JoinType::Inner, constraint)
        }
        ast::JoinOperator::Left(constraint) | ast::JoinOperator::LeftOuter(constraint) => {
            (JoinType::Left, constraint)
        }
        ast::JoinOperator::Right(constraint) | ast::JoinOperator::RightOuter(constraint) => {
            (JoinType::Right, constraint)
        }
        ast::JoinOperator::FullOuter(constraint) => (JoinType::Full, constraint),
        // `CROSS JOIN` takes no ON or USING clause: every left row pairs
        // with every right row.
        ast::JoinOperator::CrossJoin(ast::JoinConstraint::None) => {
            return Ok((JoinType::Cross, Vec::new(), None));
        }
        ast::JoinOperator::CrossJoin(constraint) => (JoinType::Cross, constraint),
        ast::JoinOperator::Semi(constraint) | ast::JoinOperator::LeftSemi(constraint) => {
            (JoinType::Semi, constraint)
        }
        ast::JoinOperator::Anti(constraint) | ast::JoinOperator::LeftAnti(constraint) => {
            (JoinType::Anti, constraint)
        }
        _ => {
            return Err(SqlError::Unsupported {
                detail: format!("join type: {op:?}"),
            });
        }
    };
    let (keys, cond) = extract_join_constraint(constraint, scope, left_ids, right_ids)?;
    Ok((join_type, keys, cond))
}

/// (equi_keys, non-equi condition)
type JoinConstraintResult = (Vec<(String, String)>, Option<SqlExpr>);

#[derive(Clone, Copy, PartialEq, Eq)]
enum OperandSide {
    Left,
    Right,
    Other,
}

fn extract_join_constraint(
    constraint: &ast::JoinConstraint,
    scope: &TableScope,
    left_ids: &[String],
    right_ids: &[String],
) -> Result<JoinConstraintResult> {
    let right_ref = right_ids.first().map(String::as_str);
    match constraint {
        ast::JoinConstraint::On(expr) => {
            let mut keys = Vec::new();
            let mut non_equi = Vec::new();
            extract_equi_keys(expr, &mut keys, &mut non_equi, scope, left_ids, right_ids)?;
            for (l_key, r_key) in &keys {
                check_equi_key_types(l_key, r_key, scope)?;
            }
            let cond = if non_equi.is_empty() {
                None
            } else {
                let mut combined = convert_expr(&non_equi[0], &ColumnScope::Relations(scope))?;
                for pred in &non_equi[1..] {
                    combined = SqlExpr::BinaryOp {
                        left: Box::new(combined),
                        op: crate::types::BinaryOp::And,
                        right: Box::new(convert_expr(pred, &ColumnScope::Relations(scope))?),
                    };
                }
                // A non-equi ON predicate is evaluated per candidate pair by
                // the same comparison the WHERE path uses, so its literals
                // follow the same declared-instant rule.
                coerce_predicate_literals(&mut combined, scope)?;
                Some(combined)
            };
            Ok((keys, cond))
        }
        // `USING (k)` names `k` on both sides, so it is not an ambiguous
        // bare reference. Each side reads its own `k` before the rows merge.
        ast::JoinConstraint::Using(columns) => {
            let mut keys = Vec::with_capacity(columns.len());
            let mut condition = None;
            for c in columns {
                let name = crate::parser::normalize::normalize_object_name_checked(c)?;
                scope.check_using_column(right_ref, &name)?;
                let merged = right_ref.and_then(|right| scope.merged_using_condition(right, &name));
                match merged {
                    Some(equal) => {
                        condition = Some(match condition {
                            None => equal,
                            Some(earlier) => SqlExpr::BinaryOp {
                                left: Box::new(earlier),
                                op: crate::types::BinaryOp::And,
                                right: Box::new(equal),
                            },
                        });
                    }
                    None => keys.push((name.clone(), name)),
                }
            }
            Ok((keys, condition))
        }
        ast::JoinConstraint::Natural => Err(SqlError::Unsupported {
            detail: "NATURAL JOIN is not supported; use explicit ON or USING clause".into(),
        }),
        ast::JoinConstraint::None => Err(SqlError::Unsupported {
            detail: "implicit cross join (no ON/USING clause) is not supported".into(),
        }),
    }
}

fn extract_equi_keys(
    expr: &ast::Expr,
    keys: &mut Vec<(String, String)>,
    non_equi: &mut Vec<ast::Expr>,
    scope: &TableScope,
    left_ids: &[String],
    right_ids: &[String],
) -> Result<()> {
    match expr {
        ast::Expr::Nested(inner) => {
            extract_equi_keys(inner, keys, non_equi, scope, left_ids, right_ids)?;
        }
        ast::Expr::BinaryOp {
            left,
            op: ast::BinaryOperator::And,
            right,
        } => {
            extract_equi_keys(left, keys, non_equi, scope, left_ids, right_ids)?;
            extract_equi_keys(right, keys, non_equi, scope, left_ids, right_ids)?;
        }
        ast::Expr::BinaryOp {
            left,
            op: ast::BinaryOperator::Eq,
            right,
        } => {
            if let (Some(l), Some(r)) = (extract_col_ref(left), extract_col_ref(right)) {
                let (l_key, l_side) = resolve_join_operand(scope, l, left_ids, right_ids)?;
                let (r_key, r_side) = resolve_join_operand(scope, r, left_ids, right_ids)?;
                match (l_side, r_side) {
                    (OperandSide::Left, OperandSide::Right) => {
                        check_equi_key_types(scope, &l_key, &r_key)?;
                        keys.push((l_key, r_key));
                    }
                    (OperandSide::Right, OperandSide::Left) => {
                        check_equi_key_types(scope, &r_key, &l_key)?;
                        keys.push((r_key, l_key));
                    }
                    _ => non_equi.push(expr.clone()),
                }
            } else {
                non_equi.push(expr.clone());
            }
        }
        _ => {
            non_equi.push(expr.clone());
        }
    }
    Ok(())
}

/// Check that an equi-join key pair `(left, right)` compares compatible
/// plan-time types under the shared comparison rule (`type_comparisons`).
fn check_equi_key_types(scope: &TableScope, left: &str, right: &str) -> Result<()> {
    let to_col = |key: &str| match key.rsplit_once('.') {
        Some((table, name)) => SqlExpr::Column {
            table: Some(table.to_string()),
            name: name.to_string(),
        },
        None => SqlExpr::Column {
            table: None,
            name: key.to_string(),
        },
    };
    let mut eq = SqlExpr::BinaryOp {
        left: Box::new(to_col(left)),
        op: BinaryOp::Eq,
        right: Box::new(to_col(right)),
    };
    crate::planner::compare_type::type_comparisons(&mut eq, &ColumnScope::Relations(scope))
}

/// Check a join key operand against `scope` and classify which side owns it.
fn resolve_join_operand(
    scope: &TableScope,
    key: String,
    left_ids: &[String],
    right_ids: &[String],
) -> Result<(String, OperandSide)> {
    let side_of = |owner: Option<&str>| match owner {
        Some(name) if left_ids.iter().any(|id| id == name) => OperandSide::Left,
        Some(name) if right_ids.iter().any(|id| id == name) => OperandSide::Right,
        _ => OperandSide::Other,
    };
    if let Some((table, column)) = key.rsplit_once('.') {
        scope.check_name(Some(table), column)?;
        let owner = scope.table_by_ref(table).map(|t| t.ref_name());
        return Ok((key, side_of(owner)));
    }
    let owner = scope.resolve_bare(&key)?;
    let side = match owner {
        BareColumn::Relation(table) => side_of(Some(table.ref_name())),
        BareColumn::Output | BareColumn::Outer => OperandSide::Other,
    };
    let resolved = match (scope.column_naming(), owner) {
        (ColumnNaming::JoinRow, BareColumn::Relation(table)) => {
            format!("{}.{key}", table.ref_name())
        }
        (ColumnNaming::JoinWriteRow, BareColumn::Relation(_)) => {
            match scope.bare_column_qualifier(&key)? {
                Some(qualifier) => format!("{qualifier}.{key}"),
                None => key,
            }
        }
        (
            ColumnNaming::JoinRow | ColumnNaming::JoinWriteRow,
            BareColumn::Output | BareColumn::Outer,
        )
        | (ColumnNaming::AsWritten | ColumnNaming::OutputRow, _) => key,
    };
    Ok((resolved, side))
}

fn extract_col_ref(expr: &ast::Expr) -> Option<String> {
    match expr {
        ast::Expr::Nested(inner) => extract_col_ref(inner),
        ast::Expr::Identifier(ident) => Some(normalize_ident(ident)),
        // Two-part: table.column — preserve the qualified form as the join key.
        ast::Expr::CompoundIdentifier(parts) if parts.len() == 2 => Some(format!(
            "{}.{}",
            normalize_ident(&parts[0]),
            normalize_ident(&parts[1])
        )),
        // Three or more parts: schema.table.column — reject by returning None;
        // the caller will push the expression into non_equi which convert_expr
        // then rejects with SqlError::Unsupported.
        ast::Expr::CompoundIdentifier(_) => None,
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use crate::catalog::SqlCatalogError;
    use crate::functions::registry::FunctionRegistry;
    use crate::temporal::TemporalScope;
    use crate::types::*;
    use nodedb_types::DatabaseId;
    use sqlparser::ast::Statement;

    struct JoinCatalog;

    fn col(name: &str, ty: SqlDataType) -> ColumnInfo {
        ColumnInfo {
            name: name.into(),
            data_type: ty,
            nullable: true,
            is_primary_key: false,
            default: None,
            raw_type: None,
            int_width: None,
            float_width: None,
        }
    }

    fn strict(name: &str, cols: &[&str]) -> CollectionInfo {
        CollectionInfo {
            name: name.into(),
            engine: EngineType::DocumentStrict,
            columns: cols.iter().map(|c| col(c, SqlDataType::Int64)).collect(),
            primary_key: Some(cols[0].into()),
            has_auto_tier: false,
            indexes: Vec::new(),
            bitemporal: false,
            primary: nodedb_types::PrimaryEngine::Document,
            vector_primary: None,
            partition_strategy: nodedb_types::PartitionStrategy::CollectionHomed,
            open_schema: CollectionInfo::open_schema_for(EngineType::DocumentStrict),
            text_indexes: None,
            vector_indexes: None,
        }
    }

    impl SqlCatalog for JoinCatalog {
        fn get_collection(
            &self,
            _: DatabaseId,
            name: &str,
        ) -> std::result::Result<Option<CollectionInfo>, SqlCatalogError> {
            Ok(match name {
                "a" => Some(strict("a", &["id", "u", "v", "only_a"])),
                "b" => Some(strict("b", &["aid", "u", "v", "id", "only_b"])),
                "c" => Some(strict("c", &["cid", "u", "v"])),
                "users" => Some(strict("users", &["id", "mgr", "u", "v"])),
                "typed_num" => Some(strict("typed_num", &["id", "n"])),
                "typed_txt" => {
                    let mut info = strict("typed_txt", &["id", "g"]);
                    if let Some(col) = info.columns.iter_mut().find(|c| c.name == "g") {
                        col.data_type = SqlDataType::String;
                    }
                    Some(info)
                }
                "typed_using_txt" => {
                    let mut info = strict("typed_using_txt", &["id", "n"]);
                    if let Some(col) = info.columns.iter_mut().find(|c| c.name == "n") {
                        col.data_type = SqlDataType::String;
                    }
                    Some(info)
                }
                _ => None,
            })
        }
    }

    fn plan(sql: &str) -> SqlPlan {
        let stmts = crate::parser::statement::parse_sql(sql).expect("parse sql");
        let Statement::Query(query) = &stmts[0] else {
            panic!("expected query");
        };
        crate::planner::select::plan_query(
            query,
            &JoinCatalog,
            &FunctionRegistry::new(),
            TemporalScope::default(),
        )
        .expect("plan join")
    }

    #[test]
    fn same_side_right_equality_moves_to_condition() {
        match plan("SELECT * FROM a JOIN b ON a.id = b.aid AND b.u = b.v") {
            SqlPlan::Join { on, condition, .. } => {
                assert_eq!(on, vec![("a.id".to_string(), "b.aid".to_string())]);
                assert!(
                    condition.is_some(),
                    "same-side predicate must move to condition"
                );
            }
            other => panic!("expected Join, got {other:?}"),
        }
    }

    #[test]
    fn same_side_left_and_reversed_keys_keep_only_cross_side_key() {
        match plan("SELECT * FROM a JOIN b ON (b.aid = a.id) AND a.u = a.v AND b.u = b.v") {
            SqlPlan::Join { on, condition, .. } => {
                assert_eq!(on, vec![("a.id".to_string(), "b.aid".to_string())]);
                assert!(matches!(
                    condition,
                    Some(SqlExpr::BinaryOp {
                        op: BinaryOp::And,
                        ..
                    })
                ));
            }
            other => panic!("expected Join, got {other:?}"),
        }
    }

    #[test]
    fn left_join_with_only_same_side_equality_has_no_hash_keys() {
        match plan("SELECT * FROM a LEFT JOIN b ON b.u = b.v") {
            SqlPlan::Join {
                join_type,
                on,
                condition,
                ..
            } => {
                assert_eq!(join_type, JoinType::Left);
                assert!(
                    on.is_empty(),
                    "same-side equality must not become a join key"
                );
                assert!(condition.is_some());
            }
            other => panic!("expected Join, got {other:?}"),
        }
    }

    #[test]
    fn chained_join_treats_prior_sides_equality_as_left_only_residual() {
        match plan("SELECT * FROM a JOIN b ON a.id = b.aid JOIN c ON a.u = b.v AND b.aid = c.cid") {
            SqlPlan::Join { on, condition, .. } => {
                assert_eq!(on, vec![("b.aid".to_string(), "c.cid".to_string())]);
                assert!(
                    condition.is_some(),
                    "a.u = b.v belongs to left side (a join b)"
                );
            }
            other => panic!("expected Join, got {other:?}"),
        }
    }

    #[test]
    fn self_join_with_alias_distinguishes_sides_on_same_side_filter() {
        match plan(
            "SELECT * FROM users JOIN users AS b ON users.id = b.mgr AND b.u = b.v AND users.u = users.v",
        ) {
            SqlPlan::Join { on, condition, .. } => {
                assert_eq!(on, vec![("users.id".to_string(), "b.mgr".to_string())]);
                assert!(matches!(
                    condition,
                    Some(SqlExpr::BinaryOp {
                        op: BinaryOp::And,
                        ..
                    })
                ));
            }
            other => panic!("expected Join, got {other:?}"),
        }
    }

    #[test]
    fn bare_same_side_columns_move_to_condition() {
        match plan("SELECT * FROM a JOIN b ON a.id = b.aid AND only_b = only_b") {
            SqlPlan::Join { on, condition, .. } => {
                assert_eq!(on, vec![("a.id".to_string(), "b.aid".to_string())]);
                assert!(condition.is_some());
            }
            other => panic!("expected Join, got {other:?}"),
        }
    }

    #[test]
    fn equi_join_rejects_int_compared_with_text() {
        let try_plan = |sql: &str| {
            let stmts = crate::parser::statement::parse_sql(sql).expect("parse sql");
            let Statement::Query(query) = &stmts[0] else {
                panic!("expected query");
            };
            crate::planner::select::plan_query(
                query,
                &JoinCatalog,
                &FunctionRegistry::new(),
                TemporalScope::default(),
            )
        };
        let on_err = try_plan("SELECT * FROM typed_num t JOIN typed_txt names ON t.n = names.g")
            .expect_err("INT = TEXT equi-join must fail");
        assert!(
            matches!(
                on_err,
                crate::error::SqlError::UndefinedOperator {
                    op: "=",
                    left: "bigint",
                    right: "text",
                }
            ),
            "unexpected ON error: {on_err:?}"
        );
        let using_err = try_plan("SELECT * FROM typed_num JOIN typed_using_txt USING (n)")
            .expect_err("INT vs TEXT USING join must fail");
        assert!(
            matches!(
                using_err,
                crate::error::SqlError::UndefinedOperator {
                    op: "=",
                    left: "bigint",
                    right: "text",
                }
            ),
            "unexpected USING error: {using_err:?}"
        );
    }
}
