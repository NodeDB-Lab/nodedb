// SPDX-License-Identifier: Apache-2.0

//! The ORDER BY / LIMIT / OFFSET / FETCH of a set operation.
//!
//! The clauses after the last branch bound the combined rows of `UNION`,
//! `INTERSECT` and `EXCEPT`. A sort key reads output columns only: by name,
//! inside an expression over output columns, or by position.
//!
//! The rows of a set operation hold each column under a row key that only the
//! executor knows. So a key that names one output column carries the column's
//! position, and [`bind_set_tail_keys`] binds it to the row key there.

use std::cell::RefCell;
use std::ops::ControlFlow;

use nodedb_query::working_field::WORKING_FIELD_MARK;
use sqlparser::ast::{self, Expr};

use super::order_by::{ConstantKey, constant_key};
use super::post_process::post_process;
use super::query_tail::QueryTail;
use crate::error::{Result, SqlError};
use crate::functions::registry::FunctionRegistry;
use crate::parser::normalize::normalize_ident;
use crate::planner::column_qualifiers::requalify;
use crate::planner::sort::{sort_ascending, sort_nulls_first};
use crate::resolver::ColumnScope;
use crate::resolver::columns::{ResolvedTable, TableScope};
use crate::resolver::derived::{infer_subquery_relation_and_star, open_subquery_relation};
use crate::resolver::expr::convert_expr;
use crate::temporal::TemporalScope;
use crate::types::{SortKey, SqlCatalog, SqlExpr, SqlPlan};

/// The working-key tag of a sort key that names an output column by position.
const POSITION_TAG: &str = "set_column:";

/// `plan`, the set operation of `query`, with `query`'s trailing clauses
/// applied to its combined rows. A query with no such clause keeps `plan`.
pub(in crate::planner::select) fn apply_set_tail(
    plan: SqlPlan,
    query: &ast::Query,
    catalog: &dyn SqlCatalog,
    functions: &FunctionRegistry,
    temporal: TemporalScope,
) -> Result<SqlPlan> {
    refuse_row_clauses(query)?;
    let tail = QueryTail {
        order_by: query.order_by.as_ref(),
        limit_clause: &query.limit_clause,
        fetch: query.fetch.as_ref(),
    };
    let (limit, offset) = tail.limit_offset()?;
    let sort_keys = match query.order_by.as_ref().map(|o| &o.kind) {
        Some(ast::OrderByKind::Expressions(exprs)) => {
            let (info, star) = infer_subquery_relation_and_star(
                catalog,
                "",
                query,
                Some(&plan),
                functions,
                temporal,
            )?;
            let columns = OutputColumns {
                names: star.into_iter().map(|column| column.name).collect(),
                open: info.open_schema,
            };
            exprs
                .iter()
                .map(|key| columns.sort_key(key, functions))
                .collect::<Result<Vec<_>>>()?
        }
        // `ORDER BY ALL` is refused before the body plans.
        Some(ast::OrderByKind::All(_)) | None => Vec::new(),
    };
    if sort_keys.is_empty() && limit.is_none() && offset == 0 {
        return Ok(plan);
    }
    post_process(plan, sort_keys, limit, offset)
}

/// `keys` with each output position bound to the row key at that position.
///
/// `row_keys` are the set operation's output row keys in SELECT-list order.
/// It is empty when a `*` reads a relation with no fixed column list. Each
/// row then keeps its own column names, so a key reads the column by name.
pub fn bind_set_tail_keys(keys: &[SortKey], row_keys: &[String]) -> Vec<SortKey> {
    keys.iter()
        .cloned()
        .map(|mut key| {
            requalify(
                &mut key.expr,
                &|_: &mut Option<String>, name: &mut String| {
                    let bound = split_position_key(name).map(|(position, output)| {
                        position
                            .checked_sub(1)
                            .and_then(|index| row_keys.get(index))
                            .map_or_else(|| output.to_string(), Clone::clone)
                    });
                    if let Some(bound) = bound {
                        *name = bound;
                    }
                },
            );
            key
        })
        .collect()
}

/// The sort key name of the output column `name` at 1-based `position`.
fn position_key(position: usize, name: &str) -> String {
    format!("{WORKING_FIELD_MARK}{POSITION_TAG}{position}:{name}")
}

/// The position and output name a [`position_key`] holds.
fn split_position_key(key: &str) -> Option<(usize, &str)> {
    let (position, name) = key
        .strip_prefix(WORKING_FIELD_MARK)?
        .strip_prefix(POSITION_TAG)?
        .split_once(':')?;
    Some((position.parse().ok()?, name))
}

/// A set operation locks no row and formats no result.
fn refuse_row_clauses(query: &ast::Query) -> Result<()> {
    if !query.locks.is_empty() {
        return Err(SqlError::FeatureNotSupported {
            detail: "FOR UPDATE / FOR SHARE is not allowed with UNION, INTERSECT or EXCEPT. \
                     Remove the locking clause"
                .into(),
        });
    }
    if let Some(clause) = &query.for_clause {
        return Err(SqlError::FeatureNotSupported {
            detail: format!(
                "'{clause}' is not supported after UNION, INTERSECT or EXCEPT. Remove the clause"
            ),
        });
    }
    Ok(())
}

/// The output columns of a set operation: the first branch's, in order.
struct OutputColumns {
    names: Vec<String>,
    /// Whether a `*` reads a relation with no fixed column list. No position
    /// is then known, and a name outside `names` can be a stored field.
    open: bool,
}

impl OutputColumns {
    fn sort_key(&self, key: &ast::OrderByExpr, functions: &FunctionRegistry) -> Result<SortKey> {
        let expr = match constant_key(&key.expr) {
            Some(constant) => self.at(constant)?,
            None => self.bind(&key.expr, functions)?,
        };
        Ok(SortKey {
            expr,
            ascending: sort_ascending(&key.options)?,
            nulls_first: sort_nulls_first(&key.options)?,
        })
    }

    /// The column a positional key names.
    fn at(&self, constant: ConstantKey) -> Result<SqlExpr> {
        let position = match constant {
            ConstantKey::Position(position) => position,
            ConstantKey::NonInteger => {
                return Err(SqlError::Parse {
                    detail: "non-integer constant in ORDER BY".into(),
                });
            }
        };
        if self.open {
            return Err(SqlError::FeatureNotSupported {
                detail: format!(
                    "ORDER BY position {position} is not supported over a set operation whose \
                     `*` reads a relation with no fixed column list. Name the column instead"
                ),
            });
        }
        usize::try_from(position)
            .ok()
            .and_then(|position| {
                let name = self.names.get(position.checked_sub(1)?)?;
                Some(column(position_key(position, name)))
            })
            .ok_or_else(|| SqlError::InvalidColumnReference {
                detail: format!("ORDER BY position {position} is not in select list"),
                secondary: None,
            })
    }

    /// A key that is no position: an output name, or an expression over
    /// output names.
    fn bind(&self, expr: &Expr, functions: &FunctionRegistry) -> Result<SqlExpr> {
        if let Expr::Identifier(ident) = expr {
            let name = normalize_ident(ident);
            let key = self.row_name(&name)?;
            return Ok(column(key.unwrap_or(name)));
        }
        // An unaliased expression column goes by its own text (`count(*)`).
        let text = crate::planner::select::helpers::unaliased_item_name(expr);
        if let Some(index) = self.only_index(&text)? {
            return Ok(column(position_key(index + 1, &text)));
        }
        refuse_unevaluable(expr, functions)?;

        // Any name resolves here. `row_name` checks each against the output.
        let scope = TableScope::single(ResolvedTable {
            name: WORKING_FIELD_MARK.to_string(),
            alias: None,
            info: open_subquery_relation(WORKING_FIELD_MARK),
        })?;
        let mut converted = convert_expr(expr, &ColumnScope::Relations(&scope))?;
        let failure = RefCell::new(None);
        requalify(
            &mut converted,
            &|_: &mut Option<String>, name: &mut String| match self.row_name(name) {
                Ok(Some(key)) => *name = key,
                Ok(None) => {}
                Err(error) => {
                    failure.borrow_mut().get_or_insert(error);
                }
            },
        );
        match failure.into_inner() {
            Some(error) => Err(error),
            None => Ok(converted),
        }
    }

    /// The sort key name of the output column `name`. `None` when the rows
    /// hold the column under `name` itself.
    fn row_name(&self, name: &str) -> Result<Option<String>> {
        let index = self.only_index(name)?;
        if self.open {
            return Ok(None);
        }
        match index {
            Some(index) => Ok(Some(position_key(index + 1, name))),
            None => Err(SqlError::UnknownColumn {
                table: "the set operation result".into(),
                column: name.to_string(),
            }),
        }
    }

    /// The index of the one output column named `name`, if any. Two columns
    /// of that name are ambiguous.
    fn only_index(&self, name: &str) -> Result<Option<usize>> {
        let mut matches = self
            .names
            .iter()
            .enumerate()
            .filter(|(_, column)| column.as_str() == name)
            .map(|(index, _)| index);
        let first = matches.next();
        if matches.next().is_some() {
            return Err(SqlError::AmbiguousColumn {
                column: name.to_string(),
            });
        }
        // Past an open `*` the position of a name is unknown.
        Ok(if self.open { None } else { first })
    }
}

/// An unqualified column reference.
fn column(name: String) -> SqlExpr {
    SqlExpr::Column { table: None, name }
}

/// Refuse a key the sort over the combined rows cannot evaluate.
fn refuse_unevaluable(expr: &Expr, functions: &FunctionRegistry) -> Result<()> {
    let found = ast::visit_expressions(expr, |node| match node {
        Expr::CompoundIdentifier(_) => ControlFlow::Break(Some(node.to_string())),
        Expr::Subquery(_) | Expr::Exists { .. } | Expr::InSubquery { .. } => {
            ControlFlow::Break(None)
        }
        Expr::Function(function) if function.over.is_some() => ControlFlow::Break(None),
        _ => ControlFlow::Continue(()),
    });
    match found {
        ControlFlow::Break(Some(qualified)) => Err(SqlError::InvalidColumnReference {
            detail: format!(
                "ORDER BY over a set operation reads its output columns, so '{qualified}' \
                 cannot be qualified. Name the output column or its position"
            ),
            secondary: None,
        }),
        ControlFlow::Break(None) => Err(unevaluable(expr)),
        ControlFlow::Continue(()) if crate::aggregate_walk::contains_aggregate(expr, functions) => {
            Err(unevaluable(expr))
        }
        ControlFlow::Continue(()) => Ok(()),
    }
}

fn unevaluable(expr: &Expr) -> SqlError {
    SqlError::FeatureNotSupported {
        detail: format!(
            "ORDER BY '{expr}' over a set operation cannot compute an aggregate, a window \
             function or a subquery. Name the output column or its position"
        ),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::EngineType;
    use crate::valid_time::test_catalog::{Catalog, collection, plan};

    fn catalog() -> Catalog {
        Catalog(vec![
            collection("t", EngineType::DocumentStrict, false),
            collection("u", EngineType::DocumentStrict, false),
            collection("s", EngineType::DocumentSchemaless, false),
        ])
    }

    /// The sort keys, limit and offset of the tail `sql` plans to.
    fn tail(sql: &str) -> (Vec<SortKey>, Option<usize>, usize) {
        match plan(sql, &catalog()).expect(sql) {
            SqlPlan::Subquery {
                input,
                sort_keys,
                limit,
                offset,
                ..
            } => {
                assert!(
                    matches!(
                        *input,
                        SqlPlan::Union { .. } | SqlPlan::Intersect { .. } | SqlPlan::Except { .. }
                    ),
                    "{sql}: {input:?}"
                );
                (sort_keys, limit, offset)
            }
            other => panic!("{sql}: expected a tail, got {other:?}"),
        }
    }

    fn names(keys: &[SortKey]) -> Vec<String> {
        keys.iter()
            .map(|key| match &key.expr {
                SqlExpr::Column { table: None, name } => name.clone(),
                other => panic!("expected a bare column, got {other:?}"),
            })
            .collect()
    }

    #[test]
    fn every_set_operation_takes_the_tail() {
        for op in ["UNION", "UNION ALL", "INTERSECT", "EXCEPT"] {
            let (keys, limit, offset) = tail(&format!(
                "SELECT v FROM t {op} SELECT v FROM u ORDER BY v DESC LIMIT 2 OFFSET 1"
            ));
            assert_eq!(names(&keys), [position_key(1, "v")], "{op}");
            assert!(!keys[0].ascending, "{op}");
            assert_eq!((limit, offset), (Some(2), 1), "{op}");
        }
        let (keys, limit, _) =
            tail("SELECT v FROM t UNION SELECT v FROM u FETCH FIRST 3 ROWS ONLY");
        assert!(keys.is_empty());
        assert_eq!(limit, Some(3));
    }

    #[test]
    fn a_set_operation_with_no_tail_stays_bare() {
        let planned = plan("SELECT v FROM t UNION ALL SELECT v FROM u", &catalog()).expect("plans");
        assert!(matches!(planned, SqlPlan::Union { .. }), "{planned:?}");
    }

    /// A name, a position and an expression bind to the same column.
    #[test]
    fn keys_bind_to_output_positions() {
        let (keys, ..) =
            tail("SELECT id, v AS x FROM t UNION SELECT id, v FROM u ORDER BY 2, id, x + 1");
        assert_eq!(
            names(&keys[..2]),
            [position_key(2, "x"), position_key(1, "id")]
        );
        let bound = bind_set_tail_keys(&keys, &["id".to_string(), "v".to_string()]);
        assert_eq!(names(&bound[..2]), ["v", "id"]);
        let SqlExpr::BinaryOp { left, .. } = &bound[2].expr else {
            panic!("expected an expression key, got {:?}", bound[2].expr);
        };
        assert!(matches!(&**left, SqlExpr::Column { name, .. } if name == "v"));
        // With no positions, each key reads the column by its output name.
        assert_eq!(names(&bind_set_tail_keys(&keys, &[])[..2]), ["x", "id"]);
    }

    /// An unaliased expression column goes by its own text.
    #[test]
    fn a_key_matches_an_expression_column_by_its_text() {
        let (keys, ..) =
            tail("SELECT count(*) FROM t UNION ALL SELECT count(*) FROM u ORDER BY COUNT(*)");
        assert_eq!(names(&keys), [position_key(1, "count(*)")]);
    }

    /// A schemaless `*` has no column list, so a name passes unchecked.
    #[test]
    fn a_schemaless_star_sorts_by_name() {
        let (keys, ..) = tail("SELECT * FROM s UNION SELECT * FROM s ORDER BY anything");
        assert_eq!(names(&keys), ["anything"]);
        assert!(matches!(
            plan(
                "SELECT * FROM s UNION SELECT * FROM s ORDER BY 1",
                &catalog()
            ),
            Err(SqlError::FeatureNotSupported { .. })
        ));
    }

    #[test]
    fn a_key_outside_the_output_is_refused() {
        let run = |order: &str| {
            plan(
                &format!("SELECT v FROM t UNION SELECT v FROM u ORDER BY {order}"),
                &catalog(),
            )
        };
        for order in ["nope", "nope + 1", "id"] {
            assert!(
                matches!(run(order), Err(SqlError::UnknownColumn { .. })),
                "{order}: {:?}",
                run(order)
            );
        }
        for order in ["2", "0", "-1", "t.v", "lower(t.v)"] {
            assert!(
                matches!(run(order), Err(SqlError::InvalidColumnReference { .. })),
                "{order}: {:?}",
                run(order)
            );
        }
        assert!(matches!(run("1.5"), Err(SqlError::Parse { .. })));
        for order in ["max(v)", "row_number() OVER ()", "(SELECT v FROM t)"] {
            assert!(
                matches!(run(order), Err(SqlError::FeatureNotSupported { .. })),
                "{order}: {:?}",
                run(order)
            );
        }
        assert!(matches!(
            plan(
                "SELECT v, id AS v FROM t UNION SELECT v, id FROM u ORDER BY v",
                &catalog()
            ),
            Err(SqlError::AmbiguousColumn { .. })
        ));
    }

    #[test]
    fn a_negative_bound_and_a_lock_are_refused() {
        for clause in ["LIMIT -1", "OFFSET -1"] {
            let sql = format!("SELECT v FROM t UNION SELECT v FROM u {clause}");
            assert!(
                matches!(
                    plan(&sql, &catalog()),
                    Err(SqlError::InvalidLimitValue { .. })
                ),
                "{sql}: {:?}",
                plan(&sql, &catalog())
            );
        }
        let locked = plan(
            "SELECT v FROM t UNION SELECT v FROM u FOR UPDATE",
            &catalog(),
        );
        assert!(
            matches!(locked, Err(SqlError::FeatureNotSupported { .. })),
            "{locked:?}"
        );
    }
}
