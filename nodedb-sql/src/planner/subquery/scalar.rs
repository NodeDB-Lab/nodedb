// SPDX-License-Identifier: Apache-2.0

//! Scalar subqueries: `col > (SELECT <expression> FROM tbl ...)`.
//!
//! An uncorrelated scalar joins as a scalar cross join. A correlated one
//! plans in [`super::scalar_correlated`].

use std::hash::{DefaultHasher, Hash, Hasher};

use nodedb_query::working_field::WORKING_FIELD_MARK;
use sqlparser::ast::{self, Expr, SetExpr};

use crate::error::Result;
use crate::functions::registry::FunctionRegistry;
use crate::resolver::columns::TableScope;
use crate::types::*;

use super::extract::SubqueryJoin;

/// Result of planning a scalar subquery.
pub(super) struct ScalarSubqueryResult {
    pub(super) join: SubqueryJoin,
    /// `<qualifier>.<value column>`: the comparison's reference to the value.
    pub(super) replacement_expr: Expr,
    /// The working qualifier the joined row keys the value under.
    pub(super) qualifier: String,
}

/// Plan a scalar subquery (e.g., `(SELECT AVG(amount) FROM orders)`).
///
/// Rewrites `col > (SELECT AVG(amount) FROM orders)` as a scalar cross join
/// with the subquery's rows, then the filter `col > <qualifier>.<value key>`.
///
/// The subquery's one SELECT item is aliased to the working value key, so
/// every plan shape writes the value under that key: an aggregate renames
/// its output to the alias, and an expression or column is a computed entry
/// that writes under it. The subquery's rows join as a derived side named
/// by a working qualifier. No outer column can name `<qualifier>.<value
/// key>`, and the response star never shows a working key.
///
/// The scalar cross join pairs every outer row with the subquery's single
/// row. A subquery of zero rows attaches NULL. More than one row is a
/// cardinality error (SQLSTATE `21000`).
///
/// `index` is the subquery's position among the scalar subqueries of one
/// query: its WHERE clause first, then its SELECT list. `outer` is the
/// enclosing query's scope. A subquery that
/// reads it plans as a scalar left join keyed on its correlation columns.
pub(super) fn try_plan_scalar_subquery(
    subquery: &ast::Query,
    index: usize,
    outer: &TableScope,
    catalog: &dyn SqlCatalog,
    functions: &FunctionRegistry,
    temporal: crate::TemporalScope,
) -> Result<Option<ScalarSubqueryResult>> {
    let value_key = scalar_value_key();
    let Some(aliased) = alias_scalar_item(subquery, &value_key) else {
        return Ok(None);
    };
    let qualifier = scalar_value_qualifier(index, subquery);
    if let Some(correlated) =
        super::scalar_correlated::try_plan_correlated(super::scalar_correlated::CorrelatedScalar {
            subquery,
            qualifier: &qualifier,
            outer,
            catalog,
            functions,
            temporal,
        })?
    {
        return Ok(Some(correlated));
    }
    let inner_plan = crate::planner::select::plan_query(&aliased, catalog, functions, temporal)?;

    let replacement = Expr::CompoundIdentifier(vec![
        ast::Ident::with_quote('"', qualifier.as_str()),
        ast::Ident::with_quote('"', value_key.as_str()),
    ]);

    Ok(Some(ScalarSubqueryResult {
        join: SubqueryJoin {
            // The scalar's one value pairs with every outer row, so the join
            // has no key.
            on: Vec::new(),
            outer_fields: Vec::new(),
            inner_plan: qualified_side(&qualifier, inner_plan),
            join_type: JoinType::ScalarCross,
            condition: None,
        },
        replacement_expr: replacement,
        qualifier,
    }))
}

/// The name inside the working key a scalar's value carries.
const SCALAR_VALUE_COLUMN: &str = "scalar_value";

/// The working key a scalar subquery's value carries in its own rows. It
/// holds no dot, so the join qualifies it with the scalar's side.
pub(crate) fn scalar_value_key() -> String {
    format!("{WORKING_FIELD_MARK}{SCALAR_VALUE_COLUMN}")
}

/// `query` with its one SELECT item aliased to `value_key`, or `None` when
/// the query is not a single-item SELECT of an expression.
///
/// A star, several items, a set operation and a schema-qualified column are
/// no scalar here.
fn alias_scalar_item(query: &ast::Query, value_key: &str) -> Option<ast::Query> {
    let mut aliased = query.clone();
    let SetExpr::Select(select) = aliased.body.as_mut() else {
        return None;
    };
    let [item] = select.projection.as_mut_slice() else {
        return None;
    };
    let expr = match item {
        ast::SelectItem::UnnamedExpr(expr) | ast::SelectItem::ExprWithAlias { expr, .. } => {
            expr.clone()
        }
        ast::SelectItem::ExprWithAliases { .. }
        | ast::SelectItem::QualifiedWildcard(..)
        | ast::SelectItem::Wildcard(_) => return None,
    };
    if matches!(&expr, Expr::CompoundIdentifier(parts) if parts.len() >= 3) {
        return None;
    }
    *item = ast::SelectItem::ExprWithAlias {
        expr,
        alias: ast::Ident::with_quote('"', value_key),
    };
    Some(aliased)
}

/// The working qualifier of the scalar subquery at position `index` of its
/// query.
///
/// It starts with the working-field mark, so no identifier names it and the
/// response star leaves its keys out. The position keeps two scalars of one
/// query apart. The hash of the subquery's text keeps a scalar nested in
/// another apart from it, since the outer text holds the inner one.
pub(super) fn scalar_value_qualifier(index: usize, subquery: &ast::Query) -> String {
    let mut hasher = DefaultHasher::new();
    subquery.to_string().hash(&mut hasher);
    format!(
        "{WORKING_FIELD_MARK}scalar_{index}_{:016x}",
        hasher.finish()
    )
}

/// `body` as a derived join side named `qualifier`: a one-definition CTE
/// whose outer query reads the definition under that alias. The join keys
/// the body's columns `<qualifier>.<column>`.
pub(super) fn qualified_side(qualifier: &str, body: SqlPlan) -> SqlPlan {
    SqlPlan::Cte(CtePlan {
        definitions: vec![(
            qualifier.to_string(),
            crate::planner::select::rekey_join_output(body),
        )],
        outer: Box::new(SqlPlan::Scan {
            collection: qualifier.to_string(),
            alias: Some(qualifier.to_string()),
            engine: EngineType::DocumentSchemaless,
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
    })
}

/// The working qualifier and the body of a scalar join side that
/// [`qualified_side`] built. `None` for any other plan.
///
/// The body's rows carry the value under [`scalar_value_key`]. A reader that
/// runs the body on its own takes it apart here.
pub(crate) fn scalar_side_body(side: SqlPlan) -> Option<(String, SqlPlan)> {
    split_side(side, |_| true).ok()
}

/// The body of a join side that [`qualified_side`] built under a working
/// qualifier. Any other plan, a user CTE included, comes back unchanged.
///
/// A correlated side keys its rows by working keys. A reader that tests
/// each row against those keys runs the body on its own.
pub(crate) fn working_side_body(side: SqlPlan) -> SqlPlan {
    match split_side(side, nodedb_query::working_field::is_working_field) {
        Ok((_, body)) => body,
        Err(side) => *side,
    }
}

/// The qualifier and body of a one-definition CTE whose outer query scans
/// that definition, when `accept` takes the qualifier. `side` back, boxed,
/// for any other plan.
fn split_side(
    side: SqlPlan,
    accept: impl Fn(&str) -> bool,
) -> std::result::Result<(String, SqlPlan), Box<SqlPlan>> {
    match side {
        SqlPlan::Cte(CtePlan {
            mut definitions,
            outer,
        }) if definitions.len() == 1
            && accept(&definitions[0].0)
            && matches!(
                outer.as_ref(),
                SqlPlan::Scan { collection, .. } if *collection == definitions[0].0
            ) =>
        {
            match definitions.pop() {
                Some(definition) => Ok(definition),
                None => Err(Box::new(SqlPlan::Cte(CtePlan { definitions, outer }))),
            }
        }
        other => Err(Box::new(other)),
    }
}

#[cfg(test)]
mod tests {
    use super::{alias_scalar_item, scalar_value_key, scalar_value_qualifier};
    use crate::parser::statement::parse_sql;
    use sqlparser::ast::{SelectItem, SetExpr, Statement};

    /// Every single-item SELECT is aliased to the value key, whatever its
    /// item computes. A star or several items are no scalar.
    #[test]
    fn the_scalar_item_takes_the_value_key() {
        let key = scalar_value_key();
        assert!(nodedb_query::working_field::is_working_field(&key));
        assert!(!key.contains('.'));
        for sql in [
            "SELECT AVG(amount) FROM orders",
            "SELECT ROUND(avg(o.amount)) FROM orders o",
            "SELECT o.amount FROM orders o ORDER BY o.amount DESC LIMIT 1",
            "SELECT o.amount * 2 AS twice FROM orders o",
        ] {
            let aliased = alias_scalar_item(&query(sql), &key).expect("a scalar");
            let SetExpr::Select(select) = aliased.body.as_ref() else {
                panic!("expected select: {sql}");
            };
            assert!(
                matches!(
                    &select.projection[..],
                    [SelectItem::ExprWithAlias { alias, .. }] if alias.value == key
                ),
                "{sql}"
            );
        }
        for sql in ["SELECT * FROM orders", "SELECT k, amount FROM orders"] {
            assert!(alias_scalar_item(&query(sql), &key).is_none(), "{sql}");
        }
    }

    fn query(sql: &str) -> sqlparser::ast::Query {
        let statements = parse_sql(sql).unwrap();
        let Statement::Query(query) = &statements[0] else {
            panic!("expected query");
        };
        (**query).clone()
    }

    /// The qualifier is a working key. Two scalars of one WHERE, and a
    /// scalar nested in another, each get their own.
    #[test]
    fn scalar_value_qualifiers_are_distinct_working_keys() {
        let outer =
            query("SELECT max(amount) FROM orders WHERE amount < (SELECT avg(amount) FROM orders)");
        let inner = query("SELECT avg(amount) FROM orders");
        let first = scalar_value_qualifier(0, &outer);
        assert!(nodedb_query::working_field::is_working_field(&first));
        assert!(nodedb_query::working_field::is_working_field(&format!(
            "{first}.{}",
            scalar_value_key()
        )));
        assert_ne!(first, scalar_value_qualifier(1, &outer));
        assert_ne!(first, scalar_value_qualifier(0, &inner));
        assert_eq!(first, scalar_value_qualifier(0, &outer));
    }
}
