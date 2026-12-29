// SPDX-License-Identifier: Apache-2.0

//! Positional keys: `ORDER BY 2` names the second SELECT-list column.
//!
//! An integer constant key names the output column at that position, as in
//! PostgreSQL. Each such key is rewritten before the clause plans, so every
//! plan reads it the way it reads a written key. `ORDER BY` and `DISTINCT
//! ON` take an aliased item as its alias and any other item as its
//! expression. `GROUP BY` takes the item's expression.
//!
//! A `*` counts as the columns it expands into. A position outside the list
//! is SQLSTATE `42P10`. A non-integer number is SQLSTATE `42601`. A position
//! at or after a star over a relation with no fixed column list is refused.

use std::borrow::Cow;

use sqlparser::ast;

use super::star_columns::{StarColumns, StarExpansion};
use crate::error::{Result, SqlError};

/// The clause a positional key belongs to.
#[derive(Clone, Copy)]
enum Clause {
    OrderBy,
    GroupBy,
    DistinctOn,
}

impl Clause {
    fn name(self) -> &'static str {
        match self {
            Clause::OrderBy => "ORDER BY",
            Clause::GroupBy => "GROUP BY",
            Clause::DistinctOn => "DISTINCT ON",
        }
    }
}

/// `order_by` with each positional key replaced by the column it names.
/// Borrowed unchanged when no key is positional.
pub(in crate::planner::select) fn resolve_order_positions<'a>(
    order_by: Option<&'a ast::OrderBy>,
    items: &[ast::SelectItem],
    stars: &mut StarColumns<'_>,
) -> Result<Option<Cow<'a, ast::OrderBy>>> {
    let Some(order_by) = order_by else {
        return Ok(None);
    };
    let ast::OrderByKind::Expressions(exprs) = &order_by.kind else {
        return Ok(Some(Cow::Borrowed(order_by)));
    };
    if !exprs.iter().any(|o| constant_key(&o.expr).is_some()) {
        return Ok(Some(Cow::Borrowed(order_by)));
    }
    let mut resolved = order_by.clone();
    if let ast::OrderByKind::Expressions(exprs) = &mut resolved.kind {
        for key in exprs.iter_mut() {
            if let Some(constant) = constant_key(&key.expr) {
                key.expr = column_at(Clause::OrderBy, constant, items, stars)?;
            }
        }
    }
    Ok(Some(Cow::Owned(resolved)))
}

/// `select` with each positional `DISTINCT ON` and `GROUP BY` key replaced
/// by the column it names. Borrowed unchanged when no key is positional.
pub(in crate::planner::select) fn resolve_select_positions<'a>(
    select: &'a ast::Select,
    stars: &mut StarColumns<'_>,
) -> Result<Cow<'a, ast::Select>> {
    let distinct_keys = match &select.distinct {
        Some(ast::Distinct::On(keys)) if keys.iter().any(|k| constant_key(k).is_some()) => Some(
            keys.iter()
                .map(|key| match constant_key(key) {
                    Some(constant) => {
                        column_at(Clause::DistinctOn, constant, &select.projection, stars)
                    }
                    None => Ok(key.clone()),
                })
                .collect::<Result<Vec<_>>>()?,
        ),
        Some(ast::Distinct::On(_) | ast::Distinct::Distinct | ast::Distinct::All) | None => None,
    };
    let group_keys = match &select.group_by {
        ast::GroupByExpr::Expressions(exprs, _) if exprs.iter().any(holds_group_position) => Some(
            exprs
                .iter()
                .map(|expr| group_key(expr, &select.projection, stars))
                .collect::<Result<Vec<_>>>()?,
        ),
        ast::GroupByExpr::Expressions(..) | ast::GroupByExpr::All(_) => None,
    };
    if distinct_keys.is_none() && group_keys.is_none() {
        return Ok(Cow::Borrowed(select));
    }
    let mut resolved = select.clone();
    if let Some(keys) = distinct_keys {
        resolved.distinct = Some(ast::Distinct::On(keys));
    }
    if let (Some(keys), ast::GroupByExpr::Expressions(exprs, _)) =
        (group_keys, &mut resolved.group_by)
    {
        *exprs = keys;
    }
    Ok(Cow::Owned(resolved))
}

/// Whether a GROUP BY key is positional, or is a grouping set holding one.
fn holds_group_position(expr: &ast::Expr) -> bool {
    match expr {
        ast::Expr::Rollup(sets) | ast::Expr::Cube(sets) | ast::Expr::GroupingSets(sets) => {
            sets.iter().flatten().any(holds_group_position)
        }
        other => constant_key(other).is_some(),
    }
}

/// A GROUP BY key with each position, at top level or inside a grouping
/// set, replaced by the column it names.
fn group_key(
    expr: &ast::Expr,
    items: &[ast::SelectItem],
    stars: &mut StarColumns<'_>,
) -> Result<ast::Expr> {
    match expr {
        ast::Expr::Rollup(sets) => Ok(ast::Expr::Rollup(group_sets(sets, items, stars)?)),
        ast::Expr::Cube(sets) => Ok(ast::Expr::Cube(group_sets(sets, items, stars)?)),
        ast::Expr::GroupingSets(sets) => {
            Ok(ast::Expr::GroupingSets(group_sets(sets, items, stars)?))
        }
        other => match constant_key(other) {
            Some(constant) => column_at(Clause::GroupBy, constant, items, stars),
            None => Ok(other.clone()),
        },
    }
}

/// The sets of a grouping set with each position replaced.
fn group_sets(
    sets: &[Vec<ast::Expr>],
    items: &[ast::SelectItem],
    stars: &mut StarColumns<'_>,
) -> Result<Vec<Vec<ast::Expr>>> {
    let mut resolved = Vec::with_capacity(sets.len());
    for set in sets {
        let mut keys = Vec::with_capacity(set.len());
        for expr in set {
            keys.push(group_key(expr, items, stars)?);
        }
        resolved.push(keys);
    }
    Ok(resolved)
}

/// A numeric constant written as a key.
#[derive(Clone, Copy)]
pub(in crate::planner::select) enum ConstantKey {
    /// An integer: the 1-based position it names. PostgreSQL folds a
    /// negated integer into one, so `-1` is position -1.
    Position(i64),
    /// A number that is no 32-bit integer, such as `1.5` or `1e3`.
    NonInteger,
}

/// The numeric constant a key is, when it is one.
pub(in crate::planner::select) fn constant_key(expr: &ast::Expr) -> Option<ConstantKey> {
    let (digits, negated) = match expr {
        ast::Expr::Value(value) => (number_text(&value.value)?, false),
        ast::Expr::UnaryOp {
            op: ast::UnaryOperator::Minus,
            expr,
        } => match expr.as_ref() {
            ast::Expr::Value(value) => (number_text(&value.value)?, true),
            _ => return None,
        },
        _ => return None,
    };
    Some(match digits.parse::<i32>() {
        Ok(n) if negated => ConstantKey::Position(-i64::from(n)),
        Ok(n) => ConstantKey::Position(i64::from(n)),
        Err(_) => ConstantKey::NonInteger,
    })
}

/// The text of a number literal.
fn number_text(value: &ast::Value) -> Option<&str> {
    match value {
        ast::Value::Number(digits, _) => Some(digits.as_str()),
        _ => None,
    }
}

/// The expression the output column `constant` names in `clause`.
fn column_at(
    clause: Clause,
    constant: ConstantKey,
    items: &[ast::SelectItem],
    stars: &mut StarColumns<'_>,
) -> Result<ast::Expr> {
    let position = match constant {
        ConstantKey::Position(position) => position,
        ConstantKey::NonInteger => {
            return Err(SqlError::Parse {
                detail: format!("non-integer constant in {}", clause.name()),
            });
        }
    };
    let out_of_range = || SqlError::InvalidColumnReference {
        detail: format!(
            "{} position {position} is not in select list",
            clause.name()
        ),
        secondary: None,
    };
    let target = usize::try_from(position)
        .ok()
        .filter(|target| *target >= 1)
        .ok_or_else(out_of_range)?;
    let mut counted = 0usize;
    for item in items {
        match item {
            ast::SelectItem::Wildcard(_) | ast::SelectItem::QualifiedWildcard(..) => {
                let columns = match stars.expand(item)? {
                    StarExpansion::Columns(columns) => columns,
                    // A position inside the fixed columns before the open
                    // relation names one of them.
                    StarExpansion::Open { fixed, .. } if target <= counted + fixed.len() => {
                        return fixed
                            .into_iter()
                            .nth(target - counted - 1)
                            .ok_or_else(out_of_range);
                    }
                    StarExpansion::Open { relation, .. } => {
                        return Err(SqlError::FeatureNotSupported {
                            detail: format!(
                                "{} position {position} falls at or after a `*` over \"{relation}\", \
                                 which has no fixed column list. Name the column instead",
                                clause.name()
                            ),
                        });
                    }
                };
                // A position before `counted` returned at an earlier item.
                let width = columns.len();
                if target <= counted + width {
                    return columns
                        .into_iter()
                        .nth(target - counted - 1)
                        .ok_or_else(out_of_range);
                }
                counted += width;
            }
            ast::SelectItem::UnnamedExpr(_)
            | ast::SelectItem::ExprWithAlias { .. }
            | ast::SelectItem::ExprWithAliases { .. } => {
                counted += 1;
                if counted == target {
                    return item_key(clause, item, items, stars)?.ok_or_else(out_of_range);
                }
            }
        }
    }
    Err(out_of_range())
}

/// The output name an item publishes when it is an explicit `AS` alias or a
/// bare/qualified column reference.
fn item_output_name(item: &ast::SelectItem) -> Option<String> {
    match item {
        ast::SelectItem::ExprWithAlias { alias, .. } => {
            Some(crate::parser::normalize::normalize_ident(alias))
        }
        ast::SelectItem::UnnamedExpr(expr) => match unwrap_nested(expr) {
            ast::Expr::Identifier(ident) => Some(crate::parser::normalize::normalize_ident(ident)),
            ast::Expr::CompoundIdentifier(parts) => {
                parts.last().map(crate::parser::normalize::normalize_ident)
            }
            _ => None,
        },
        _ => None,
    }
}

/// Whether any `ExprWithAlias` in `items` introduces an alias equal to `name`.
fn has_explicit_alias(items: &[ast::SelectItem], name: &str) -> bool {
    items.iter().any(|other| {
        matches!(
            other,
            ast::SelectItem::ExprWithAlias { alias, .. }
                if crate::parser::normalize::normalize_ident(alias) == name
        )
    })
}

/// Whether `expr` is a window function call (`fn(...) OVER (...)`).
fn is_window_expr(expr: &ast::Expr) -> bool {
    matches!(unwrap_nested(expr), ast::Expr::Function(func) if func.over.is_some())
}

fn unwrap_nested(mut expr: &ast::Expr) -> &ast::Expr {
    while let ast::Expr::Nested(inner) = expr {
        expr = inner;
    }
    expr
}

/// Protect a positional item expression from being misinterpreted downstream:
/// wrap numeric constants in parentheses so they are not re-read as positions,
/// and qualify a bare input column when an explicit SELECT alias shares its
/// name so the alias pass never shadows the stored column.
fn positional_expr(
    clause: Clause,
    expr: &ast::Expr,
    items: &[ast::SelectItem],
    stars: &mut StarColumns<'_>,
) -> Result<ast::Expr> {
    if constant_key(expr).is_some() {
        return Ok(ast::Expr::Nested(Box::new(expr.clone())));
    }
    if matches!(clause, Clause::OrderBy | Clause::DistinctOn)
        && let ast::Expr::Identifier(ident) = unwrap_nested(expr)
    {
        let name = crate::parser::normalize::normalize_ident(ident);
        if has_explicit_alias(items, &name)
            && let Some(qualified) = stars.qualify_column(ident)?
        {
            return Ok(qualified);
        }
    }
    Ok(expr.clone())
}

/// The key a positional reference to `item` reads, when the item has one.
///
/// An item that is itself a number keys by its value. Parentheses keep it
/// apart from a position, so no later clause reads it as one. When two items
/// share an output name (whether through `AS` or an unaliased column), an
/// ORDER BY / DISTINCT ON position falls back to the item's expression so
/// distinct columns do not collapse to a colliding alias; bare column
/// expressions colliding with an explicit alias are qualified with their
/// owning relation so the alias pass reads the stored column.
fn item_key(
    clause: Clause,
    item: &ast::SelectItem,
    items: &[ast::SelectItem],
    stars: &mut StarColumns<'_>,
) -> Result<Option<ast::Expr>> {
    match (item, clause) {
        (ast::SelectItem::ExprWithAlias { expr, alias }, Clause::OrderBy | Clause::DistinctOn) => {
            let target = crate::parser::normalize::normalize_ident(alias);
            let duplicated = items
                .iter()
                .filter(|other| item_output_name(other).as_deref() == Some(target.as_str()))
                .count()
                > 1;
            if duplicated && !is_window_expr(expr) {
                Ok(Some(positional_expr(clause, expr, items, stars)?))
            } else {
                Ok(Some(ast::Expr::Identifier(alias.clone())))
            }
        }
        (ast::SelectItem::ExprWithAlias { expr, .. }, Clause::GroupBy)
        | (ast::SelectItem::UnnamedExpr(expr), _) => {
            Ok(Some(positional_expr(clause, expr, items, stars)?))
        }
        (
            ast::SelectItem::ExprWithAliases { .. }
            | ast::SelectItem::Wildcard(_)
            | ast::SelectItem::QualifiedWildcard(..),
            _,
        ) => Ok(None),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::catalog::SqlCatalogError;
    use crate::functions::registry::FunctionRegistry;
    use crate::types::{CollectionInfo, ColumnInfo, EngineType, SqlCatalog, SqlDataType};
    use sqlparser::dialect::GenericDialect;
    use sqlparser::parser::Parser;

    /// `t (a, b, c)` and `u (x, y)` are strict. `s` is schemaless.
    struct Catalog;

    fn relation(name: &str, engine: EngineType, columns: &[&str]) -> CollectionInfo {
        CollectionInfo {
            name: name.into(),
            engine,
            columns: columns
                .iter()
                .map(|c| ColumnInfo {
                    name: (*c).into(),
                    data_type: SqlDataType::Int64,
                    nullable: true,
                    is_primary_key: false,
                    default: None,
                    raw_type: None,
                    int_width: None,
                    float_width: None,
                })
                .collect(),
            primary_key: None,
            has_auto_tier: false,
            indexes: Vec::new(),
            bitemporal: false,
            primary: nodedb_types::PrimaryEngine::Document,
            vector_primary: None,
            partition_strategy: nodedb_types::PartitionStrategy::CollectionHomed,
            open_schema: CollectionInfo::open_schema_for(engine),
            text_indexes: None,
            vector_indexes: None,
        }
    }

    impl SqlCatalog for Catalog {
        fn get_collection(
            &self,
            _: nodedb_types::DatabaseId,
            name: &str,
        ) -> std::result::Result<Option<CollectionInfo>, SqlCatalogError> {
            Ok(match name {
                "t" => Some(relation("t", EngineType::DocumentStrict, &["a", "b", "c"])),
                "u" => Some(relation("u", EngineType::DocumentStrict, &["x", "y"])),
                "s" => Some(relation("s", EngineType::DocumentSchemaless, &[])),
                _ => None,
            })
        }
    }

    fn query(sql: &str) -> ast::Query {
        match Parser::parse_sql(&GenericDialect {}, sql)
            .expect("parse")
            .remove(0)
        {
            ast::Statement::Query(query) => *query,
            other => panic!("expected a query, got {other:?}"),
        }
    }

    fn select_of(query: &ast::Query) -> &ast::Select {
        match query.body.as_ref() {
            ast::SetExpr::Select(select) => select,
            other => panic!("expected a SELECT, got {other:?}"),
        }
    }

    /// The ORDER BY keys of `sql` after its positions resolve.
    fn order_keys(sql: &str) -> Result<Vec<String>> {
        let q = query(sql);
        let select = select_of(&q);
        let functions = FunctionRegistry::new();
        let mut stars = StarColumns::new(&select.from, &Catalog, &functions, Default::default());
        let resolved =
            resolve_order_positions(q.order_by.as_ref(), &select.projection, &mut stars)?
                .expect("order by");
        let ast::OrderByKind::Expressions(exprs) = &resolved.kind else {
            panic!("expected expressions");
        };
        Ok(exprs.iter().map(|o| o.expr.to_string()).collect())
    }

    /// `sql`'s SELECT after its DISTINCT ON and GROUP BY positions resolve.
    fn select_keys(sql: &str) -> Result<ast::Select> {
        let q = query(sql);
        let select = select_of(&q);
        let functions = FunctionRegistry::new();
        let mut stars = StarColumns::new(&select.from, &Catalog, &functions, Default::default());
        Ok(resolve_select_positions(select, &mut stars)?.into_owned())
    }

    fn group_keys(select: &ast::Select) -> Vec<String> {
        match &select.group_by {
            ast::GroupByExpr::Expressions(exprs, _) => {
                exprs.iter().map(ToString::to_string).collect()
            }
            ast::GroupByExpr::All(_) => panic!("expected GROUP BY expressions"),
        }
    }

    #[test]
    fn a_position_names_its_item() {
        let keys =
            order_keys("SELECT a % 2 AS parity, count(*) FROM t GROUP BY 1 ORDER BY 2 DESC, 1")
                .expect("resolves");
        assert_eq!(keys, ["count(*)", "parity"]);
        // GROUP BY reads the item's expression, never its alias.
        let select =
            select_keys("SELECT a % 2 AS parity, count(*) FROM t GROUP BY 1").expect("resolves");
        assert_eq!(group_keys(&select), ["a % 2"]);
        let select =
            select_keys("SELECT a, b, count(*) FROM t GROUP BY ROLLUP (1, 2)").expect("resolves");
        assert_eq!(group_keys(&select), ["ROLLUP (a, b)"]);
    }

    /// An item that is a number keys by its value. The key is no position,
    /// so `GROUP BY 1` over `SELECT 2, count(*)` never reads `count(*)`.
    #[test]
    fn a_numeric_item_keys_by_its_value() {
        let select = select_keys("SELECT 2, count(*) FROM t GROUP BY 1").expect("resolves");
        assert_eq!(group_keys(&select), ["(2)"]);
        let keys = order_keys("SELECT a, 1 FROM t ORDER BY 2").expect("resolves");
        assert_eq!(keys, ["(1)"]);
    }

    #[test]
    fn a_distinct_on_position_names_its_item() {
        let select =
            select_keys("SELECT DISTINCT ON (2) a, b % 2 AS parity FROM t ORDER BY parity, a")
                .expect("resolves");
        let Some(ast::Distinct::On(keys)) = &select.distinct else {
            panic!("expected DISTINCT ON");
        };
        assert_eq!(keys[0].to_string(), "parity");
    }

    /// A position outside the SELECT list is SQLSTATE `42P10`, with
    /// PostgreSQL's message.
    #[test]
    fn a_position_outside_the_list_is_an_invalid_column_reference() {
        for (sql, detail) in [
            (
                "SELECT a FROM t ORDER BY 2",
                "ORDER BY position 2 is not in select list",
            ),
            (
                "SELECT a FROM t ORDER BY 0",
                "ORDER BY position 0 is not in select list",
            ),
            (
                "SELECT a FROM t ORDER BY -1",
                "ORDER BY position -1 is not in select list",
            ),
            (
                "SELECT * FROM t ORDER BY 4",
                "ORDER BY position 4 is not in select list",
            ),
        ] {
            assert_eq!(
                order_keys(sql),
                Err(SqlError::InvalidColumnReference {
                    detail: detail.into(),
                    secondary: None,
                }),
                "{sql}"
            );
        }
        for (sql, detail) in [
            (
                "SELECT a, count(*) FROM t GROUP BY 3",
                "GROUP BY position 3 is not in select list",
            ),
            (
                "SELECT a FROM t GROUP BY ROLLUP (0)",
                "GROUP BY position 0 is not in select list",
            ),
            (
                "SELECT DISTINCT ON (3) a, b FROM t",
                "DISTINCT ON position 3 is not in select list",
            ),
        ] {
            assert_eq!(
                select_keys(sql).map(|_| ()),
                Err(SqlError::InvalidColumnReference {
                    detail: detail.into(),
                    secondary: None,
                }),
                "{sql}"
            );
        }
    }

    #[test]
    fn a_non_integer_constant_is_a_syntax_error() {
        assert_eq!(
            order_keys("SELECT a FROM t ORDER BY 1.5"),
            Err(SqlError::Parse {
                detail: "non-integer constant in ORDER BY".into()
            })
        );
    }

    /// A star counts as the columns it lists: a join's left side, then its
    /// right side. Each column is named through its relation.
    #[test]
    fn a_position_counts_the_columns_a_star_lists() {
        for (sql, expected) in [
            ("SELECT * FROM t ORDER BY 1", vec!["\"t\".\"a\""]),
            (
                "SELECT * FROM t ORDER BY 3, 2",
                vec!["\"t\".\"c\"", "\"t\".\"b\""],
            ),
            ("SELECT a, * FROM t ORDER BY 3", vec!["\"t\".\"b\""]),
            ("SELECT *, a + 1 FROM t ORDER BY 4", vec!["a + 1"]),
            ("SELECT *, a + 1 FROM t ORDER BY 2", vec!["\"t\".\"b\""]),
            (
                "SELECT * FROM t JOIN u ON t.a = u.x ORDER BY 4",
                vec!["\"u\".\"x\""],
            ),
            (
                "SELECT u.*, t.* FROM t JOIN u ON t.a = u.x ORDER BY 3",
                vec!["\"t\".\"a\""],
            ),
            (
                "SELECT * FROM t AS p JOIN u ON p.a = u.x ORDER BY 2",
                vec!["\"p\".\"b\""],
            ),
            // A position before a schemaless star names no star column.
            ("SELECT a, * FROM s ORDER BY 1", vec!["a"]),
        ] {
            assert_eq!(order_keys(sql).expect(sql), expected, "{sql}");
        }
        let select = select_keys("SELECT DISTINCT ON (2) * FROM t ORDER BY b").expect("resolves");
        let Some(ast::Distinct::On(keys)) = &select.distinct else {
            panic!("expected DISTINCT ON");
        };
        assert_eq!(keys[0].to_string(), "\"t\".\"b\"");
        let select = select_keys("SELECT *, count(*) FROM t GROUP BY 1, 2, 3").expect("resolves");
        assert_eq!(
            group_keys(&select),
            ["\"t\".\"a\"", "\"t\".\"b\"", "\"t\".\"c\""]
        );
    }

    /// A position naming an unaliased column or aliased expression whose
    /// output name collides with another SELECT item always selects its own
    /// item rather than the colliding alias.
    #[test]
    fn a_position_over_a_shared_output_name_picks_its_own_item() {
        assert_eq!(
            order_keys("SELECT b AS a, a FROM t ORDER BY 2").expect("resolves"),
            ["\"t\".\"a\""]
        );
        assert_eq!(
            order_keys("SELECT a, b AS a FROM t ORDER BY 1").expect("resolves"),
            ["\"t\".\"a\""]
        );
        assert_eq!(
            order_keys("SELECT a, b AS a FROM t ORDER BY 2").expect("resolves"),
            ["b"]
        );
        assert_eq!(
            order_keys("SELECT b AS a, a FROM t ORDER BY 1, 2").expect("resolves"),
            ["b", "\"t\".\"a\""]
        );
        // Chained alias collision: position 2 falls back to `b`, which collides
        // with `c AS b`, so `b` is qualified to `"t"."b"`.
        assert_eq!(
            order_keys("SELECT a, b AS a, c AS b FROM t ORDER BY 2").expect("resolves"),
            ["\"t\".\"b\""]
        );
        // Join: unique column `a` from `t` is qualified to `"t"."a"`.
        assert_eq!(
            order_keys("SELECT u.x AS a, a FROM t JOIN u ON t.b = u.y ORDER BY 2")
                .expect("resolves"),
            ["\"t\".\"a\""]
        );
        // DISTINCT ON position 2 over shared name also qualifies stored `a`.
        let select =
            select_keys("SELECT DISTINCT ON (2) b AS a, a FROM t ORDER BY 2, 1").expect("resolves");
        let Some(ast::Distinct::On(keys)) = &select.distinct else {
            panic!("expected DISTINCT ON");
        };
        assert_eq!(keys[0].to_string(), "\"t\".\"a\"");
    }

    /// A star column keeps its relation's qualifier, so a SELECT alias of the
    /// same name never takes its place.
    #[test]
    fn a_star_column_is_never_an_alias_of_the_same_name() {
        assert_eq!(
            order_keys("SELECT *, b AS a FROM t ORDER BY 1").expect("resolves"),
            ["\"t\".\"a\""]
        );
        // Position 4 is the alias item, which ORDER BY names by its alias.
        assert_eq!(
            order_keys("SELECT *, b AS a FROM t ORDER BY 4").expect("resolves"),
            ["a"]
        );
        let select = select_keys("SELECT DISTINCT ON (1) *, b AS a FROM t").expect("resolves");
        let Some(ast::Distinct::On(keys)) = &select.distinct else {
            panic!("expected DISTINCT ON");
        };
        assert_eq!(keys[0].to_string(), "\"t\".\"a\"");
        let select = select_keys("SELECT *, b AS a FROM t GROUP BY 1, 2, 3").expect("resolves");
        assert_eq!(
            group_keys(&select),
            ["\"t\".\"a\"", "\"t\".\"b\"", "\"t\".\"c\""]
        );
    }

    /// A star over a derived table counts the body's SELECT list in order,
    /// duplicate names included.
    #[test]
    fn a_position_counts_a_derived_table_star() {
        for (sql, expected) in [
            (
                "SELECT * FROM (SELECT b, a FROM t) d ORDER BY 1",
                "\"d\".\"b\"",
            ),
            (
                "SELECT * FROM (SELECT b, a FROM t) d (x, y) ORDER BY 2",
                "\"d\".\"y\"",
            ),
            (
                "SELECT * FROM (SELECT *, b AS a FROM t) d ORDER BY 4",
                "\"d\".\"a\"",
            ),
        ] {
            assert_eq!(order_keys(sql).expect(sql), [expected], "{sql}");
        }
        assert!(matches!(
            order_keys("SELECT * FROM (SELECT b, a FROM t) d ORDER BY 3"),
            Err(SqlError::InvalidColumnReference { .. })
        ));
    }

    /// A schemaless star has no fixed column list, so a position at or after
    /// it is refused and names the position.
    #[test]
    fn a_position_at_or_after_a_schemaless_star_is_refused() {
        for sql in [
            "SELECT * FROM s ORDER BY 1",
            "SELECT a, * FROM s ORDER BY 2",
            "SELECT * FROM t JOIN s ON t.a = s.a ORDER BY 5",
        ] {
            match order_keys(sql) {
                Err(SqlError::FeatureNotSupported { detail }) => {
                    assert!(detail.contains("position"), "{sql}: {detail}");
                    assert!(detail.contains("no fixed column list"), "{sql}: {detail}");
                }
                other => panic!("{sql}: expected a refusal, got {other:?}"),
            }
        }
        // A join star lists the strict side's columns before the schemaless one.
        assert_eq!(
            order_keys("SELECT * FROM t JOIN s ON t.a = s.a ORDER BY 2").expect("resolves"),
            ["\"t\".\"b\""]
        );
        match select_keys("SELECT DISTINCT ON (1) * FROM s") {
            Err(SqlError::FeatureNotSupported { detail }) => {
                assert!(detail.starts_with("DISTINCT ON position 1"), "{detail}");
            }
            other => panic!("expected a refusal, got {other:?}"),
        }
    }
}
