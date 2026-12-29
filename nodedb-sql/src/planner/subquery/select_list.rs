// SPDX-License-Identifier: Apache-2.0

//! Scalar subqueries used as SELECT-list expressions.
//!
//! Each scalar subquery of a SELECT item plans as the scalar join a WHERE
//! scalar plans as: a scalar cross join, or a scalar left join keyed on its
//! correlation columns. The item then reads the value the join attaches.
//! The joins sit above the rows WHERE keeps, and above the groups of a
//! grouped query. A SELECT-list scalar never makes its query an aggregate.
//!
//! A scalar inside an aggregate call, in its arguments or its FILTER, is read
//! by each input row. Its join sits below the groups instead.

use std::ops::ControlFlow;

use sqlparser::ast::{self, Expr, SetExpr, Visit, VisitMut, Visitor, VisitorMut};

use crate::error::{Result, SqlError};
use crate::functions::registry::FunctionRegistry;
use crate::parser::normalize::normalize_ident;
use crate::planner::select::helpers::unaliased_item_name;
use crate::resolver::columns::TableScope;
use crate::types::SqlCatalog;

use super::extract::{SubqueryJoin, scalar_value_scope};
use super::scalar::try_plan_scalar_subquery;

/// The SELECT list of a query whose items hold scalar subqueries.
pub(crate) struct SelectListScalars {
    /// The SELECT list, each scalar subquery replaced by the reference to its
    /// value. An item that held one carries an alias.
    pub items: Vec<ast::SelectItem>,
    /// The SELECT list, each scalar subquery outside an aggregate call
    /// replaced by NULL. A grouped query plans its groups from it, so no
    /// value of `joins` reaches them.
    pub null_items: Vec<ast::SelectItem>,
    /// One scalar join per subquery outside an aggregate call, in
    /// SELECT-list order.
    pub joins: Vec<SubqueryJoin>,
    /// One scalar join per subquery inside an aggregate call. They attach
    /// their values to the rows the aggregate reads.
    pub input_joins: Vec<SubqueryJoin>,
    /// The working qualifier each join of either list keys its value under.
    pub qualifiers: Vec<String>,
}

impl SelectListScalars {
    /// `SelectListScalars` carrying no SELECT-list scalar subqueries so
    /// post-aggregate tails (`HAVING` quantified subqueries) can share
    /// [`crate::planner::select::plan_grouped_scalars`].
    pub(crate) fn without_scalars(items: &[ast::SelectItem]) -> Self {
        let owned = items.to_vec();
        Self {
            null_items: owned.clone(),
            items: owned,
            joins: Vec::new(),
            input_joins: Vec::new(),
            qualifiers: Vec::new(),
        }
    }

    /// How many scalar subqueries the SELECT list holds.
    pub(crate) fn count(&self) -> usize {
        self.joins.len() + self.input_joins.len()
    }

    /// `scope` with each scalar's working qualifier added. Only a qualified
    /// reference reaches one, so an item reads its value as
    /// `<qualifier>.<column>`.
    pub(crate) fn item_scope(&self, scope: &TableScope) -> Result<TableScope> {
        scalar_value_scope(scope, self.qualifiers.clone())
    }
}

/// What planning the scalar subqueries of a SELECT list reads.
pub(crate) struct SelectListQuery<'a> {
    pub items: &'a [ast::SelectItem],
    /// The scope of the query the SELECT list belongs to.
    pub outer: &'a TableScope,
    /// The position of the first scalar here among the query's scalars. The
    /// WHERE clause's scalars come first, so each scalar has its own
    /// qualifier.
    pub first_index: usize,
    pub catalog: &'a dyn SqlCatalog,
    pub functions: &'a FunctionRegistry,
    pub temporal: crate::TemporalScope,
}

/// Plan the scalar subqueries of a SELECT list. `None` when no item holds
/// one outside a nested query.
pub(crate) fn extract_select_list_scalars(
    query: SelectListQuery<'_>,
) -> Result<Option<SelectListScalars>> {
    if !holds_select_list_scalar(query.items) {
        return Ok(None);
    }
    let mut rewriter = ScalarRewriter {
        query: &query,
        inside_aggregates: true,
        aggregate_depth: 0,
        query_depth: 0,
        joins: Vec::new(),
        input_joins: Vec::new(),
        qualifiers: Vec::new(),
        error: None,
    };
    let mut items = Vec::with_capacity(query.items.len());
    let mut null_items = Vec::with_capacity(query.items.len());
    for item in query.items {
        let Some((expr, alias)) = item_expr(item).filter(|(expr, _)| holds_scalar(expr)) else {
            items.push(item.clone());
            null_items.push(item.clone());
            continue;
        };
        let alias = scalar_item_alias(expr, alias);
        let mut rewritten = expr.clone();
        rewriter.rewrite(&mut rewritten, true)?;
        let mut nulled = rewritten.clone();
        let _ = VisitMut::visit(&mut nulled, &mut NullScalars { query_depth: 0 });
        rewriter.rewrite(&mut rewritten, false)?;
        items.push(ast::SelectItem::ExprWithAlias {
            expr: rewritten,
            alias: alias.clone(),
        });
        null_items.push(ast::SelectItem::ExprWithAlias {
            expr: nulled,
            alias,
        });
    }
    let keyed = |joins: Vec<SubqueryJoin>| {
        joins
            .into_iter()
            .map(|join| join.keyed_on_rows_of(query.outer))
            .collect()
    };
    Ok(Some(SelectListScalars {
        items,
        null_items,
        joins: keyed(rewriter.joins),
        input_joins: keyed(rewriter.input_joins),
        qualifiers: rewriter.qualifiers,
    }))
}

/// Whether a SELECT item holds a scalar subquery outside a nested query.
pub(crate) fn holds_select_list_scalar(items: &[ast::SelectItem]) -> bool {
    items
        .iter()
        .filter_map(item_expr)
        .any(|(expr, _)| holds_scalar(expr))
}

/// Working key referencing SELECT-list item `index` by position when two
/// items share an output name (for example two unaliased `EXISTS` columns).
pub(crate) fn scalar_order_item_key(index: usize) -> String {
    format!(
        "{}scalar_item_{index}",
        nodedb_query::working_field::WORKING_FIELD_MARK
    )
}

/// Parse a working key produced by [`scalar_order_item_key`].
pub(crate) fn parse_scalar_order_item_key(name: &str) -> Option<usize> {
    name.strip_prefix(nodedb_query::working_field::WORKING_FIELD_MARK)?
        .strip_prefix("scalar_item_")?
        .parse()
        .ok()
}

/// `order_by` with each key that is an item holding a scalar subquery, as a
/// position resolves to or as written out, replaced by the item's alias.
/// The key then reads the value the item projects. `None` when no key is
/// such an item.
///
/// The returned items spell that alias out. A single-table SELECT drops its
/// table qualifiers later, which changes the text an unaliased item is
/// named by, and the key and the item keep one name only when it is written.
/// When two SELECT items share an output name, each sort key carries the
/// item's positional working key instead so distinct items never collapse to
/// the first matching alias.
pub(crate) fn name_scalar_sort_keys(
    order_by: &ast::OrderBy,
    items: &[ast::SelectItem],
) -> Option<(ast::OrderBy, Vec<ast::SelectItem>)> {
    let mut renamed = order_by.clone();
    let ast::OrderByKind::Expressions(keys) = &mut renamed.kind else {
        return None;
    };
    let mut named = items.to_vec();
    let mut changed = false;
    let item_names: Vec<Option<String>> = items
        .iter()
        .map(|item| {
            let (expr, alias) = item_expr(item)?;
            Some(normalize_ident(&scalar_item_alias(expr, alias)))
        })
        .collect();
    for key in keys.iter_mut() {
        if !holds_scalar(&key.expr) {
            continue;
        }
        let found = items.iter().enumerate().find_map(|(index, item)| {
            let (expr, alias) = item_expr(item)?;
            (*expr == key.expr).then(|| (index, scalar_item_alias(expr, alias)))
        });
        if let Some((index, alias)) = found {
            let target_name = normalize_ident(&alias);
            let duplicated = item_names
                .iter()
                .filter(|n| n.as_deref() == Some(target_name.as_str()))
                .count()
                > 1;
            let key_ident = if duplicated {
                ast::Ident::with_quote('"', scalar_order_item_key(index))
            } else {
                alias.clone()
            };
            named[index] = ast::SelectItem::ExprWithAlias {
                expr: std::mem::replace(&mut key.expr, Expr::Identifier(key_ident)),
                alias,
            };
            changed = true;
        }
    }
    changed.then_some((renamed, named))
}

/// Output names attached to unaliased SELECT items that hold a scalar subquery.
pub(crate) fn unnamed_scalar_output_names(items: &[ast::SelectItem]) -> Vec<String> {
    items
        .iter()
        .filter_map(|item| match item {
            ast::SelectItem::UnnamedExpr(expr) if holds_scalar(expr) => {
                Some(scalar_item_name(expr))
            }
            _ => None,
        })
        .collect()
}

/// The output name of an item that holds a scalar subquery: its alias, or
/// the name [`scalar_item_name`] gives it.
fn scalar_item_alias(expr: &Expr, alias: Option<&ast::Ident>) -> ast::Ident {
    match alias {
        Some(alias) => alias.clone(),
        None => ast::Ident::with_quote('"', scalar_item_name(expr)),
    }
}

/// The expression and alias of a SELECT item that has one.
fn item_expr(item: &ast::SelectItem) -> Option<(&Expr, Option<&ast::Ident>)> {
    match item {
        ast::SelectItem::UnnamedExpr(expr) => Some((expr, None)),
        ast::SelectItem::ExprWithAlias { expr, alias } => Some((expr, Some(alias))),
        ast::SelectItem::ExprWithAliases { .. }
        | ast::SelectItem::Wildcard(_)
        | ast::SelectItem::QualifiedWildcard(..) => None,
    }
}

/// Whether `expr` holds a scalar subquery outside a nested query.
fn holds_scalar(expr: &Expr) -> bool {
    let mut finder = ScalarFinder {
        query_depth: 0,
        found: false,
    };
    let _ = Visit::visit(expr, &mut finder);
    finder.found
}

/// The output name of an unaliased item that holds a scalar subquery.
///
/// A bare subquery takes the name of its one SELECT item, as PostgreSQL
/// names it. Any wider expression takes its text, as every other unaliased
/// computed item does.
fn scalar_item_name(expr: &Expr) -> String {
    let mut bare = expr;
    while let Expr::Nested(inner) = bare {
        bare = inner.as_ref();
    }
    if matches!(bare, Expr::Exists { .. }) {
        return "exists".to_string();
    }
    if let Expr::Subquery(query) = bare
        && let SetExpr::Select(select) = query.body.as_ref()
        && let [item] = select.projection.as_slice()
    {
        match item {
            ast::SelectItem::ExprWithAlias { alias, .. } => return normalize_ident(alias),
            ast::SelectItem::UnnamedExpr(Expr::Identifier(ident)) => {
                return normalize_ident(ident);
            }
            ast::SelectItem::UnnamedExpr(Expr::CompoundIdentifier(parts)) => {
                if let Some(last) = parts.last() {
                    return normalize_ident(last);
                }
            }
            ast::SelectItem::UnnamedExpr(inner) => return unaliased_item_name(inner),
            ast::SelectItem::ExprWithAliases { .. }
            | ast::SelectItem::Wildcard(_)
            | ast::SelectItem::QualifiedWildcard(..) => {}
        }
    }
    unaliased_item_name(expr)
}

/// Finds a scalar subquery outside a nested query.
struct ScalarFinder {
    query_depth: usize,
    found: bool,
}

impl Visitor for ScalarFinder {
    type Break = ();

    fn pre_visit_query(&mut self, _query: &ast::Query) -> ControlFlow<()> {
        self.query_depth += 1;
        ControlFlow::Continue(())
    }

    fn post_visit_query(&mut self, _query: &ast::Query) -> ControlFlow<()> {
        self.query_depth = self.query_depth.saturating_sub(1);
        ControlFlow::Continue(())
    }

    fn pre_visit_expr(&mut self, expr: &Expr) -> ControlFlow<()> {
        if self.query_depth == 0
            && matches!(
                expr,
                Expr::Subquery(_) | Expr::InSubquery { .. } | Expr::Exists { .. }
            )
        {
            self.found = true;
            return ControlFlow::Break(());
        }
        ControlFlow::Continue(())
    }
}

/// Replaces each scalar subquery outside a nested query by the reference
/// to its value, and plans its join.
///
/// One pass takes the subqueries inside aggregate calls, or the ones outside
/// them. A window call is no aggregate here: it reads finished rows.
///
/// The walk visits the replacement's children, never the subquery's own
/// body, so a subquery nested in it stays with its own query.
struct ScalarRewriter<'q, 'a> {
    query: &'q SelectListQuery<'a>,
    /// Whether this pass takes the subqueries inside aggregate calls.
    inside_aggregates: bool,
    /// How many aggregate calls enclose the expression.
    aggregate_depth: usize,
    query_depth: usize,
    joins: Vec<SubqueryJoin>,
    input_joins: Vec<SubqueryJoin>,
    qualifiers: Vec<String>,
    /// The first planning error. The walk stops at it.
    error: Option<SqlError>,
}

impl ScalarRewriter<'_, '_> {
    /// Rewrite the subqueries of `expr` that are inside an aggregate call, or
    /// those outside one.
    fn rewrite(&mut self, expr: &mut Expr, inside_aggregates: bool) -> Result<()> {
        self.inside_aggregates = inside_aggregates;
        self.aggregate_depth = 0;
        let _ = VisitMut::visit(expr, self);
        self.error.take().map_or(Ok(()), Err)
    }

    fn is_aggregate_call(&self, expr: &Expr) -> bool {
        matches!(expr, Expr::Function(call) if call.over.is_none()
            && self.query.functions.is_aggregate(&call.name.to_string().to_ascii_lowercase()))
    }

    fn next_index(&self) -> usize {
        self.query.first_index + self.joins.len() + self.input_joins.len()
    }

    fn take(&mut self, join: SubqueryJoin, qualifier: String) {
        if self.inside_aggregates {
            self.input_joins.push(join);
        } else {
            self.joins.push(join);
        }
        self.qualifiers.push(qualifier);
    }
}

impl VisitorMut for ScalarRewriter<'_, '_> {
    type Break = ();

    fn pre_visit_query(&mut self, _query: &mut ast::Query) -> ControlFlow<()> {
        self.query_depth += 1;
        ControlFlow::Continue(())
    }

    fn post_visit_query(&mut self, _query: &mut ast::Query) -> ControlFlow<()> {
        self.query_depth = self.query_depth.saturating_sub(1);
        ControlFlow::Continue(())
    }

    fn post_visit_expr(&mut self, expr: &mut Expr) -> ControlFlow<()> {
        if self.query_depth == 0 && self.is_aggregate_call(expr) {
            self.aggregate_depth = self.aggregate_depth.saturating_sub(1);
        }
        ControlFlow::Continue(())
    }

    fn pre_visit_expr(&mut self, expr: &mut Expr) -> ControlFlow<()> {
        if self.query_depth != 0 {
            return ControlFlow::Continue(());
        }
        if self.is_aggregate_call(expr) {
            self.aggregate_depth += 1;
            return ControlFlow::Continue(());
        }
        if self.inside_aggregates != (self.aggregate_depth > 0) {
            return ControlFlow::Continue(());
        }
        let q = self.query;
        match super::quantified_scalar::rewrite_quantified_operand(
            expr,
            self.next_index(),
            q.outer,
            q.catalog,
            q.functions,
            q.temporal,
        ) {
            Ok(Some(planned)) => {
                self.take(planned.join, planned.qualifier);
                return ControlFlow::Continue(());
            }
            Ok(None) => {}
            Err(error) => {
                self.error = Some(error);
                return ControlFlow::Break(());
            }
        }
        let Expr::Subquery(subquery) = &*expr else {
            return ControlFlow::Continue(());
        };
        let index = self.next_index();
        let planned = match try_plan_scalar_subquery(
            subquery,
            index,
            q.outer,
            q.catalog,
            q.functions,
            q.temporal,
        ) {
            Ok(Some(scalar)) => scalar,
            Ok(None) => {
                self.error = Some(no_scalar(subquery));
                return ControlFlow::Break(());
            }
            Err(error) => {
                self.error = Some(error);
                return ControlFlow::Break(());
            }
        };
        self.take(planned.join, planned.qualifier);
        *expr = Expr::Nested(Box::new(planned.replacement_expr));
        ControlFlow::Continue(())
    }
}

/// Replaces each scalar subquery outside a nested query by NULL.
struct NullScalars {
    query_depth: usize,
}

impl VisitorMut for NullScalars {
    type Break = ();

    fn pre_visit_query(&mut self, _query: &mut ast::Query) -> ControlFlow<()> {
        self.query_depth += 1;
        ControlFlow::Continue(())
    }

    fn post_visit_query(&mut self, _query: &mut ast::Query) -> ControlFlow<()> {
        self.query_depth = self.query_depth.saturating_sub(1);
        ControlFlow::Continue(())
    }

    fn pre_visit_expr(&mut self, expr: &mut Expr) -> ControlFlow<()> {
        if self.query_depth == 0
            && matches!(
                expr,
                Expr::Subquery(_) | Expr::InSubquery { .. } | Expr::Exists { .. }
            )
        {
            *expr = Expr::Value(ast::Value::Null.into());
        }
        ControlFlow::Continue(())
    }
}

/// The error for a SELECT-list subquery no scalar plan takes.
///
/// A SELECT of other than one column is the PostgreSQL syntax error
/// (SQLSTATE `42601`). Any other body is a typed refusal.
fn no_scalar(subquery: &ast::Query) -> SqlError {
    match subquery.body.as_ref() {
        SetExpr::Select(select)
            if select.projection.len() != 1
                || matches!(
                    select.projection.as_slice(),
                    [ast::SelectItem::Wildcard(_) | ast::SelectItem::QualifiedWildcard(..)]
                ) =>
        {
            SqlError::Parse {
                detail: "subquery must return only one column".into(),
            }
        }
        _ => SqlError::FeatureNotSupported {
            detail: "a scalar subquery in the SELECT list must be one SELECT of one \
                     expression; a set operation or a schema-qualified column is not \
                     supported there"
                .into(),
        },
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::parser::statement::parse_sql;
    use sqlparser::ast::Statement;

    fn items(sql: &str) -> Vec<ast::SelectItem> {
        let statements = parse_sql(sql).expect("parse");
        let Statement::Query(query) = &statements[0] else {
            panic!("expected query");
        };
        let SetExpr::Select(select) = query.body.as_ref() else {
            panic!("expected select");
        };
        select.projection.clone()
    }

    /// A top-level scalar, IN, or EXISTS subquery in an item counts.
    #[test]
    fn only_a_top_level_subquery_is_a_select_list_scalar() {
        assert!(holds_select_list_scalar(&items(
            "SELECT 1 + (SELECT count(*) FROM o) AS n FROM u"
        )));
        assert!(!holds_select_list_scalar(&items(
            "SELECT id, count(*) FROM u"
        )));
        assert!(holds_select_list_scalar(&items(
            "SELECT id IN (SELECT (SELECT 1) FROM o) FROM u"
        )));
        assert!(holds_select_list_scalar(&items(
            "SELECT EXISTS (SELECT 1 FROM o) FROM u"
        )));
    }

    /// A bare subquery takes the name of its one item. A wider expression
    /// takes its text.
    #[test]
    fn an_unaliased_scalar_item_takes_a_name() {
        let names: Vec<String> = items(
            "SELECT (SELECT max(o.amount) AS top FROM o), (SELECT o.k FROM o), \
             (SELECT count(*) FROM o), 1 + (SELECT 2) FROM u",
        )
        .iter()
        .filter_map(item_expr)
        .map(|(expr, _)| scalar_item_name(expr))
        .collect();
        assert_eq!(names[0], "top");
        assert_eq!(names[1], "k");
        assert_eq!(names[2], "count(*)");
        assert_eq!(names[3], "1 + (select 2)");
    }

    /// A NULL takes each subquery's place in the item a grouped query plans
    /// its groups from.
    #[test]
    fn the_grouped_items_read_null_for_each_scalar() {
        let mut expr = match &items("SELECT count(*) + (SELECT 1) FROM u")[0] {
            ast::SelectItem::UnnamedExpr(expr) => expr.clone(),
            other => panic!("expected an expression, got {other:?}"),
        };
        let _ = VisitMut::visit(&mut expr, &mut NullScalars { query_depth: 0 });
        assert_eq!(expr.to_string(), "count(*) + NULL");
    }

    #[test]
    fn select_list_and_case_quantified_subqueries_lower_with_array_agg_and_coalesce() {
        use crate::types::{
            CollectionInfo, ColumnInfo, EngineType, JoinType, SqlDataType, SqlPlan,
        };
        use crate::valid_time::test_catalog::{Catalog, plan};

        let col = |name: &str, data_type: SqlDataType, is_primary_key: bool| ColumnInfo {
            name: name.to_string(),
            data_type,
            nullable: !is_primary_key,
            is_primary_key,
            default: None,
            raw_type: None,
            int_width: None,
            float_width: None,
        };
        let tbl = |name: &str| CollectionInfo {
            name: name.into(),
            engine: EngineType::DocumentStrict,
            columns: vec![
                col("id", SqlDataType::String, true),
                col("n", SqlDataType::Int64, false),
            ],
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
        };
        let cat = Catalog(vec![tbl("t"), tbl("s")]);

        for sql in [
            "SELECT n = ANY (SELECT n FROM s) AS a, n > SOME (SELECT n FROM s) AS b FROM t",
            "SELECT CASE WHEN n = ALL (SELECT n FROM s) THEN 'yes' ELSE 'no' END AS flag FROM t",
        ] {
            let planned = plan(sql, &cat).expect(sql);
            let SqlPlan::Subquery { input, .. } = planned else {
                panic!("expected Subquery tail for `{sql}`, got {planned:?}");
            };
            assert!(
                matches!(
                    *input,
                    SqlPlan::Join {
                        join_type: JoinType::ScalarCross,
                        ..
                    }
                ),
                "expected ScalarCross Join for `{sql}`, got {input:?}"
            );
        }

        let corr = plan(
            "SELECT CASE WHEN n = ANY (SELECT n FROM s WHERE s.id = t.id) THEN 1 ELSE 0 END FROM t",
            &cat,
        )
        .expect("correlated CASE quantified subquery");
        let SqlPlan::Subquery { input, .. } = corr else {
            panic!("expected Subquery tail, got {corr:?}");
        };
        assert!(matches!(
            *input,
            SqlPlan::Join {
                join_type: JoinType::ScalarLeft,
                ..
            }
        ));
    }

    #[test]
    fn fromless_in_and_exists_select_list_plans_eight_scalar_joins() {
        use crate::types::{
            CollectionInfo, ColumnInfo, EngineType, JoinType, Projection, SqlDataType, SqlExpr,
            SqlPlan,
        };
        use crate::valid_time::test_catalog::{Catalog, plan};

        let col = |name: &str, data_type: SqlDataType, is_primary_key: bool| ColumnInfo {
            name: name.to_string(),
            data_type,
            nullable: !is_primary_key,
            is_primary_key,
            default: None,
            raw_type: None,
            int_width: None,
            float_width: None,
        };
        let tbl = |name: &str| CollectionInfo {
            name: name.into(),
            engine: EngineType::DocumentStrict,
            columns: vec![col("id", SqlDataType::Int64, true)],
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
        };
        let cat = Catalog(vec![tbl("items"), tbl("empty_t")]);

        let sql = "SELECT 1 IN (SELECT id FROM items), \
                          99 IN (SELECT id FROM items), \
                          1 NOT IN (SELECT id FROM items), \
                          99 NOT IN (SELECT id FROM items), \
                          EXISTS (SELECT 1 FROM items), \
                          NOT EXISTS (SELECT 1 FROM items), \
                          EXISTS (SELECT 1 FROM empty_t), \
                          NOT EXISTS (SELECT 1 FROM empty_t)";
        let planned = plan(sql, &cat).expect("plan FROM-less IN/EXISTS");
        let SqlPlan::Join {
            join_type,
            projection,
            ..
        } = planned
        else {
            panic!("expected Join root, got {planned:?}");
        };
        assert_eq!(join_type, JoinType::ScalarCross);
        assert_eq!(projection.len(), 8);
        for (i, item) in projection.iter().enumerate() {
            assert!(
                matches!(
                    item,
                    Projection::Computed {
                        expr: SqlExpr::QuantifiedCompare { .. },
                        ..
                    }
                ),
                "column {i} should be Computed(QuantifiedCompare), got {item:?}"
            );
        }
    }

    #[test]
    fn order_by_position_resolves_unnamed_scalar_and_exists_items() {
        use crate::types::{CollectionInfo, ColumnInfo, EngineType, SqlDataType, SqlExpr, SqlPlan};
        use crate::valid_time::test_catalog::{Catalog, plan};

        let col = |name: &str, data_type: SqlDataType, is_primary_key: bool| ColumnInfo {
            name: name.to_string(),
            data_type,
            nullable: !is_primary_key,
            is_primary_key,
            default: None,
            raw_type: None,
            int_width: None,
            float_width: None,
        };
        let make_tbl = |name: &str, engine: EngineType, open_schema: bool| CollectionInfo {
            name: name.into(),
            engine,
            columns: vec![
                col("id", SqlDataType::Int64, true),
                col("n", SqlDataType::Int64, false),
                col("a", SqlDataType::Int64, false),
                col("k", SqlDataType::Bool, false),
            ],
            primary_key: Some("id".into()),
            has_auto_tier: false,
            indexes: Vec::new(),
            bitemporal: false,
            primary: nodedb_types::PrimaryEngine::Document,
            vector_primary: None,
            partition_strategy: nodedb_types::PartitionStrategy::CollectionHomed,
            open_schema,
            text_indexes: None,
            vector_indexes: None,
        };

        for (engine, open) in [
            (EngineType::DocumentStrict, false),
            (EngineType::DocumentSchemaless, true),
        ] {
            let cat = Catalog(vec![
                make_tbl("t", engine, open),
                make_tbl("u", engine, open),
            ]);

            for sql1 in [
                "SELECT (n > (SELECT min(n) FROM t)) FROM t ORDER BY 1",
                "SELECT (x.n > (SELECT min(z.n) FROM t z)) FROM t x ORDER BY 1",
                "SELECT (x.n > (SELECT min(z.n) FROM t z)) FROM t x \
                 ORDER BY (x.n > (SELECT min(z.n) FROM t z))",
            ] {
                let planned1 =
                    plan(sql1, &cat).unwrap_or_else(|e| panic!("{engine:?} `{sql1}`: {e}"));
                let SqlPlan::Subquery { sort_keys, .. } = planned1 else {
                    panic!("expected Subquery tail for `{sql1}`, got {planned1:?}");
                };
                assert_eq!(sort_keys.len(), 1);
                assert!(
                    matches!(
                        &sort_keys[0].expr,
                        SqlExpr::BinaryOp {
                            op: crate::types::BinaryOp::Gt,
                            ..
                        }
                    ),
                    "{engine:?}: expected substituted Gt sort key, got {:?}",
                    sort_keys[0].expr
                );
            }

            let sql2 = "SELECT CASE WHEN (NOT EXISTS (SELECT 1 FROM u z WHERE z.a = x.a AND z.k)) \
                        THEN nullif(-1, y.a) ELSE length('x') END \
                        FROM t x LEFT JOIN u y ON x.id = y.id ORDER BY 1";
            let planned2 = plan(sql2, &cat).unwrap_or_else(|e| panic!("{engine:?} `{sql2}`: {e}"));
            let SqlPlan::Subquery {
                input, sort_keys, ..
            } = planned2
            else {
                panic!("expected Subquery tail for `{sql2}`, got {planned2:?}");
            };
            let expected_alias = "case when (not exists (select 1 from u z where z.a = x.a and z.k)) \
                                  then nullif(-1, y.a) else length('x') end";
            assert_eq!(sort_keys.len(), 1);
            assert!(
                matches!(
                    &sort_keys[0].expr,
                    SqlExpr::Column { table: None, name } if name == expected_alias
                ),
                "{engine:?}: expected bare output alias sort key, got {:?}",
                sort_keys[0].expr
            );
            assert!(
                matches!(
                    input.as_ref(),
                    SqlPlan::Join { projection, .. }
                        if matches!(
                            projection.as_slice(),
                            [crate::types::Projection::Computed { expr: SqlExpr::Case { .. }, alias }]
                                if alias == expected_alias
                        )
                ),
                "{engine:?}: expected Join projecting matching CASE alias, got {input:?}"
            );

            // Two unaliased EXISTS items share the display name "exists" but
            // ORDER BY 1, 2 must sort by two distinct scalar expressions.
            for sql_dual in [
                "SELECT EXISTS (SELECT 1 FROM u z WHERE z.a = x.a), \
                        EXISTS (SELECT 1 FROM u z WHERE z.a = x.id) \
                 FROM t x ORDER BY 1, 2",
                "SELECT EXISTS (SELECT 1 FROM u z WHERE z.a = x.a) AS flag, \
                        EXISTS (SELECT 1 FROM u z WHERE z.a = x.id) AS flag \
                 FROM t x ORDER BY 1, 2",
                "SELECT EXISTS (SELECT 1 FROM u z WHERE z.a = x.a), \
                        EXISTS (SELECT 1 FROM u z WHERE z.a = x.id) \
                 FROM t x GROUP BY x.id, x.a ORDER BY 1, 2",
                "SELECT EXISTS (SELECT 1 FROM u z WHERE z.a = x.a), \
                        EXISTS (SELECT 1 FROM u z WHERE z.a = x.id) \
                 FROM t x JOIN u y ON x.id = y.id ORDER BY 1, 2",
            ] {
                let planned =
                    plan(sql_dual, &cat).unwrap_or_else(|e| panic!("{engine:?} `{sql_dual}`: {e}"));
                let SqlPlan::Subquery { sort_keys, .. } = planned else {
                    panic!("expected Subquery tail for `{sql_dual}`, got {planned:?}");
                };
                assert_eq!(sort_keys.len(), 2, "{sql_dual}");
                let k0 = format!("{:?}", sort_keys[0].expr);
                let k1 = format!("{:?}", sort_keys[1].expr);
                assert_ne!(
                    k0, k1,
                    "{engine:?} `{sql_dual}`: second sort key collapsed onto first: {k0}"
                );
                assert!(
                    k0.contains("scalar_0_") && k1.contains("scalar_1_"),
                    "{engine:?} `{sql_dual}`: expected scalar_0 and scalar_1, got k0={k0}, k1={k1}"
                );
            }
        }
    }
}
