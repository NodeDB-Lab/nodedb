// SPDX-License-Identifier: Apache-2.0

//! The correlation split every WHERE subquery shares.
//!
//! Each AND-ed equality between an outer column and an inner column of the
//! subquery's WHERE clause becomes a join key. Every other conjunct stays a
//! local predicate of the inner query. Any other read of an outer column is
//! refused with a typed error that names the subquery form.

use std::ops::ControlFlow;

use sqlparser::ast::{self, Visit, Visitor};

use crate::error::{Result, SqlError};
use crate::functions::registry::FunctionRegistry;
use crate::parser::normalize::normalize_ident;
use crate::planner::ast_helpers::flatten_and_expr;
use crate::planner::lateral::predicate_walk::holds_subquery;
use crate::resolver::ColumnScope;
use crate::resolver::columns::{BareColumn, TableScope};
use crate::resolver::expr::convert_expr;
use crate::types::SqlCatalog;

/// The kind of WHERE subquery a correlation split serves. Error texts name
/// it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum SubqueryForm {
    Exists,
    Scalar,
    In,
    Any,
    Some,
    All,
}

impl SubqueryForm {
    /// Where a refused construct sits, as an error text names it.
    pub(crate) fn place(self) -> &'static str {
        match self {
            Self::Exists => "inside EXISTS",
            Self::Scalar => "inside a scalar subquery",
            Self::In => "inside IN",
            Self::Any => "inside ANY",
            Self::Some => "inside SOME",
            Self::All => "inside ALL",
        }
    }

    /// Short name of the subquery construct.
    pub(crate) fn label(self) -> &'static str {
        match self {
            Self::Exists => "EXISTS",
            Self::Scalar => "a scalar subquery",
            Self::In => "IN",
            Self::Any => "ANY",
            Self::Some => "SOME",
            Self::All => "ALL",
        }
    }
}

/// A subquery body split into its correlation keys and its local part.
pub(crate) struct CorrelatedBody {
    /// The scope of the subquery's own FROM clause.
    pub local_scope: TableScope,
    /// Each correlation as an `(outer column, inner column)` pair.
    pub on: Vec<(String, String)>,
    /// The outer column of each `on` pair, named as the outer scope's rows
    /// key it. Over a join's merged rows that is `qualifier.column`.
    pub outer_fields: Vec<String>,
    /// The inner operand of each `on` pair, as written.
    pub inner_columns: Vec<ast::Expr>,
    /// The WHERE conjuncts that read no outer column.
    pub local_conjuncts: Vec<ast::Expr>,
}

impl CorrelatedBody {
    /// Whether the subquery reads any outer column.
    pub(crate) fn is_correlated(&self) -> bool {
        !self.on.is_empty()
    }
}

/// Split `select`, a subquery of the query `outer` scopes, into its
/// correlation keys and its local predicates.
pub(crate) fn split_correlation(
    select: &ast::Select,
    outer: &TableScope,
    form: SubqueryForm,
    catalog: &dyn SqlCatalog,
    functions: &FunctionRegistry,
    temporal: crate::TemporalScope,
) -> Result<CorrelatedBody> {
    let local = TableScope::resolve_from(catalog, functions, temporal, &select.from)?;
    split_over(select, local, outer, form)
}

/// [`split_correlation`] over an already resolved local scope.
pub(crate) fn split_over(
    select: &ast::Select,
    local: TableScope,
    outer: &TableScope,
    form: SubqueryForm,
) -> Result<CorrelatedBody> {
    refuse_outer_in_clauses(select, &local, outer, form)?;
    let nested = local.clone().nested_in(outer.clone());
    let mut body = CorrelatedBody {
        local_scope: local,
        on: Vec::new(),
        outer_fields: Vec::new(),
        inner_columns: Vec::new(),
        local_conjuncts: Vec::new(),
    };
    let Some(where_expr) = &select.selection else {
        return Ok(body);
    };
    let mut conjuncts = Vec::new();
    flatten_and_expr(where_expr, &mut conjuncts);
    for conjunct in conjuncts {
        if holds_subquery(&conjunct) {
            // The inner query plans a nested subquery itself. One that reads
            // this query's outer relations correlates two levels out.
            if references_outer(&conjunct, &body.local_scope, outer) {
                return Err(deeper_correlation(form));
            }
            body.local_conjuncts.push(conjunct);
            continue;
        }
        // The inner query checks a local conjunct when it plans. A conjunct
        // that reads the outer query never reaches it, so it is checked
        // here against the nested scope before it is classified.
        if !references_outer(&conjunct, &body.local_scope, outer) {
            body.local_conjuncts.push(conjunct);
            continue;
        }
        convert_expr(&conjunct, &ColumnScope::Relations(&nested))?;
        match correlation_pair(&conjunct, &body.local_scope, outer, form)? {
            Some(correlation) => {
                body.on.push(correlation.pair);
                body.outer_fields.push(correlation.outer_field);
                body.inner_columns.push(correlation.inner_expr);
            }
            None => body.local_conjuncts.push(conjunct),
        }
    }
    Ok(body)
}

/// Refuse an outer column in the clauses a correlation split cannot move
/// into a join key: GROUP BY and HAVING always, and the SELECT list of a
/// scalar or IN subquery. EXISTS discards its SELECT list.
fn refuse_outer_in_clauses(
    select: &ast::Select,
    local: &TableScope,
    outer: &TableScope,
    form: SubqueryForm,
) -> Result<()> {
    let refused = |clause: &str| SqlError::FeatureNotSupported {
        detail: format!(
            "an outer column in the {clause} {} is not supported; a correlated subquery \
             reads the outer query only through AND-ed equalities in its WHERE clause",
            form.place()
        ),
    };
    if form != SubqueryForm::Exists {
        for item in &select.projection {
            match item {
                ast::SelectItem::UnnamedExpr(expr)
                | ast::SelectItem::ExprWithAlias { expr, .. }
                | ast::SelectItem::ExprWithAliases { expr, .. } => {
                    if references_outer(expr, local, outer) {
                        return Err(refused("SELECT list"));
                    }
                }
                ast::SelectItem::QualifiedWildcard(..) | ast::SelectItem::Wildcard(_) => {}
            }
        }
    }
    if let ast::GroupByExpr::Expressions(exprs, _) = &select.group_by
        && exprs.iter().any(|e| references_outer(e, local, outer))
    {
        return Err(refused("GROUP BY clause"));
    }
    if let Some(having) = &select.having
        && references_outer(having, local, outer)
    {
        return Err(refused("HAVING clause"));
    }
    Ok(())
}

fn deeper_correlation(form: SubqueryForm) -> SqlError {
    SqlError::FeatureNotSupported {
        detail: format!(
            "a reference to a relation two or more query levels out {} is not supported; \
             a correlated subquery reads only the query directly enclosing it",
            form.place()
        ),
    }
}

/// Which query a column reference belongs to.
enum Side {
    /// A column of a relation in the subquery's own FROM clause.
    Inner(String),
    /// A column of a relation in the enclosing query.
    Outer(String),
    /// A column of a relation two or more query levels out.
    Deeper,
    /// Anything else: a literal, a function call, a computed expression.
    Other,
}

/// One correlation equality of a subquery.
struct Correlation {
    /// The `(outer column, inner column)` probe key.
    pair: (String, String),
    /// The outer column, named as the outer scope's rows key it.
    outer_field: String,
    /// The inner operand as written.
    inner_expr: ast::Expr,
}

/// Classify one subquery-free conjunct of the inner WHERE clause.
///
/// Returns the correlation for an equality between an outer and an inner
/// column, or `None` for a predicate local to the inner query. A conjunct
/// that reads an outer relation in any other shape raises a typed error
/// naming that shape.
fn correlation_pair(
    expr: &ast::Expr,
    inner: &TableScope,
    outer: &TableScope,
    form: SubqueryForm,
) -> Result<Option<Correlation>> {
    if references_deeper(expr, inner, outer) {
        return Err(deeper_correlation(form));
    }
    let place = form.place();
    let bare = unnest(expr);
    if let ast::Expr::BinaryOp { left, op, right } = bare {
        let l = classify(left, inner, outer);
        let r = classify(right, inner, outer);
        match (op, &l, &r) {
            (ast::BinaryOperator::Eq, Side::Inner(ic), Side::Outer(oc)) => {
                return Ok(Some(Correlation {
                    pair: (oc.clone(), ic.clone()),
                    outer_field: outer_field(right, oc, outer)?,
                    inner_expr: unnest(left).clone(),
                }));
            }
            (ast::BinaryOperator::Eq, Side::Outer(oc), Side::Inner(ic)) => {
                return Ok(Some(Correlation {
                    pair: (oc.clone(), ic.clone()),
                    outer_field: outer_field(left, oc, outer)?,
                    inner_expr: unnest(right).clone(),
                }));
            }
            (ast::BinaryOperator::Eq, Side::Outer(_), Side::Outer(_)) => {
                return Err(SqlError::FeatureNotSupported {
                    detail: format!(
                        "an equality naming only outer relations {place} is not supported; \
                         move it to the enclosing WHERE clause"
                    ),
                });
            }
            (ast::BinaryOperator::Or, _, _)
                if references_outer(left, inner, outer)
                    || references_outer(right, inner, outer) =>
            {
                return Err(SqlError::FeatureNotSupported {
                    detail: format!(
                        "a correlated reference under OR {place} is not supported; \
                         each correlation must be an AND-ed equality"
                    ),
                });
            }
            (op, Side::Inner(_), Side::Outer(_)) | (op, Side::Outer(_), Side::Inner(_))
                if is_inequality(op) =>
            {
                return Err(SqlError::FeatureNotSupported {
                    detail: format!(
                        "a correlated inequality ('{op}') {place} is not supported; \
                         a correlation joins on equality keys only"
                    ),
                });
            }
            _ => {}
        }
    }

    if references_outer(bare, inner, outer) {
        return Err(SqlError::FeatureNotSupported {
            detail: format!(
                "the correlated predicate '{expr}' {place} is not supported; \
                 a correlation must be an AND-ed equality between one outer column \
                 and one inner column"
            ),
        });
    }
    Ok(None)
}

/// Decide which query a column reference belongs to by relation membership.
///
/// A qualifier names the relation directly. A bare name goes to whichever
/// scope resolves it, inner first, matching the resolution order the
/// expression converter already applied.
fn classify(expr: &ast::Expr, inner: &TableScope, outer: &TableScope) -> Side {
    match expr {
        ast::Expr::CompoundIdentifier(parts) if parts.len() == 2 => {
            let qualifier = normalize_ident(&parts[0]);
            let column = normalize_ident(&parts[1]);
            if inner.table_by_ref(&qualifier).is_some() {
                Side::Inner(column)
            } else if outer.table_by_ref(&qualifier).is_some() {
                Side::Outer(column)
            } else if outer.check_name(Some(&qualifier), &column).is_ok() {
                Side::Deeper
            } else {
                Side::Other
            }
        }
        ast::Expr::Identifier(ident) => {
            let column = normalize_ident(ident);
            if inner.check_name(None, &column).is_ok() {
                return Side::Inner(column);
            }
            match outer.resolve_bare(&column) {
                Ok(BareColumn::Relation(_) | BareColumn::Output) => Side::Outer(column),
                Ok(BareColumn::Outer) => Side::Deeper,
                Err(_) => Side::Other,
            }
        }
        ast::Expr::Nested(nested) => classify(nested, inner, outer),
        _ => Side::Other,
    }
}

/// The field the outer scope's rows key the outer column `column` by.
/// `expr` is the column reference as written. Over a join's merged rows the
/// field is `qualifier.column`, and over a single relation's rows it is the
/// bare column.
fn outer_field(expr: &ast::Expr, column: &str, outer: &TableScope) -> Result<String> {
    let qualifier = match unnest(expr) {
        ast::Expr::CompoundIdentifier(parts) if parts.len() == 2 => {
            outer.qualified_column_qualifier(&normalize_ident(&parts[0]))
        }
        _ => outer.bare_column_qualifier(column)?,
    };
    Ok(crate::planner::select::qualified_name(
        qualifier.as_deref(),
        column,
    ))
}

/// Whether any column reference anywhere in `expr` classifies as a side
/// `matches` accepts.
///
/// Inside a nested subquery that has its own `FROM` clause, bare identifiers
/// may bind to the nested query's tables (whose catalog schemas are not loaded
/// here), and qualifiers matching those tables shadow outer relations. Such
/// references are skipped rather than blamed on the enclosing scopes.
fn any_side(
    expr: &ast::Expr,
    inner: &TableScope,
    outer: &TableScope,
    matches: fn(&Side) -> bool,
) -> bool {
    let mut finder = SideFinder {
        inner,
        outer,
        matches,
        nested_scopes: Vec::new(),
    };
    expr.visit(&mut finder).is_break()
}

struct NestedScope {
    refs: Vec<String>,
    has_from: bool,
}

struct SideFinder<'a> {
    inner: &'a TableScope,
    outer: &'a TableScope,
    matches: fn(&Side) -> bool,
    nested_scopes: Vec<NestedScope>,
}

impl Visitor for SideFinder<'_> {
    type Break = ();

    fn pre_visit_query(&mut self, query: &ast::Query) -> ControlFlow<()> {
        let mut scope = NestedScope {
            refs: Vec::new(),
            has_from: false,
        };
        collect_set_expr_scope(query.body.as_ref(), &mut scope);
        self.nested_scopes.push(scope);
        ControlFlow::Continue(())
    }

    fn post_visit_query(&mut self, _query: &ast::Query) -> ControlFlow<()> {
        self.nested_scopes.pop();
        ControlFlow::Continue(())
    }

    fn pre_visit_expr(&mut self, expr: &ast::Expr) -> ControlFlow<()> {
        match expr {
            ast::Expr::Identifier(_) if self.nested_scopes.iter().any(|s| s.has_from) => {
                return ControlFlow::Continue(());
            }
            ast::Expr::CompoundIdentifier(parts)
                if parts.len() == 2
                    && self
                        .nested_scopes
                        .iter()
                        .any(|s| s.refs.contains(&normalize_ident(&parts[0]))) =>
            {
                return ControlFlow::Continue(());
            }
            _ => {}
        }
        if (self.matches)(&classify(expr, self.inner, self.outer)) {
            ControlFlow::Break(())
        } else {
            ControlFlow::Continue(())
        }
    }
}

fn collect_set_expr_scope(set_expr: &ast::SetExpr, scope: &mut NestedScope) {
    match set_expr {
        ast::SetExpr::Select(select) => {
            if !select.from.is_empty() {
                scope.has_from = true;
            }
            for twj in &select.from {
                collect_factor_refs(&twj.relation, &mut scope.refs);
                for join in &twj.joins {
                    collect_factor_refs(&join.relation, &mut scope.refs);
                }
            }
        }
        ast::SetExpr::SetOperation { left, right, .. } => {
            collect_set_expr_scope(left, scope);
            collect_set_expr_scope(right, scope);
        }
        _ => {}
    }
}

fn collect_factor_refs(factor: &ast::TableFactor, out: &mut Vec<String>) {
    match factor {
        ast::TableFactor::Table { name, alias, .. } => {
            if let Some(alias) = alias {
                out.push(normalize_ident(&alias.name));
            } else if let Some(last) = name.0.last().and_then(|part| part.as_ident()) {
                out.push(normalize_ident(last));
            }
        }
        ast::TableFactor::Derived {
            alias: Some(alias), ..
        } => {
            out.push(normalize_ident(&alias.name));
        }
        ast::TableFactor::NestedJoin {
            table_with_joins,
            alias,
        } => {
            if let Some(alias) = alias {
                out.push(normalize_ident(&alias.name));
            }
            collect_factor_refs(&table_with_joins.relation, out);
            for join in &table_with_joins.joins {
                collect_factor_refs(&join.relation, out);
            }
        }
        _ => {}
    }
}

/// Whether any column reference anywhere in `expr` names an outer relation.
/// The walk descends into nested subqueries.
pub(crate) fn references_outer(expr: &ast::Expr, inner: &TableScope, outer: &TableScope) -> bool {
    any_side(expr, inner, outer, |side| {
        matches!(side, Side::Outer(_) | Side::Deeper)
    })
}

/// Whether any column reference in `expr` names a relation two or more
/// query levels out.
fn references_deeper(expr: &ast::Expr, inner: &TableScope, outer: &TableScope) -> bool {
    any_side(expr, inner, outer, |side| matches!(side, Side::Deeper))
}

fn unnest(expr: &ast::Expr) -> &ast::Expr {
    match expr {
        ast::Expr::Nested(inner) => unnest(inner),
        other => other,
    }
}

fn is_inequality(op: &ast::BinaryOperator) -> bool {
    matches!(
        op,
        ast::BinaryOperator::Gt
            | ast::BinaryOperator::GtEq
            | ast::BinaryOperator::Lt
            | ast::BinaryOperator::LtEq
            | ast::BinaryOperator::NotEq
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::parser::statement::parse_sql;
    use crate::resolver::columns::ResolvedTable;
    use crate::resolver::columns::test_support::open_scope;
    use crate::types::{CollectionInfo, EngineType};

    /// The first SELECT of `sql`.
    fn select(sql: &str) -> ast::Select {
        let statements = parse_sql(sql).expect("parse");
        let ast::Statement::Query(query) = &statements[0] else {
            panic!("expected a query: {sql}");
        };
        let ast::SetExpr::Select(select) = query.body.as_ref() else {
            panic!("expected a select: {sql}");
        };
        (**select).clone()
    }

    /// A scope over `orders` aliased `alias`, open to any column.
    fn aliased(alias: &str) -> TableScope {
        let info = CollectionInfo {
            name: "orders".into(),
            engine: EngineType::DocumentSchemaless,
            columns: Vec::new(),
            primary_key: None,
            has_auto_tier: false,
            indexes: Vec::new(),
            bitemporal: false,
            primary: nodedb_types::PrimaryEngine::Document,
            vector_primary: None,
            partition_strategy: nodedb_types::PartitionStrategy::CollectionHomed,
            open_schema: CollectionInfo::open_schema_for(EngineType::DocumentSchemaless),
            text_indexes: None,
            vector_indexes: None,
        };
        TableScope::single(ResolvedTable {
            name: "orders".into(),
            alias: Some(alias.into()),
            info,
        })
        .expect("scope")
    }

    fn split(sql: &str, form: SubqueryForm) -> Result<CorrelatedBody> {
        split_over(&select(sql), aliased("o2"), &open_scope("users"), form)
    }

    /// An equality between an inner and an outer column becomes a key. The
    /// other conjuncts stay local.
    #[test]
    fn an_equality_with_the_outer_query_becomes_a_key() {
        let body = split(
            "SELECT max(o2.amount) FROM orders o2 \
             WHERE o2.cust_id = users.id AND o2.amount > 5",
            SubqueryForm::Scalar,
        )
        .expect("split");
        assert!(body.is_correlated());
        assert_eq!(body.on, vec![("id".to_string(), "cust_id".to_string())]);
        assert_eq!(body.outer_fields, vec!["users.id".to_string()]);
        assert_eq!(body.inner_columns.len(), 1);
        assert_eq!(body.inner_columns[0].to_string(), "o2.cust_id");
        assert_eq!(body.local_conjuncts.len(), 1);
    }

    /// The table name an alias hides names the outer query.
    #[test]
    fn a_hidden_table_name_reads_the_outer_query() {
        let body = split_over(
            &select("SELECT avg(amount) FROM orders o2 WHERE o2.cust_id = orders.cust_id"),
            aliased("o2"),
            &open_scope("orders"),
            SubqueryForm::Scalar,
        )
        .expect("split");
        assert_eq!(
            body.on,
            vec![("cust_id".to_string(), "cust_id".to_string())]
        );
        assert!(body.local_conjuncts.is_empty());
    }

    /// A subquery with no outer reference has no key.
    #[test]
    fn an_uncorrelated_body_has_no_key() {
        let body = split(
            "SELECT o2.amount FROM orders o2 WHERE o2.amount > 5",
            SubqueryForm::In,
        )
        .expect("split");
        assert!(!body.is_correlated());
        assert_eq!(body.local_conjuncts.len(), 1);
    }

    fn refusal(sql: &str, form: SubqueryForm) -> String {
        match split(sql, form) {
            Err(SqlError::FeatureNotSupported { detail }) => detail,
            Err(other) => panic!("{sql}: expected 0A000, got {other:?}"),
            Ok(_) => panic!("{sql}: expected a refusal"),
        }
    }

    /// Every unsupported shape is a typed refusal naming the form.
    #[test]
    fn unsupported_correlations_are_refused_by_form() {
        let inequality = refusal(
            "SELECT max(o2.amount) FROM orders o2 WHERE o2.cust_id < users.id",
            SubqueryForm::Scalar,
        );
        assert!(
            inequality.contains("inside a scalar subquery"),
            "{inequality}"
        );
        let under_or = refusal(
            "SELECT o2.amount FROM orders o2 WHERE o2.cust_id = users.id OR o2.amount > 1",
            SubqueryForm::In,
        );
        assert!(under_or.contains("inside IN"), "{under_or}");
        let select_list = refusal(
            "SELECT users.id FROM orders o2 WHERE o2.cust_id = users.id",
            SubqueryForm::Scalar,
        );
        assert!(select_list.contains("SELECT list"), "{select_list}");
        let group_by = refusal(
            "SELECT count(*) FROM orders o2 WHERE o2.cust_id = users.id GROUP BY users.name",
            SubqueryForm::In,
        );
        assert!(group_by.contains("GROUP BY"), "{group_by}");
        let having = refusal(
            "SELECT count(*) FROM orders o2 WHERE o2.cust_id = users.id \
             HAVING count(*) > users.n",
            SubqueryForm::Exists,
        );
        assert!(having.contains("HAVING"), "{having}");
        assert!(having.contains("inside EXISTS"), "{having}");
    }

    /// A nested subquery that reads the outer query correlates two levels
    /// out and is refused.
    #[test]
    fn a_two_level_correlation_is_refused() {
        let detail = refusal(
            "SELECT o2.amount FROM orders o2 \
             WHERE o2.amount IN (SELECT t.v FROM tags t WHERE t.user_id = users.id)",
            SubqueryForm::In,
        );
        assert!(detail.contains("two or more query levels"), "{detail}");
    }

    /// A bare column inside a nested subquery with its own FROM clause may
    /// belong to that nested table and is not refused as a two-level
    /// correlation even when an outer scope accepts the same column name.
    #[test]
    fn nested_subquery_own_bare_column_is_not_refused_as_two_level() {
        let strict_orders = TableScope::single(ResolvedTable {
            name: "orders".into(),
            alias: Some("o2".into()),
            info: CollectionInfo {
                name: "orders".into(),
                engine: EngineType::DocumentStrict,
                columns: vec![crate::types::ColumnInfo {
                    name: "amount".into(),
                    data_type: crate::types_expr::SqlDataType::Int64,
                    nullable: false,
                    is_primary_key: false,
                    default: None,
                    raw_type: None,
                    int_width: None,
                    float_width: None,
                }],
                primary_key: None,
                has_auto_tier: false,
                indexes: Vec::new(),
                bitemporal: false,
                primary: nodedb_types::PrimaryEngine::Document,
                vector_primary: None,
                partition_strategy: nodedb_types::PartitionStrategy::CollectionHomed,
                open_schema: false,
                text_indexes: None,
                vector_indexes: None,
            },
        })
        .expect("scope");
        let body = split_over(
            &select(
                "SELECT o2.amount FROM orders o2 \
                 WHERE o2.amount IN (SELECT t.v FROM tags t WHERE id = 1)",
            ),
            strict_orders,
            &open_scope("users"),
            SubqueryForm::In,
        )
        .expect("bare column in nested subquery must not be treated as outer");
        assert!(!body.is_correlated());
        assert_eq!(body.local_conjuncts.len(), 1);
    }
}
