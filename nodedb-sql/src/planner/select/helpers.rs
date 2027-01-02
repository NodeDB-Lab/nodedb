// SPDX-License-Identifier: Apache-2.0

//! Shared helpers for SELECT planning: projection conversion, WHERE
//! filter conversion, and AST literal extraction utilities.

use sqlparser::ast;

use crate::error::{Result, SqlError};
use crate::parser::normalize::{SCHEMA_QUALIFIED_MSG, normalize_ident};
use crate::planner::cp_projection::{convert_cp_item, cp_projection_scope};
use crate::planner::predicate_coerce::coerce_predicate_literals;
use crate::resolver::ColumnScope;
use crate::resolver::columns::TableScope;
use crate::resolver::expr::convert_expr;
use crate::types::*;

/// Output projection carried by a base read plan, used to seed the
/// `projection` of a search variant rewritten from it. Returns the resolved
/// SELECT target list for the plans that carry one (`Scan`, `Join`,
/// `TextSearch`); an empty list for shapes that do not.
pub(super) fn source_projection(plan: &SqlPlan) -> Vec<Projection> {
    match plan {
        SqlPlan::Scan { projection, .. }
        | SqlPlan::Join { projection, .. }
        | SqlPlan::TextSearch(TextSearchPlan { projection, .. }) => projection.clone(),
        _ => Vec::new(),
    }
}

/// A FROM factor that names the relation `name`, under `alias` when given.
///
/// A derived table or a table-function call is replanned as a read of the
/// relation its body exposes. This factor names that relation in the outer
/// SELECT, so the outer query resolves it like a stored collection.
pub(super) fn plain_table_factor(
    name: ast::Ident,
    alias: Option<ast::TableAlias>,
) -> ast::TableFactor {
    ast::TableFactor::Table {
        name: ast::ObjectName(vec![ast::ObjectNamePart::Identifier(name)]),
        alias,
        args: None,
        with_hints: Vec::new(),
        version: None,
        with_ordinality: false,
        partitions: Vec::new(),
        json_path: None,
        sample: None,
        index_hints: Vec::new(),
    }
}

/// The generated name an unaliased projection or window item takes: the
/// expression's own rendered text, case-folded everywhere except inside a
/// single-quoted string literal or a double-quoted identifier.
/// `SELECT ROW_NUMBER() OVER (...)` and a matching window spec must land on
/// the same name (`extract_window_functions` calls this too), while items
/// differing only by a quoted literal (`tag = 'A'` vs `tag = 'a'`) or quoted
/// identifier (`sum("A" + 1)` vs `sum("a" + 1)`) must not collide.
///
/// A doubled quote (`''` or `""`) inside a matching quoted span is SQL's own
/// escape for one literal quote, never a boundary; this walk tracks that so
/// it does not toggle out of the quoted span on an escaped quote.
pub(crate) fn unaliased_item_name(expr: &ast::Expr) -> String {
    let text = format!("{expr}");
    let mut out = String::with_capacity(text.len());
    let mut chars = text.chars().peekable();
    let mut quote: Option<char> = None;
    while let Some(c) = chars.next() {
        if let Some(q) = quote {
            if c == q {
                if chars.peek() == Some(&q) {
                    out.push(c);
                    if let Some(c2) = chars.next() {
                        out.push(c2);
                    }
                    continue;
                }
                quote = None;
            }
            out.push(c);
            continue;
        }
        if c == '\'' || c == '"' {
            quote = Some(c);
            out.push(c);
            continue;
        }
        out.extend(c.to_lowercase());
    }
    out
}

/// Refuse `* AS x`. A star lists several columns, and one name fits none of
/// them, as PostgreSQL's grammar has it.
fn refuse_star_alias(options: &ast::WildcardAdditionalOptions) -> Result<()> {
    match &options.opt_alias {
        None => Ok(()),
        Some(alias) => Err(SqlError::Parse {
            detail: format!(
                "`*` takes no alias, and the query names it \"{alias}\". Name one column: \
                 `SELECT column AS {alias}`"
            ),
        }),
    }
}

/// Convert SELECT projection items.
///
/// An item over a relation that calls a sequence accessor becomes
/// [`Projection::CpComputed`]: the Control Plane evaluates it once per
/// output row. Every other item resolves against `scope` unchanged, so an
/// accessor nested where it must not be (an aggregate argument, a subquery)
/// still refuses through that clause's own scope.
pub fn convert_projection(
    items: &[ast::SelectItem],
    scope: &TableScope,
) -> Result<Vec<Projection>> {
    let cp_scope = cp_projection_scope(scope);
    let col_scope = ColumnScope::Relations(scope);
    let mut result = Vec::new();
    for item in items {
        match item {
            ast::SelectItem::UnnamedExpr(expr) => {
                let alias = unaliased_item_name(expr);
                if let Some(cp) = convert_cp_item(expr, alias.clone(), cp_scope.as_ref())? {
                    result.push(cp);
                    continue;
                }
                let mut sql_expr = convert_expr(expr, &col_scope)?;
                super::vector_metric::rewrite_scalar_vector_distance_in_expr(&mut sql_expr, scope);
                match &sql_expr {
                    SqlExpr::Column { table, name } => {
                        result.push(Projection::Column(qualified_name(table.as_deref(), name)));
                    }
                    SqlExpr::Wildcard => {
                        result.push(Projection::Star);
                    }
                    _ => {
                        result.push(Projection::Computed {
                            expr: sql_expr,
                            alias,
                        });
                    }
                }
            }
            ast::SelectItem::ExprWithAlias { expr, alias } => {
                let alias = normalize_ident(alias);
                if let Some(cp) = convert_cp_item(expr, alias.clone(), cp_scope.as_ref())? {
                    result.push(cp);
                    continue;
                }
                let mut sql_expr = convert_expr(expr, &col_scope)?;
                super::vector_metric::rewrite_scalar_vector_distance_in_expr(&mut sql_expr, scope);
                result.push(Projection::Computed {
                    expr: sql_expr,
                    alias,
                });
            }
            // `expr AS (a, b)` binds one expression to several output names,
            // which only has meaning for a dialect that expands a projection
            // into multiple columns. `Projection` carries a single name, and
            // NodeDB's PostgreSQL surface has no such expansion, so the
            // statement is refused rather than silently taking one alias.
            ast::SelectItem::ExprWithAliases { aliases, .. } => {
                return Err(SqlError::Unsupported {
                    detail: format!(
                        "multi-alias projection ('AS' with {} names) is not supported; \
                         give the expression a single alias",
                        aliases.len()
                    ),
                });
            }
            ast::SelectItem::Wildcard(options) => {
                refuse_star_alias(options)?;
                result.push(Projection::Star);
            }
            ast::SelectItem::QualifiedWildcard(kind, options) => {
                refuse_star_alias(options)?;
                let table_name = match kind {
                    ast::SelectItemQualifiedWildcardKind::ObjectName(name) => {
                        crate::parser::normalize::normalize_object_name_checked(name)?
                    }
                    _ => String::new(),
                };
                result.push(Projection::QualifiedStar(table_name));
            }
        }
    }
    Ok(result)
}

/// Build a qualified column reference (`table.name` or just `name`).
pub fn qualified_name(table: Option<&str>, name: &str) -> String {
    table.map_or_else(|| name.to_string(), |table| format!("{table}.{name}"))
}

/// Convert a WHERE expression into a list of Filter.
///
/// The one choke point every predicate passes through: `SELECT ... WHERE`,
/// `UPDATE` / `DELETE ... WHERE`, a join's post-filter, `HAVING`, a LATERAL
/// body, and a MERGE `WHEN ... AND` predicate. Literals compared against a
/// declared instant column are coerced here, so no downstream path sees a
/// bare integer where an instant is stored.
pub fn convert_where_to_filters(expr: &ast::Expr, scope: &TableScope) -> Result<Vec<Filter>> {
    let mut sql_expr = canonicalize_predicate(convert_expr(expr, &ColumnScope::Relations(scope))?);
    super::vector_metric::rewrite_scalar_vector_distance_in_expr(&mut sql_expr, scope);
    coerce_predicate_literals(&mut sql_expr, scope)?;
    Ok(vec![Filter {
        expr: FilterExpr::Expr(sql_expr),
    }])
}

/// Convert a WHERE expression into filters, substituting session functions from
/// `catalog` before canonicalizing operands (`'u2' = owner` -> `owner = 'u2'`).
pub(crate) fn convert_where_to_filters_with_catalog(
    expr: &ast::Expr,
    scope: &TableScope,
    catalog: &dyn SqlCatalog,
) -> Result<Vec<Filter>> {
    let mut sql_expr = convert_expr(expr, &ColumnScope::Relations(scope))?;
    if crate::planner::session_substitute::resolve_session_expr(
        &mut sql_expr,
        &catalog.session_context(),
        &catalog.crs_context(),
    ) {
        catalog.mark_session_dependent();
    }
    let mut sql_expr = canonicalize_predicate(sql_expr);
    super::vector_metric::rewrite_scalar_vector_distance_in_expr(&mut sql_expr, scope);
    coerce_predicate_literals(&mut sql_expr, scope)?;
    Ok(vec![Filter {
        expr: FilterExpr::Expr(sql_expr),
    }])
}

/// Canonicalize comparison operand order so a bare column always sits on the
/// left of a comparison (`column <op> literal`), flipping the operator when a
/// swap happens (`5 < id` → `id > 5`).
///
/// Written literal-first (`'x' = id`), a predicate is logically identical to
/// its column-first spelling but reaches the planner in a shape only some
/// extractors recognize: the primary-key point-get rewrite accepts
/// `column = literal` but not `literal = column`, so the two spellings would
/// route to different physical operators (index point-lookup vs sequential
/// scan) that disagree whenever the index and the stored tuples diverge.
/// Normalizing at this single WHERE→filter choke point guarantees every
/// downstream extractor — point-get, index lookup, scan-filter fast path —
/// sees one canonical shape.
fn canonicalize_predicate(expr: SqlExpr) -> SqlExpr {
    match expr {
        SqlExpr::BinaryOp { left, op, right } => {
            let left = canonicalize_predicate(*left);
            let right = canonicalize_predicate(*right);
            // Only swap when the column sits on the right and the left side is
            // not itself a bare column — the exact shape (`literal = column`)
            // the point-get / fast-path extractors fail to recognize.
            if let Some(flipped) = flip_comparison(op)
                && !matches!(left, SqlExpr::Column { .. })
                && matches!(right, SqlExpr::Column { .. })
            {
                return SqlExpr::BinaryOp {
                    left: Box::new(right),
                    op: flipped,
                    right: Box::new(left),
                };
            }
            SqlExpr::BinaryOp {
                left: Box::new(left),
                op,
                right: Box::new(right),
            }
        }
        SqlExpr::UnaryOp { op, expr } => SqlExpr::UnaryOp {
            op,
            expr: Box::new(canonicalize_predicate(*expr)),
        },
        other => other,
    }
}

/// Map a comparison operator to the operator that preserves meaning when its
/// two operands are swapped. Returns `None` for non-comparison operators
/// (arithmetic, logical, string), which are never operand-swapped here.
fn flip_comparison(op: BinaryOp) -> Option<BinaryOp> {
    match op {
        BinaryOp::Eq => Some(BinaryOp::Eq),
        BinaryOp::Ne => Some(BinaryOp::Ne),
        BinaryOp::Gt => Some(BinaryOp::Lt),
        BinaryOp::Ge => Some(BinaryOp::Le),
        BinaryOp::Lt => Some(BinaryOp::Gt),
        BinaryOp::Le => Some(BinaryOp::Ge),
        BinaryOp::IsDistinctFrom => Some(BinaryOp::IsDistinctFrom),
        BinaryOp::IsNotDistinctFrom => Some(BinaryOp::IsNotDistinctFrom),
        BinaryOp::Add
        | BinaryOp::Sub
        | BinaryOp::Mul
        | BinaryOp::Div
        | BinaryOp::Mod
        | BinaryOp::And
        | BinaryOp::Or
        | BinaryOp::Concat => None,
    }
}

pub fn extract_func_args(func: &ast::Function) -> Result<Vec<ast::Expr>> {
    match &func.args {
        ast::FunctionArguments::List(args) => Ok(args
            .args
            .iter()
            .filter_map(|a| match a {
                ast::FunctionArg::Unnamed(ast::FunctionArgExpr::Expr(e)) => Some(e.clone()),
                _ => None,
            })
            .collect()),
        _ => Ok(Vec::new()),
    }
}

pub(super) fn extract_column_name(expr: &ast::Expr) -> Result<String> {
    match expr {
        ast::Expr::Identifier(ident) => Ok(normalize_ident(ident)),
        ast::Expr::CompoundIdentifier(parts) if parts.len() >= 3 => {
            let qualified: String = parts
                .iter()
                .map(normalize_ident)
                .collect::<Vec<_>>()
                .join(".");
            Err(SqlError::Unsupported {
                detail: format!(
                    "schema-qualified column reference '{qualified}': {SCHEMA_QUALIFIED_MSG}"
                ),
            })
        }
        ast::Expr::CompoundIdentifier(parts) => Ok(parts
            .iter()
            .map(normalize_ident)
            .collect::<Vec<_>>()
            .join(".")),
        _ => Err(SqlError::Unsupported {
            detail: format!("expected column name, got: {expr}"),
        }),
    }
}

pub fn extract_string_literal(expr: &ast::Expr) -> Result<String> {
    match expr {
        ast::Expr::Value(v) => match &v.value {
            ast::Value::SingleQuotedString(s) => Ok(s.clone()),
            _ => Err(SqlError::Unsupported {
                detail: format!("expected string literal, got: {expr}"),
            }),
        },
        _ => Err(SqlError::Unsupported {
            detail: format!("expected string literal, got: {expr}"),
        }),
    }
}

pub fn extract_float(expr: &ast::Expr) -> Result<f64> {
    match expr {
        ast::Expr::Value(v) => match &v.value {
            ast::Value::Number(n, _) => n.parse::<f64>().map_err(|_| SqlError::TypeMismatch {
                detail: format!("expected number: {n}"),
            }),
            _ => Err(SqlError::TypeMismatch {
                detail: format!("expected number, got: {expr}"),
            }),
        },
        // Handle negative numbers: -73.9855 is parsed as UnaryOp { Minus, 73.9855 }
        ast::Expr::UnaryOp {
            op: ast::UnaryOperator::Minus,
            expr: inner,
        } => extract_float(inner).map(|f| -f),
        _ => Err(SqlError::TypeMismatch {
            detail: format!("expected number, got: {expr}"),
        }),
    }
}

/// Map an explicit metric-selecting distance function to its `DistanceMetric`.
///
/// `vector_cosine_distance` (`<=>`) → `Some(Cosine)`;
/// `vector_neg_inner_product` (`<#>`) → `Some(InnerProduct)`;
/// `vector_distance` / `__search_vector_distance__` (`<->`, `SEARCH`) → `None`
/// (defer to the collection/index metric).
pub(crate) fn explicit_metric_from_func_name(name: &str) -> Option<DistanceMetric> {
    if name.eq_ignore_ascii_case("vector_cosine_distance") {
        Some(DistanceMetric::Cosine)
    } else if name.eq_ignore_ascii_case("vector_neg_inner_product") {
        Some(DistanceMetric::InnerProduct)
    } else {
        None
    }
}

/// Resolve the search metric from explicit operator choice or `table`'s
/// configured index metadata on `field`. Returns `None` when neither specifies
/// one so the Data Plane uses the runtime index metric (or `L2` fallback).
pub(crate) fn resolve_vector_search_metric(
    name: &str,
    field: &str,
    table: Option<&crate::resolver::columns::ResolvedTable>,
) -> Option<DistanceMetric> {
    explicit_metric_from_func_name(name)
        .or_else(|| table.and_then(|t| t.info.vector_index_metric(field)))
}

/// Extract a float array from ARRAY[...], make_array(...), or a JSON-array
/// string literal like `'[1.0, 0.5, 0.0]'`.
pub(super) fn extract_float_array(expr: &ast::Expr) -> Result<Vec<f32>> {
    match expr {
        ast::Expr::Array(ast::Array { elem, .. }) => elem
            .iter()
            .map(|e| extract_float(e).map(|f| f as f32))
            .collect(),
        ast::Expr::Function(func) => {
            let name = func
                .name
                .0
                .iter()
                .map(|p| match p {
                    ast::ObjectNamePart::Identifier(ident) => normalize_ident(ident),
                    _ => String::new(),
                })
                .collect::<Vec<_>>()
                .join(".");
            if name == "make_array" || name == "array" {
                let args = extract_func_args(func)?;
                args.iter()
                    .map(|e| extract_float(e).map(|f| f as f32))
                    .collect()
            } else {
                Err(SqlError::Unsupported {
                    detail: format!("expected array, got function: {name}"),
                })
            }
        }
        // Accept JSON-array string literals: `'[1.0, 0.5, 0.0]'`.
        // This is the canonical pgvector-compatible form for embedding vectors
        // passed as SQL string literals.
        ast::Expr::Value(v) => {
            let s = match &v.value {
                sqlparser::ast::Value::SingleQuotedString(s) => s.as_str(),
                sqlparser::ast::Value::DoubleQuotedString(s) => s.as_str(),
                _ => {
                    return Err(SqlError::Unsupported {
                        detail: format!("expected array literal, got: {expr}"),
                    });
                }
            };
            let trimmed = s.trim();
            if !trimmed.starts_with('[') || !trimmed.ends_with(']') {
                return Err(SqlError::Unsupported {
                    detail: format!("expected JSON array string, got: {s:?}"),
                });
            }
            let inner = &trimmed[1..trimmed.len() - 1];
            if inner.trim().is_empty() {
                return Ok(Vec::new());
            }
            inner
                .split(',')
                .map(|part| {
                    part.trim()
                        .parse::<f32>()
                        .map_err(|_| SqlError::Unsupported {
                            detail: format!("cannot parse float from array element: {part:?}"),
                        })
                })
                .collect()
        }
        _ => Err(SqlError::Unsupported {
            detail: format!("expected array literal, got: {expr}"),
        }),
    }
}

#[cfg(test)]
mod tests {
    use sqlparser::dialect::GenericDialect;
    use sqlparser::parser::Parser;

    use super::unaliased_item_name;

    fn expr_of(sql: &str) -> sqlparser::ast::Expr {
        Parser::new(&GenericDialect {})
            .try_with_sql(sql)
            .expect("tokenize")
            .parse_expr()
            .expect("parse")
    }

    /// Two unaliased items differing only by a quoted string literal's case
    /// get different generated names: folding the literal's own case would
    /// collide two computations `Value::String` equality (case-sensitive)
    /// treats as different.
    #[test]
    fn a_quoted_literal_keeps_its_case_in_the_generated_name() {
        let upper = unaliased_item_name(&expr_of("count(case when tag = 'A' then 1 end)"));
        let lower = unaliased_item_name(&expr_of("count(case when tag = 'a' then 1 end)"));
        assert_ne!(upper, lower);
        assert!(upper.contains("'A'"), "{upper}");
        assert!(lower.contains("'a'"), "{lower}");
    }

    /// Everything outside a quoted literal still folds, so the original bug
    /// (`ROW_NUMBER() OVER (...)` named differently by two call sites) stays
    /// fixed: an unquoted identifier or keyword's case never survives.
    #[test]
    fn text_outside_a_literal_still_folds() {
        assert_eq!(
            unaliased_item_name(&expr_of("ROW_NUMBER()")),
            "row_number()"
        );
    }

    /// A doubled quote is SQL's escape for one literal quote, not a literal
    /// boundary: the text after it keeps folding as part of the same
    /// literal, not as code outside it.
    #[test]
    fn a_doubled_quote_stays_inside_the_literal() {
        let name = unaliased_item_name(&expr_of("tag = 'A''B'"));
        assert!(name.contains("'A''B'"), "{name}");
    }

    #[test]
    fn double_quoted_identifiers_keep_their_case_in_generated_name() {
        let upper = unaliased_item_name(&expr_of("sum(\"A\" + 1)"));
        let lower = unaliased_item_name(&expr_of("sum(\"a\" + 1)"));
        assert_ne!(upper, lower);
        assert!(upper.contains("\"A\""), "{upper}");
        assert!(lower.contains("\"a\""), "{lower}");

        let escaped = unaliased_item_name(&expr_of("sum(\"A\"\"B\" + 1)"));
        assert!(escaped.contains("\"A\"\"B\""), "{escaped}");
    }
}
