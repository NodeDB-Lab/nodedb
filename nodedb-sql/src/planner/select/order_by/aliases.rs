// SPDX-License-Identifier: Apache-2.0

//! ORDER BY ↔ SELECT-projection alias resolution.
//!
//! `ORDER BY <ident>` may reference a column alias declared in SELECT. The
//! search-trigger detection code only understands raw function-call AST
//! nodes, so the identifier must be substituted for its underlying
//! expression before the trigger check runs.
//!
//! The dual case — `ORDER BY rrf_score(...)` paired with
//! `SELECT rrf_score(...) AS score` — must propagate the SELECT alias as
//! the response's score column name even though the trigger detector saw
//! the literal call directly.

use sqlparser::ast;

use crate::parser::normalize::normalize_ident;

/// The output names a SELECT list introduces via explicit `AS`.
pub(crate) fn select_output_aliases(items: &[ast::SelectItem]) -> Vec<String> {
    items
        .iter()
        .filter_map(|item| match item {
            ast::SelectItem::ExprWithAlias { alias, .. } => Some(normalize_ident(alias)),
            ast::SelectItem::UnnamedExpr(_)
            | ast::SelectItem::ExprWithAliases { .. }
            | ast::SelectItem::QualifiedWildcard(..)
            | ast::SelectItem::Wildcard(_) => None,
        })
        .collect()
}

/// Output names visible to `ORDER BY`: explicit `AS` aliases plus the
/// synthetic names attached to unaliased SELECT items holding scalar
/// subqueries.
pub(super) fn order_by_output_names(items: &[ast::SelectItem]) -> Vec<String> {
    let mut names = select_output_aliases(items);
    names.extend(crate::planner::subquery::unnamed_scalar_output_names(items));
    names.extend((0..items.len()).map(crate::planner::subquery::scalar_order_item_key));
    names
}

/// Resolve a possibly-aliased ORDER BY expression against the SELECT list.
///
/// Returns the expression to inspect for search-trigger detection plus the
/// caller's chosen alias for the score column (if any).
pub(super) fn resolve_order_by_target<'a>(
    expr: &'a ast::Expr,
    select_items: &'a [ast::SelectItem],
) -> (&'a ast::Expr, Option<String>) {
    if let ast::Expr::Identifier(ident) = expr {
        let needle = normalize_ident(ident);
        for item in select_items {
            if let ast::SelectItem::ExprWithAlias {
                expr: aliased_expr,
                alias,
            } = item
                && normalize_ident(alias) == needle
            {
                return (aliased_expr, Some(needle));
            }
        }
        // Identifier did not match any projection alias — fall through with
        // no alias. The caller will treat this as a non-search ORDER BY.
        return (expr, None);
    }

    // Literal function call form: surface the SELECT alias only when the same
    // function call (arguments and named options included) is also projected.
    if let ast::Expr::Function(order_func) = unwrap_nested(expr) {
        for item in select_items {
            if let ast::SelectItem::ExprWithAlias {
                expr: aliased_expr,
                alias,
            } = item
                && let ast::Expr::Function(select_func) = unwrap_nested(aliased_expr)
                && funcs_eq(order_func, select_func)
            {
                return (expr, Some(normalize_ident(alias)));
            }
        }
    }

    (expr, None)
}

fn unwrap_nested(mut expr: &ast::Expr) -> &ast::Expr {
    while let ast::Expr::Nested(inner) = expr {
        expr = inner;
    }
    expr
}

fn object_names_eq(a: &ast::ObjectName, b: &ast::ObjectName) -> bool {
    a.0.len() == b.0.len()
        && a.0.iter().zip(&b.0).all(|(pa, pb)| match (pa, pb) {
            (ast::ObjectNamePart::Identifier(ia), ast::ObjectNamePart::Identifier(ib)) => {
                normalize_ident(ia) == normalize_ident(ib)
            }
            _ => pa == pb,
        })
}

fn funcs_eq(a: &ast::Function, b: &ast::Function) -> bool {
    object_names_eq(&a.name, &b.name)
        && a.uses_odbc_syntax == b.uses_odbc_syntax
        && a.parameters == b.parameters
        && a.filter == b.filter
        && a.null_treatment == b.null_treatment
        && a.over == b.over
        && a.within_group == b.within_group
        && func_args_eq(&a.args, &b.args)
}

enum ArgKey<'a> {
    Ident(String),
    Expr(&'a ast::Expr),
}

fn arg_keys_eq(a: &ArgKey<'_>, b: &ArgKey<'_>) -> bool {
    match (a, b) {
        (ArgKey::Ident(x), ArgKey::Ident(y)) => x == y,
        (ArgKey::Expr(x), ArgKey::Expr(y)) => exprs_eq(x, y),
        _ => false,
    }
}

struct NamedArg<'a> {
    key: ArgKey<'a>,
    op: &'a ast::FunctionArgOperator,
    val: &'a ast::FunctionArgExpr,
}

struct SplitArgs<'a> {
    pos: Vec<&'a ast::FunctionArgExpr>,
    named: Vec<NamedArg<'a>>,
}

fn split_func_args(args: &[ast::FunctionArg]) -> SplitArgs<'_> {
    let mut pos = Vec::new();
    let mut named = Vec::new();
    for arg in args {
        let (key, op, val) = match arg {
            ast::FunctionArg::Unnamed(e) => {
                pos.push(e);
                continue;
            }
            ast::FunctionArg::Named {
                name,
                arg,
                operator,
            } => (
                ArgKey::Ident(name.value.to_ascii_lowercase()),
                operator,
                arg,
            ),
            ast::FunctionArg::ExprNamed {
                name: ast::Expr::Identifier(ident),
                arg,
                operator,
            } => (
                ArgKey::Ident(ident.value.to_ascii_lowercase()),
                operator,
                arg,
            ),
            ast::FunctionArg::ExprNamed {
                name,
                arg,
                operator,
            } => (ArgKey::Expr(name), operator, arg),
        };
        named.push(NamedArg { key, op, val });
    }
    SplitArgs { pos, named }
}

fn func_args_eq(a: &ast::FunctionArguments, b: &ast::FunctionArguments) -> bool {
    let (ast::FunctionArguments::List(la), ast::FunctionArguments::List(lb)) = (a, b) else {
        return a == b;
    };
    if la.duplicate_treatment != lb.duplicate_treatment || la.clauses != lb.clauses {
        return false;
    }
    let sa = split_func_args(&la.args);
    let sb = split_func_args(&lb.args);
    if sa.pos.len() != sb.pos.len()
        || sa.named.len() != sb.named.len()
        || !sa
            .pos
            .iter()
            .zip(&sb.pos)
            .all(|(x, y)| func_arg_expr_eq(x, y))
    {
        return false;
    }
    let mut used = vec![false; sb.named.len()];
    for na in &sa.named {
        let Some(pos) = sb.named.iter().enumerate().position(|(i, nb)| {
            !used[i]
                && arg_keys_eq(&na.key, &nb.key)
                && na.op == nb.op
                && func_arg_expr_eq(na.val, nb.val)
        }) else {
            return false;
        };
        used[pos] = true;
    }
    true
}

fn func_arg_expr_eq(a: &ast::FunctionArgExpr, b: &ast::FunctionArgExpr) -> bool {
    match (a, b) {
        (ast::FunctionArgExpr::Expr(ea), ast::FunctionArgExpr::Expr(eb)) => exprs_eq(ea, eb),
        (
            ast::FunctionArgExpr::QualifiedWildcard(oa),
            ast::FunctionArgExpr::QualifiedWildcard(ob),
        ) => object_names_eq(oa, ob),
        _ => a == b,
    }
}

pub(super) fn exprs_eq(a: &ast::Expr, b: &ast::Expr) -> bool {
    match (unwrap_nested(a), unwrap_nested(b)) {
        (ast::Expr::Function(fa), ast::Expr::Function(fb)) => funcs_eq(fa, fb),
        (ast::Expr::Identifier(ia), ast::Expr::Identifier(ib)) => {
            normalize_ident(ia) == normalize_ident(ib)
        }
        (ast::Expr::CompoundIdentifier(pa), ast::Expr::CompoundIdentifier(pb)) => {
            pa.len() == pb.len()
                && pa
                    .iter()
                    .zip(pb)
                    .all(|(x, y)| normalize_ident(x) == normalize_ident(y))
        }
        (ast::Expr::Value(va), ast::Expr::Value(vb)) => va.value == vb.value,
        (ast::Expr::Array(aa), ast::Expr::Array(ab)) => {
            aa.elem.len() == ab.elem.len()
                && aa.elem.iter().zip(&ab.elem).all(|(x, y)| exprs_eq(x, y))
        }
        (ast::Expr::UnaryOp { op: oa, expr: ea }, ast::Expr::UnaryOp { op: ob, expr: eb }) => {
            oa == ob && exprs_eq(ea, eb)
        }
        (
            ast::Expr::BinaryOp {
                left: la,
                op: oa,
                right: ra,
            },
            ast::Expr::BinaryOp {
                left: lb,
                op: ob,
                right: rb,
            },
        ) => oa == ob && exprs_eq(la, lb) && exprs_eq(ra, rb),
        (lhs, rhs) => lhs == rhs,
    }
}

/// Extract the dotted name from a function-call AST node, if any.
pub(super) fn function_call_name(expr: &ast::Expr) -> Option<String> {
    let ast::Expr::Function(func) = expr else {
        return None;
    };
    let parts: Vec<String> = func
        .name
        .0
        .iter()
        .map(|p| match p {
            ast::ObjectNamePart::Identifier(ident) => normalize_ident(ident),
            _ => String::new(),
        })
        .collect();
    if parts.is_empty() {
        None
    } else {
        Some(parts.join("."))
    }
}

#[cfg(test)]
mod tests {
    use sqlparser::dialect::PostgreSqlDialect;
    use sqlparser::parser::Parser;

    use super::*;

    fn parse_select_and_order(sql: &str) -> (Vec<ast::SelectItem>, ast::Expr) {
        let mut stmts = Parser::parse_sql(&PostgreSqlDialect {}, sql).expect("parse sql");
        let ast::Statement::Query(query) = stmts.remove(0) else {
            panic!("expected query");
        };
        let order_expr = match query.order_by.expect("order by").kind {
            ast::OrderByKind::Expressions(mut exprs) => exprs.remove(0).expr,
            other => panic!("unexpected order_by: {other:?}"),
        };
        let ast::SetExpr::Select(select) = *query.body else {
            panic!("expected select");
        };
        (select.projection, order_expr)
    }

    #[test]
    fn literal_call_alias_requires_equivalent_arguments_and_options() {
        let (items, order_expr) = parse_select_and_order(
            "SELECT id, BM25_SCORE(Body, 'x', fuzzy => true, mode => 'and') AS s \
             FROM docs ORDER BY bm25_score(body, 'x', mode => 'and', fuzzy => true) DESC",
        );
        assert_eq!(
            resolve_order_by_target(&order_expr, &items).1.as_deref(),
            Some("s")
        );

        let (items, order_expr) = parse_select_and_order(
            "SELECT id, bm25_score(body, 'x') AS s, bm25_score(body, 'y') AS t \
             FROM docs ORDER BY bm25_score(body, 'y') DESC",
        );
        assert_eq!(
            resolve_order_by_target(&order_expr, &items).1.as_deref(),
            Some("t")
        );

        for sql in [
            "SELECT id, bm25_score(body, 'x', mode => 'and') AS s FROM docs ORDER BY bm25_score(body, 'x', mode => 'or') DESC",
            "SELECT id, bm25_score(body, 'x') AS s FROM docs ORDER BY bm25_score(body, 'y') DESC",
            "SELECT id, rrf_score(vector_distance(emb, ARRAY[1.0, 0.0]), bm25_score(title, 'rust'), 30, 10) AS s \
             FROM docs ORDER BY rrf_score(vector_distance(emb, ARRAY[1.0, 0.0]), bm25_score(title, 'rust'), 60, 60) DESC",
        ] {
            let (items, order_expr) = parse_select_and_order(sql);
            assert_eq!(
                resolve_order_by_target(&order_expr, &items).1,
                None,
                "mismatched SELECT/ORDER BY calls must not share alias: {sql}"
            );
        }
    }
}
