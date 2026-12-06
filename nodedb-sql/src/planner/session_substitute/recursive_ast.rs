// SPDX-License-Identifier: Apache-2.0

//! AST-level session substitution for `WITH RECURSIVE` value CTE expressions.

use std::ops::ControlFlow;

use nodedb_crs::CrsContext;
use nodedb_query::functions::SessionEvalContext;
use sqlparser::ast::{self, VisitMut, VisitorMut};

use super::expr::{eval_session_function, is_session_function};
use crate::RecursiveValuePlan;

pub(super) fn resolve_recursive_value(
    rv: &mut RecursiveValuePlan,
    session: &SessionEvalContext,
    crs: &CrsContext<'_>,
) -> bool {
    let mut changed = false;
    for expr_text in &mut rv.init_exprs {
        changed |= rewrite_recursive_sql_expr(expr_text, &[], session, crs);
    }
    for expr_text in &mut rv.step_exprs {
        changed |= rewrite_recursive_sql_expr(expr_text, &rv.columns, session, crs);
    }
    if let Some(cond_text) = rv.condition.as_mut() {
        changed |= rewrite_recursive_sql_expr(cond_text, &rv.columns, session, crs);
    }
    changed
}

fn rewrite_recursive_sql_expr(
    sql_text: &mut String,
    shadowed_columns: &[String],
    session: &SessionEvalContext,
    crs: &CrsContext<'_>,
) -> bool {
    let dialect = sqlparser::dialect::PostgreSqlDialect {};
    let Ok(mut parser) = sqlparser::parser::Parser::new(&dialect).try_with_sql(sql_text) else {
        return false;
    };
    let Ok(mut expr) = parser.parse_expr() else {
        return false;
    };
    if parser.peek_token().token != sqlparser::tokenizer::Token::EOF {
        return false;
    }
    let mut rewriter = AstSessionRewriter {
        shadowed_columns,
        session,
        crs,
        changed: false,
    };
    let _ = VisitMut::visit(&mut expr, &mut rewriter);
    if rewriter.changed {
        *sql_text = expr.to_string();
    }
    rewriter.changed
}

struct AstSessionRewriter<'a> {
    shadowed_columns: &'a [String],
    session: &'a SessionEvalContext,
    crs: &'a CrsContext<'a>,
    changed: bool,
}

impl VisitorMut for AstSessionRewriter<'_> {
    type Break = ();

    fn post_visit_expr(&mut self, expr: &mut ast::Expr) -> ControlFlow<Self::Break> {
        let replacement = match expr {
            ast::Expr::Identifier(ident)
                if ident.quote_style.is_none()
                    && is_session_function(&ident.value)
                    && !self
                        .shadowed_columns
                        .iter()
                        .any(|col| col.eq_ignore_ascii_case(&ident.value)) =>
            {
                eval_session_function(&ident.value, self.session, self.crs)
            }
            ast::Expr::Function(func) if func.name.0.len() == 1 => {
                let no_args = match &func.args {
                    ast::FunctionArguments::None => true,
                    ast::FunctionArguments::List(list) => list.args.is_empty(),
                    ast::FunctionArguments::Subquery(_) => false,
                };
                if no_args
                    && let Some(ident) = func.name.0.first().and_then(|p| p.as_ident())
                    && is_session_function(&ident.value)
                {
                    eval_session_function(&ident.value, self.session, self.crs)
                } else {
                    None
                }
            }
            _ => None,
        };
        if let Some(nodedb_types::Value::String(text)) = replacement {
            *expr = ast::Expr::Value(ast::Value::SingleQuotedString(text).into());
            self.changed = true;
        }
        ControlFlow::Continue(())
    }
}
