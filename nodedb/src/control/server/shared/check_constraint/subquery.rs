// SPDX-License-Identifier: BUSL-1.1

//! Lowers a `CHECK` with a subquery to what each plane evaluates.
//!
//! The supported form is `operand [NOT] IN (SELECT expr FROM one_relation
//! [WHERE ...])`. The operand is a literal or a `NEW.field` reference. The
//! subquery reads no column of the new row, so one run of it serves every row
//! of a write. The Control Plane runs `values_sql`. The Data Plane compares
//! `operand_sql`, read on the stored post-image, with the values.

use core::ops::ControlFlow;

use nodedb_physical::physical_plan::CheckMembershipWire;
use nodedb_sql::functions::registry::FunctionRegistry;
use sqlparser::ast::{
    Expr, Ident, Query, Select, SelectItem, SetExpr, Statement, TableFactor, Value, Visit, Visitor,
};

use super::subquery_shape::{check_subquery_shape, strip_nested};

/// One `operand [NOT] IN (subquery)` constraint, split by plane.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct CheckSubquery {
    /// What the Data Plane compares: the operand and the direction.
    pub membership: CheckMembershipWire,
    /// The query whose rows are the values.
    pub values_sql: String,
    /// The column names the subquery's `SELECT` list reads.
    pub value_columns: Vec<String>,
}

/// Lower `check_sql`. `None` when it holds no subquery. The error names the
/// part of the constraint no write can judge.
pub(crate) fn lower_subquery_check(check_sql: &str) -> Result<Option<CheckSubquery>, String> {
    let wrapper = format!("SELECT ({check_sql}) AS _check");
    // Text only the generated-expression parser reads holds no subquery: that
    // parser has none.
    // reconstructed-sql: parser-only wraps the CHECK expression as one query to find its subquery
    let Ok(statements) = nodedb_sql::parser::statement::parse_sql(&wrapper) else {
        return Ok(None);
    };
    let mut queries = QueryCount(0);
    let _ = statements.visit(&mut queries);
    // The wrapper is one query.
    if queries.0 <= 1 {
        return Ok(None);
    }
    let expr = wrapped_expression(&statements)?;
    if queries.0 > 2 {
        return Err("a CHECK holds at most one subquery".into());
    }
    let Expr::InSubquery {
        expr: operand,
        subquery,
        negated,
    } = strip_nested(expr)
    else {
        return Err(
            "the subquery must be the right side of a top-level IN or NOT IN. EXISTS, a scalar \
             subquery, and AND or OR around it are not supported"
                .into(),
        );
    };
    let select = check_subquery_shape(subquery)?;
    let projection = projection(select)?;
    refuse_unresolvable_names(subquery, select)?;
    Ok(Some(CheckSubquery {
        membership: CheckMembershipWire {
            operand_sql: operand_sql(operand)?,
            negated: *negated,
        },
        values_sql: subquery.to_string(),
        value_columns: column_names(projection),
    }))
}

/// The CHECK expression inside its parser wrapper.
fn wrapped_expression(statements: &[Statement]) -> Result<&Expr, String> {
    let invalid = || "the CHECK text is not one expression".to_string();
    let [Statement::Query(query)] = statements else {
        return Err(invalid());
    };
    let SetExpr::Select(select) = query.body.as_ref() else {
        return Err(invalid());
    };
    match select.projection.as_slice() {
        [SelectItem::ExprWithAlias { expr, alias }]
            if alias.value == "_check" && select.from.is_empty() && select.selection.is_none() =>
        {
            Ok(expr)
        }
        _ => Err(invalid()),
    }
}

/// The operand as the Data Plane's expression text: `NEW.field` is the bare
/// field of the row it judges.
fn operand_sql(operand: &Expr) -> Result<String, String> {
    let sql = match strip_nested(operand) {
        Expr::Value(value) if !matches!(value.value, Value::Placeholder(_)) => value.to_string(),
        Expr::CompoundIdentifier(parts) => match parts.as_slice() {
            [new, field]
                if is_new(new) && new.quote_style.is_none() && field.quote_style.is_none() =>
            {
                field.value.to_lowercase()
            }
            _ => return Err(unsupported_operand(operand)),
        },
        _ => return Err(unsupported_operand(operand)),
    };
    nodedb_query::expr_parse::parse_generated_expr(&sql)
        .map_err(|error| format!("the operand '{operand}' does not parse: {error}"))?;
    Ok(sql)
}

fn unsupported_operand(operand: &Expr) -> String {
    format!(
        "the operand '{operand}' must be a literal or an unquoted NEW.field reference. Store a \
         computed value in its own column and check that column"
    )
}

/// The one expression the subquery selects.
fn projection(select: &Select) -> Result<&Expr, String> {
    let ([SelectItem::UnnamedExpr(expr)] | [SelectItem::ExprWithAlias { expr, .. }]) =
        select.projection.as_slice()
    else {
        return Err("the subquery must select exactly one expression".into());
    };
    if let Some(call) = folded_call(expr) {
        return Err(format!(
            "the subquery selects '{call}', which folds its rows. Select a column instead"
        ));
    }
    Ok(expr)
}

/// The first aggregate or window call in `expr`.
fn folded_call(expr: &Expr) -> Option<String> {
    let functions = FunctionRegistry::new();
    match sqlparser::ast::visit_expressions(expr, |inner| match inner {
        Expr::Function(call)
            if call.over.is_some()
                || nodedb_sql::aggregate_walk::is_aggregate_call(call, &functions) =>
        {
            ControlFlow::Break(call.to_string())
        }
        _ => ControlFlow::Continue(()),
    }) {
        ControlFlow::Break(call) => Some(call),
        ControlFlow::Continue(()) => None,
    }
}

/// The last name part of every column `expr` reads.
fn column_names(expr: &Expr) -> Vec<String> {
    let mut names = Vec::new();
    let _ = sqlparser::ast::visit_expressions(expr, |inner| {
        let name = match inner {
            Expr::Identifier(name) => Some(name),
            Expr::CompoundIdentifier(parts) => parts.last(),
            _ => None,
        };
        names.extend(name.map(normalized));
        ControlFlow::<()>::Continue(())
    });
    names.sort();
    names.dedup();
    names
}

/// Refuse a name the subquery cannot resolve on its own: a column of the new
/// row, a column qualified with another relation, or a parameter.
fn refuse_unresolvable_names(subquery: &Query, select: &Select) -> Result<(), String> {
    let relation = relation_name(select);
    match sqlparser::ast::visit_expressions(subquery, |expr| match expr {
        Expr::CompoundIdentifier(parts)
            if parts
                .first()
                .is_some_and(|qualifier| Some(normalized(qualifier)) != relation) =>
        {
            ControlFlow::Break(format!(
                "the subquery reads '{expr}', which is not a column of the relation it selects \
                 from. A subquery that reads the new row is not supported"
            ))
        }
        Expr::Value(value) if matches!(value.value, Value::Placeholder(_)) => {
            ControlFlow::Break(format!("the subquery holds the parameter '{expr}'"))
        }
        _ => ControlFlow::Continue(()),
    }) {
        ControlFlow::Break(detail) => Err(detail),
        ControlFlow::Continue(()) => Ok(()),
    }
}

/// The name a column of the subquery's relation is qualified with: its alias,
/// or the last part of its name.
fn relation_name(select: &Select) -> Option<String> {
    let TableFactor::Table { name, alias, .. } = &select.from.first()?.relation else {
        return None;
    };
    match alias {
        Some(alias) => Some(normalized(&alias.name)),
        None => name.0.last()?.as_ident().map(normalized),
    }
}

fn is_new(ident: &Ident) -> bool {
    ident.value.eq_ignore_ascii_case("NEW")
}

/// `ident` as the catalog spells it: a quoted name as written, any other name
/// in lower case.
fn normalized(ident: &Ident) -> String {
    match ident.quote_style {
        Some(_) => ident.value.clone(),
        None => ident.value.to_lowercase(),
    }
}

/// Counts the queries of a statement, nested ones included.
struct QueryCount(usize);

impl Visitor for QueryCount {
    type Break = ();

    fn pre_visit_query(&mut self, _query: &Query) -> ControlFlow<()> {
        self.0 += 1;
        ControlFlow::Continue(())
    }
}

#[cfg(test)]
#[path = "subquery_tests.rs"]
mod tests;
