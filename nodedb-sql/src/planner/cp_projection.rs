// SPDX-License-Identifier: Apache-2.0

//! Control-Plane-computed SELECT-list items.
//!
//! A SELECT-list item over a relation that calls a sequence accessor cannot
//! run on the Data Plane: the row evaluator holds no sequence state. The
//! planner marks such an item [`Projection::CpComputed`], and the Control
//! Plane evaluates it once per output row after the rows return. Detection
//! runs on the AST, so an item with no accessor converts exactly as before,
//! against the ordinary scope.

use core::ops::ControlFlow;

use sqlparser::ast::{self, Expr, Visit, Visitor};

use crate::error::Result;
use crate::functions::sequence_accessor::is_sequence_accessor;
use crate::resolver::ColumnScope;
use crate::resolver::columns::TableScope;
use crate::resolver::expr::convert_expr;
use crate::types::plan::contains_sequence_accessor;
use crate::types::{Projection, SqlExpr, WindowSpec};

/// A copy of `scope` that resolves sequence accessors, when `scope` iterates
/// rows and backs the statement's output SELECT. A FROM-less SELECT gets
/// `None`: the planner evaluates the accessor itself there, and the item
/// stays an ordinary `Computed` entry. A nested SELECT (subquery, CTE
/// body, derived table, INSERT or MERGE source, or a branch of a nested set
/// operation) gets `None` too: the Control Plane evaluates the statement's
/// output rows only, so the ordinary scope refuses the accessor there. A
/// branch of the statement's own set operation produces output rows, and
/// the set-operation resolver evaluates its accessors.
pub fn cp_projection_scope(scope: &TableScope) -> Option<TableScope> {
    (scope.is_row_scope() && scope.is_statement_output())
        .then(|| scope.clone().allowing_cp_functions())
}

/// The lowercase name of the first sequence accessor `expr` calls, at any
/// nesting depth.
pub fn ast_sequence_accessor(expr: &Expr) -> Option<String> {
    let mut detector = AccessorDetector { found: None };
    let _ = expr.visit(&mut detector);
    detector.found
}

/// Whether `expr` calls a sequence accessor anywhere, at any nesting depth.
pub fn ast_calls_sequence_accessor(expr: &Expr) -> bool {
    ast_sequence_accessor(expr).is_some()
}

struct AccessorDetector {
    found: Option<String>,
}

impl Visitor for AccessorDetector {
    type Break = ();

    fn pre_visit_expr(&mut self, expr: &Expr) -> ControlFlow<()> {
        if let Expr::Function(f) = expr
            && f.name.0.len() == 1
            && let Some(ast::ObjectNamePart::Identifier(ident)) = f.name.0.first()
            && is_sequence_accessor(&ident.value)
        {
            self.found = Some(ident.value.to_ascii_lowercase());
            return ControlFlow::Break(());
        }
        ControlFlow::Continue(())
    }
}

/// Convert one SELECT item into a [`Projection::CpComputed`] when it calls a
/// sequence accessor over a relation. `None` when the item holds no accessor
/// or no relation is in scope; the caller converts it the ordinary way.
///
/// An accessor inside a subquery is not the item's own: the subquery body
/// resolves in a nested scope, which refuses it.
pub fn convert_cp_item(
    expr: &Expr,
    alias: String,
    cp_scope: Option<&TableScope>,
) -> Result<Option<Projection>> {
    let Some(cp_scope) = cp_scope else {
        return Ok(None);
    };
    if !ast_calls_sequence_accessor(expr) {
        return Ok(None);
    }
    let converted = convert_expr(expr, &ColumnScope::Relations(cp_scope))?;
    if !contains_sequence_accessor(&converted) {
        return Ok(None);
    }
    Ok(Some(Projection::CpComputed {
        expr: converted,
        alias,
    }))
}

/// A computed item as a Control-Plane computed item.
///
/// A computed item that is a bare column under an alias stays `Computed`: the
/// value is the stored column, looked up under the source name and displayed
/// under the alias, so nothing is evaluated. Every other item passes through.
pub fn to_cp_computed(projection: Projection) -> Projection {
    match projection {
        Projection::Computed { expr, alias } => match expr {
            SqlExpr::Column { .. } => Projection::Computed { expr, alias },
            SqlExpr::Function { .. }
            | SqlExpr::Literal(_)
            | SqlExpr::BinaryOp { .. }
            | SqlExpr::UnaryOp { .. }
            | SqlExpr::Case { .. }
            | SqlExpr::Cast { .. }
            | SqlExpr::Subquery(_)
            | SqlExpr::Wildcard
            | SqlExpr::IsNull { .. }
            | SqlExpr::InList { .. }
            | SqlExpr::QuantifiedCompare { .. }
            | SqlExpr::Between { .. }
            | SqlExpr::Like { .. }
            | SqlExpr::ArrayLiteral(_) => Projection::CpComputed { expr, alias },
        },
        Projection::Column(_)
        | Projection::Star
        | Projection::QualifiedStar(_)
        | Projection::CpComputed { .. } => projection,
    }
}

/// Whether `projection` holds a star beside an evaluated entry.
///
/// A join evaluates no entry beside a star. Its rows keep every merged
/// field, so such a list projects in a tail over the join's rows. A renamed
/// column reads a field and needs no tail. A Control-Plane entry evaluates
/// after the rows return.
pub fn star_beside_evaluated(projection: &[Projection]) -> bool {
    let has_star = projection
        .iter()
        .any(|p| matches!(p, Projection::Star | Projection::QualifiedStar(_)));
    has_star && holds_evaluated_entry(projection)
}

/// Whether `projection` holds an entry the Data Plane evaluates: a computed
/// entry that is no renamed column.
///
/// A join over one relation keys its merged fields `qualifier.column`, and
/// such an entry reads its columns by those keys. So it evaluates in a tail
/// over the join's rows, which names every field that way.
pub fn holds_evaluated_entry(projection: &[Projection]) -> bool {
    projection.iter().any(|p| {
        matches!(p, Projection::Computed { expr, .. } if !matches!(expr, SqlExpr::Column { .. }))
    })
}

/// Whether `projection` reads a column by name over a join of one relation
/// with its subqueries: an evaluated entry, or any column beside a star.
///
/// Without a star the join emits a column itself. Beside one it emits every
/// merged field and no other, and a named column finds its value only under
/// the key `qualifier.column`.
pub fn reads_merged_rows(projection: &[Projection]) -> bool {
    let is_star = |p: &Projection| matches!(p, Projection::Star | Projection::QualifiedStar(_));
    holds_evaluated_entry(projection)
        || projection.iter().any(is_star) && !projection.iter().all(is_star)
}

/// The projection a scan that emits only its evaluated columns runs beside a
/// star.
///
/// A document or timeseries scan that evaluates a computed entry emits that
/// entry alone and drops the stored columns. A star needs those columns. So
/// beside a star, every evaluated entry becomes [`Projection::CpComputed`],
/// and the scan emits the whole stored row. A renamed column stays
/// `Computed`: it reads the stored column and evaluates nothing. A window
/// alias stays too, because its window function fills it. Without a star the
/// projection returns unchanged.
pub fn star_beside_computed(
    projection: Vec<Projection>,
    window_functions: &[WindowSpec],
) -> Vec<Projection> {
    let has_star = projection
        .iter()
        .any(|p| matches!(p, Projection::Star | Projection::QualifiedStar(_)));
    if !has_star {
        return projection;
    }
    projection
        .into_iter()
        .map(|p| {
            let window_alias = matches!(
                &p,
                Projection::Computed { alias, .. }
                    if window_functions.iter().any(|spec| &spec.alias == alias)
            );
            if window_alias { p } else { to_cp_computed(p) }
        })
        .collect()
}

/// `projection` with each Control-Plane entry naming its fields by the keys
/// a join's merged rows carry.
///
/// The Control Plane evaluates an entry over the flat output row by bare
/// field names. A merged row keys a field `qualifier.column`, so a column
/// `q.c` of an entry reads the field named `q.c`.
pub fn cp_entries_over_merged_rows(projection: Vec<Projection>) -> Vec<Projection> {
    projection
        .into_iter()
        .map(|entry| match entry {
            Projection::CpComputed { mut expr, alias } => {
                name_merged_fields(&mut expr);
                Projection::CpComputed { expr, alias }
            }
            Projection::Computed { .. }
            | Projection::Column(_)
            | Projection::Star
            | Projection::QualifiedStar(_) => entry,
        })
        .collect()
}

/// Rewrite each qualified column of `expr` to the bare field `q.c`.
fn name_merged_fields(expr: &mut SqlExpr) {
    match expr {
        SqlExpr::Column { table, name } => {
            if let Some(qualifier) = table.take() {
                *name = format!("{qualifier}.{name}");
            }
        }
        SqlExpr::Literal(_) | SqlExpr::Wildcard | SqlExpr::Subquery(_) => {}
        SqlExpr::BinaryOp { left, right, .. } | SqlExpr::QuantifiedCompare { left, right, .. } => {
            name_merged_fields(left);
            name_merged_fields(right);
        }
        SqlExpr::UnaryOp { expr, .. }
        | SqlExpr::Cast { expr, .. }
        | SqlExpr::IsNull { expr, .. } => name_merged_fields(expr),
        SqlExpr::Function { args, .. } | SqlExpr::ArrayLiteral(args) => {
            args.iter_mut().for_each(name_merged_fields);
        }
        SqlExpr::Case {
            operand,
            when_then,
            else_expr,
        } => {
            if let Some(operand) = operand {
                name_merged_fields(operand);
            }
            for (when, then) in when_then.iter_mut() {
                name_merged_fields(when);
                name_merged_fields(then);
            }
            if let Some(else_expr) = else_expr {
                name_merged_fields(else_expr);
            }
        }
        SqlExpr::InList { expr, list, .. } => {
            name_merged_fields(expr);
            list.iter_mut().for_each(name_merged_fields);
        }
        SqlExpr::Between {
            expr, low, high, ..
        } => {
            name_merged_fields(expr);
            name_merged_fields(low);
            name_merged_fields(high);
        }
        SqlExpr::Like { expr, pattern, .. } => {
            name_merged_fields(expr);
            name_merged_fields(pattern);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::resolver::columns::test_support::open_scope;
    use sqlparser::dialect::GenericDialect;
    use sqlparser::parser::Parser;

    fn select_expr(sql: &str) -> Expr {
        let stmts = Parser::parse_sql(&GenericDialect {}, sql).unwrap();
        match stmts.into_iter().next().unwrap() {
            ast::Statement::Query(q) => match *q.body {
                ast::SetExpr::Select(s) => match s.projection.into_iter().next().unwrap() {
                    ast::SelectItem::UnnamedExpr(e)
                    | ast::SelectItem::ExprWithAlias { expr: e, .. } => e,
                    other => panic!("unexpected projection item {other:?}"),
                },
                _ => panic!("expected SELECT"),
            },
            _ => panic!("expected query"),
        }
    }

    #[test]
    fn ast_detection_sees_nested_accessors_only() {
        assert!(ast_calls_sequence_accessor(&select_expr(
            "SELECT CASE WHEN a > 0 THEN nextval('s') * 2 ELSE 0 END"
        )));
        assert!(ast_calls_sequence_accessor(&select_expr(
            "SELECT coalesce(currval('s'), 0)"
        )));
        assert!(!ast_calls_sequence_accessor(&select_expr(
            "SELECT upper(a) || 'nextval'"
        )));
    }

    #[test]
    fn a_from_less_scope_never_marks_an_item() {
        let scope = TableScope::new().as_statement_output();
        assert!(cp_projection_scope(&scope).is_none());
        let item = convert_cp_item(&select_expr("SELECT nextval('s')"), "n".into(), None).unwrap();
        assert!(item.is_none());
    }

    #[test]
    fn a_nested_select_scope_never_marks_an_item() {
        assert!(cp_projection_scope(&open_scope("t")).is_none());
        let nested = open_scope("t")
            .as_statement_output()
            .nested_in(TableScope::new());
        assert!(cp_projection_scope(&nested).is_none());
    }

    #[test]
    fn an_accessor_item_over_a_relation_is_cp_computed() {
        let cp_scope = cp_projection_scope(&open_scope("t").as_statement_output())
            .expect("statement-output row scope");
        let item = convert_cp_item(
            &select_expr("SELECT nextval('s') + id"),
            "n".into(),
            Some(&cp_scope),
        )
        .unwrap()
        .expect("accessor item is Control-Plane computed");
        match item {
            Projection::CpComputed { expr, alias } => {
                assert_eq!(alias, "n");
                assert!(matches!(expr, SqlExpr::BinaryOp { .. }));
            }
            other => panic!("expected CpComputed, got {other:?}"),
        }
    }

    fn column(name: &str) -> SqlExpr {
        SqlExpr::Column {
            table: None,
            name: name.into(),
        }
    }

    /// Beside a star, an evaluated entry moves to the Control Plane. A
    /// renamed column and a window alias stay where they are.
    #[test]
    fn a_star_moves_evaluated_entries_to_the_control_plane() {
        let upper = SqlExpr::Function {
            name: "upper".into(),
            args: vec![column("a")],
            distinct: false,
        };
        let window = WindowSpec {
            function: "row_number".into(),
            args: Vec::new(),
            partition_by: Vec::new(),
            order_by: Vec::new(),
            alias: "rn".into(),
            frame: Default::default(),
        };
        let projection = vec![
            Projection::Computed {
                expr: column("a"),
                alias: "x".into(),
            },
            Projection::Computed {
                expr: upper.clone(),
                alias: "u".into(),
            },
            Projection::Computed {
                expr: SqlExpr::Function {
                    name: "row_number".into(),
                    args: Vec::new(),
                    distinct: false,
                },
                alias: "rn".into(),
            },
            Projection::Star,
        ];
        let moved = star_beside_computed(projection.clone(), std::slice::from_ref(&window));
        assert!(matches!(&moved[0], Projection::Computed { alias, .. } if alias == "x"));
        assert!(matches!(&moved[1], Projection::CpComputed { alias, .. } if alias == "u"));
        assert!(matches!(&moved[2], Projection::Computed { alias, .. } if alias == "rn"));
        assert!(matches!(moved[3], Projection::Star));

        let named = star_beside_computed(projection[..2].to_vec(), &[]);
        assert!(matches!(&named[1], Projection::Computed { alias, .. } if alias == "u"));
    }

    #[test]
    fn a_plain_item_over_a_relation_is_left_to_the_ordinary_path() {
        let cp_scope = cp_projection_scope(&open_scope("t").as_statement_output())
            .expect("statement-output row scope");
        let item =
            convert_cp_item(&select_expr("SELECT id + 1"), "n".into(), Some(&cp_scope)).unwrap();
        assert!(item.is_none());
    }
}
