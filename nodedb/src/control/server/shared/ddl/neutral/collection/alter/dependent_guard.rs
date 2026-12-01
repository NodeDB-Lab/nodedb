// SPDX-License-Identifier: BUSL-1.1

//! Column-dependency guards shared by `ALTER COLLECTION ... DROP COLUMN` and
//! `ALTER COLLECTION ... RENAME COLUMN`.
//!
//! Refuses column drops and renames with SQLSTATE `2BP01` when any index,
//! constraint, computed field, vector config, or cross-collection reference
//! depends on the target column so secondary indexes, CHECK rules, state
//! transitions, and materialized sums never silently detach from it.

use std::ops::ControlFlow;

use nodedb_query::expr::SqlExpr;
use nodedb_types::DatabaseId;
use sqlparser::ast::{Expr, Query, SelectItem, SetExpr, Statement, Visit, Visitor};

use crate::control::security::catalog::StoredCollection;
use crate::control::server::shared::ddl::result::DdlError;
use crate::control::state::SharedState;

use super::support::err;

fn dependent_err(
    operation: &str,
    collection: &str,
    column_name: &str,
    dep_kind: &str,
    dep_name: &str,
) -> DdlError {
    err(
        "2BP01",
        format!(
            "cannot {operation} column '{column_name}' of '{collection}': \
             dependent {dep_kind} '{dep_name}' references it"
        ),
    )
}

/// Refuse `DROP COLUMN` / `RENAME COLUMN` with SQLSTATE `2BP01` if any index,
/// constraint, generated column, vector config, or cross-collection rule
/// references `column_name`.
pub(super) fn reject_if_column_has_dependents(
    state: &SharedState,
    database_id: DatabaseId,
    tenant_id: u64,
    coll: &StoredCollection,
    schema: &nodedb_types::columnar::StrictSchema,
    column_name: &str,
    operation: &str,
) -> Result<(), DdlError> {
    let catalog = state.credentials.catalog();

    let index_records = catalog
        .list_index_records_for_collection(database_id.as_u64(), tenant_id, &coll.name)
        .map_err(|e| DdlError::from_error(&e))?;
    for rec in &index_records {
        if rec.is_active
            && rec
                .fields
                .iter()
                .any(|f| field_path_root(f).eq_ignore_ascii_case(column_name))
        {
            return Err(dependent_err(
                operation,
                &coll.name,
                column_name,
                rec.kind.display_type(),
                &rec.name,
            ));
        }
    }

    for idx in &coll.indexes {
        if field_path_root(&idx.field).eq_ignore_ascii_case(column_name)
            || idx
                .predicate
                .as_deref()
                .is_some_and(|pred| sql_text_references_column(pred, &coll.name, column_name))
        {
            return Err(dependent_err(
                operation,
                &coll.name,
                column_name,
                "index",
                &idx.name,
            ));
        }
    }

    for cc in &coll.check_constraints {
        if sql_text_references_column(&cc.check_sql, &coll.name, column_name) {
            return Err(dependent_err(
                operation,
                &coll.name,
                column_name,
                "constraint",
                &cc.name,
            ));
        }
    }

    for sc in &coll.state_constraints {
        if sc.column.eq_ignore_ascii_case(column_name) {
            return Err(dependent_err(
                operation,
                &coll.name,
                column_name,
                "state constraint",
                &sc.name,
            ));
        }
    }

    for tc in &coll.transition_checks {
        if sql_expr_references_column(&tc.predicate, column_name) {
            return Err(dependent_err(
                operation,
                &coll.name,
                column_name,
                "transition check",
                &tc.name,
            ));
        }
    }

    for tg in &coll.type_guards {
        if field_path_root(&tg.field).eq_ignore_ascii_case(column_name)
            || tg
                .check_expr
                .as_deref()
                .is_some_and(|expr| sql_text_references_column(expr, &coll.name, column_name))
        {
            return Err(dependent_err(
                operation,
                &coll.name,
                column_name,
                "type guard",
                &tg.field,
            ));
        }
    }

    if let Some(bal) = &coll.balanced
        && [
            &bal.group_key_column,
            &bal.amount_column,
            &bal.entry_type_column,
        ]
        .iter()
        .any(|c| c.eq_ignore_ascii_case(column_name))
    {
        return Err(dependent_err(
            operation,
            &coll.name,
            column_name,
            "balanced constraint",
            "balanced",
        ));
    }

    if let Some(pl) = &coll.period_lock
        && pl.period_column.eq_ignore_ascii_case(column_name)
    {
        return Err(dependent_err(
            operation,
            &coll.name,
            column_name,
            "period lock",
            &pl.period_column,
        ));
    }

    if let Some(vp) = &coll.vector_primary
        && field_path_root(&vp.vector_field).eq_ignore_ascii_case(column_name)
    {
        return Err(dependent_err(
            operation,
            &coll.name,
            column_name,
            "vector primary config",
            &vp.vector_field,
        ));
    }

    for other in &schema.columns {
        if !other.name.eq_ignore_ascii_case(column_name)
            && other
                .generated_deps
                .iter()
                .any(|d| d.eq_ignore_ascii_case(column_name))
        {
            return Err(dependent_err(
                operation,
                &coll.name,
                column_name,
                "generated column",
                &other.name,
            ));
        }
    }

    for fd in &coll.field_defs {
        if !fd.name.eq_ignore_ascii_case(column_name)
            && (fd
                .generated_deps
                .iter()
                .any(|d| d.eq_ignore_ascii_case(column_name))
                || sql_text_references_column(&fd.value_expr, &coll.name, column_name)
                || sql_text_references_column(&fd.assert_expr, &coll.name, column_name))
        {
            return Err(dependent_err(
                operation,
                &coll.name,
                column_name,
                "field definition",
                &fd.name,
            ));
        }
    }

    let all_collections = catalog
        .load_collections_for_tenant(database_id, tenant_id)
        .map_err(|e| DdlError::from_error(&e))?;
    for other in all_collections.iter().filter(|c| c.is_active) {
        for sum in &other.materialized_sums {
            let refs_target = sum.target_collection.eq_ignore_ascii_case(&coll.name)
                && sum.target_column.eq_ignore_ascii_case(column_name);
            let refs_source = sum.source_collection.eq_ignore_ascii_case(&coll.name)
                && (sum.join_column.eq_ignore_ascii_case(column_name)
                    || sql_expr_references_column(&sum.value_expr, column_name));
            if refs_target || refs_source {
                return Err(dependent_err(
                    operation,
                    &coll.name,
                    column_name,
                    "materialized sum",
                    &format!("{}.{}", sum.target_collection, sum.target_column),
                ));
            }
        }
        if !other.name.eq_ignore_ascii_case(&coll.name)
            && let Some(pl) = &other.period_lock
            && pl.ref_table.eq_ignore_ascii_case(&coll.name)
            && (pl.ref_pk.eq_ignore_ascii_case(column_name)
                || pl.status_column.eq_ignore_ascii_case(column_name))
        {
            return Err(dependent_err(
                operation,
                &coll.name,
                column_name,
                "period lock",
                &other.name,
            ));
        }
    }

    Ok(())
}

fn field_path_root(field: &str) -> &str {
    let trimmed = field
        .strip_prefix("$.")
        .unwrap_or_else(|| field.strip_prefix('$').unwrap_or(field));
    trimmed.split(['.', '[']).next().unwrap_or(trimmed)
}

fn sql_expr_references_column(expr: &SqlExpr, column_name: &str) -> bool {
    match expr {
        SqlExpr::Column(c) | SqlExpr::OldColumn(c) | SqlExpr::ExcludedColumn(c) => {
            field_path_root(c).eq_ignore_ascii_case(column_name)
        }
        SqlExpr::BinaryOp { left, right, .. } | SqlExpr::QuantifiedCompare { left, right, .. } => {
            sql_expr_references_column(left, column_name)
                || sql_expr_references_column(right, column_name)
        }
        SqlExpr::Negate(inner)
        | SqlExpr::Cast { expr: inner, .. }
        | SqlExpr::IsNull { expr: inner, .. } => sql_expr_references_column(inner, column_name),
        SqlExpr::Function { args, .. } | SqlExpr::Coalesce(args) => args
            .iter()
            .any(|arg| sql_expr_references_column(arg, column_name)),
        SqlExpr::NullIf(a, b) => {
            sql_expr_references_column(a, column_name) || sql_expr_references_column(b, column_name)
        }
        SqlExpr::Case {
            operand,
            when_thens,
            else_expr,
        } => {
            operand
                .as_deref()
                .is_some_and(|e| sql_expr_references_column(e, column_name))
                || when_thens.iter().any(|(w, t)| {
                    sql_expr_references_column(w, column_name)
                        || sql_expr_references_column(t, column_name)
                })
                || else_expr
                    .as_deref()
                    .is_some_and(|e| sql_expr_references_column(e, column_name))
        }
        SqlExpr::Literal(_) => false,
    }
}

fn sql_text_references_column(sql_text: &str, collection_name: &str, column_name: &str) -> bool {
    if sql_text.trim().is_empty() {
        return false;
    }
    let wrapper = format!("SELECT ({sql_text})");
    // reconstructed-sql: parser-only scans stored predicate text for column identifiers without dispatch
    if let Ok(mut stmts) = nodedb_sql::parser::statement::parse_sql(&wrapper)
        && let Some(Statement::Query(query)) = stmts.pop()
        && let SetExpr::Select(select) = *query.body
        && let Some(SelectItem::UnnamedExpr(expr)) = select.projection.first()
    {
        let mut visitor = ColumnRefVisitor {
            collection: collection_name,
            column: column_name,
            subquery_depth: 0,
            found: false,
        };
        let _ = expr.visit(&mut visitor);
        return visitor.found;
    }
    if let Ok((expr, _)) = nodedb_query::expr_parse::parse_generated_expr(sql_text) {
        return sql_expr_references_column(&expr, column_name);
    }
    false
}

struct ColumnRefVisitor<'a> {
    collection: &'a str,
    column: &'a str,
    subquery_depth: u32,
    found: bool,
}

impl Visitor for ColumnRefVisitor<'_> {
    type Break = ();

    fn pre_visit_query(&mut self, _query: &Query) -> ControlFlow<()> {
        self.subquery_depth = self.subquery_depth.saturating_add(1);
        ControlFlow::Continue(())
    }

    fn post_visit_query(&mut self, _query: &Query) -> ControlFlow<()> {
        self.subquery_depth = self.subquery_depth.saturating_sub(1);
        ControlFlow::Continue(())
    }

    fn pre_visit_expr(&mut self, expr: &Expr) -> ControlFlow<()> {
        let matched = match expr {
            Expr::Identifier(ident) => {
                self.subquery_depth == 0 && ident.value.eq_ignore_ascii_case(self.column)
            }
            Expr::CompoundIdentifier(parts) if parts.len() >= 2 => {
                let prefix = &parts[0].value;
                if prefix.eq_ignore_ascii_case("new")
                    || prefix.eq_ignore_ascii_case("old")
                    || prefix.eq_ignore_ascii_case(self.collection)
                {
                    parts[1].value.eq_ignore_ascii_case(self.column)
                } else {
                    self.subquery_depth == 0 && prefix.eq_ignore_ascii_case(self.column)
                }
            }
            _ => false,
        };
        if matched {
            self.found = true;
            return ControlFlow::Break(());
        }
        ControlFlow::Continue(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn field_path_root_strips_json_prefix_and_array_suffix() {
        assert_eq!(field_path_root("$.code"), "code");
        assert_eq!(field_path_root("$.tags[]"), "tags");
        assert_eq!(field_path_root("$.meta.tier"), "meta");
        assert_eq!(field_path_root("code"), "code");
    }

    #[test]
    fn sql_text_detects_direct_qualified_and_ignores_literals_or_unrelated_subquery_cols() {
        assert!(sql_text_references_column("code > 0", "items", "code"));
        assert!(sql_text_references_column(
            "NEW.code <> ''",
            "items",
            "code"
        ));
        assert!(sql_text_references_column(
            "items.code IS NOT NULL",
            "items",
            "code"
        ));
        assert!(sql_text_references_column(
            "code IN (SELECT name FROM other_tbl WHERE status = 'ok')",
            "items",
            "code"
        ));
        assert!(!sql_text_references_column(
            "name = 'code' AND postcode > 0",
            "items",
            "code"
        ));
        assert!(!sql_text_references_column(
            "role IN (SELECT name FROM roles WHERE code = 'ok')",
            "items",
            "code"
        ));
    }

    #[test]
    fn sql_expr_detects_column_old_and_excluded_refs() {
        let pred = SqlExpr::BinaryOp {
            left: Box::new(SqlExpr::OldColumn("status".into())),
            op: nodedb_query::expr::BinaryOp::NotEq,
            right: Box::new(SqlExpr::Column("status".into())),
        };
        assert!(sql_expr_references_column(&pred, "status"));
        assert!(!sql_expr_references_column(&pred, "other"));
    }
}
