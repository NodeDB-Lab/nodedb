// SPDX-License-Identifier: BUSL-1.1

//! SQL AST inspection, predicate relaxation, and read-only safety guards for
//! open-schema `*` probing at `Describe('S')` / `Describe('P')`.

use std::collections::HashSet;
use std::ops::ControlFlow;

use nodedb_sql::types::SqlPlan;
use pgwire::api::Type;
use sqlparser::ast::{self, Visit, VisitMut};

use super::param_infer_wire::describe_params;

/// Return true only when executing `sql` once inside `Describe('P')` cannot
/// mutate tables or advance sequences (`nextval`/`setval`).
pub(super) fn is_safe_read_for_portal_start(sql: &str, plans: &[SqlPlan]) -> bool {
    if plans.is_empty() || !plans.iter().all(is_read_only_plan) {
        return false;
    }
    let (sql_stripped, _) = crate::control::server::session_auth::extract_on_deny(sql);
    let Ok(preprocessed) = nodedb_sql::parser::preprocess::preprocess(sql_stripped) else {
        return false;
    };
    if preprocessed.as_ref().is_some_and(|p| p.is_upsert) {
        return false;
    }
    let effective_sql = preprocessed
        .as_ref()
        .map_or(sql_stripped, |p| p.sql.as_str());
    let Ok(stmts) = nodedb_sql::parser::statement::parse_sql(effective_sql) else {
        return false;
    };
    if stmts.len() != 1 || !matches!(stmts.first(), Some(ast::Statement::Query(_))) {
        return false;
    }
    struct GuardVisitor;
    impl ast::Visitor for GuardVisitor {
        type Break = ();
        fn pre_visit_statement(&mut self, s: &ast::Statement) -> ControlFlow<Self::Break> {
            if matches!(s, ast::Statement::Query(_)) {
                ControlFlow::Continue(())
            } else {
                ControlFlow::Break(())
            }
        }
        fn pre_visit_select(&mut self, s: &ast::Select) -> ControlFlow<Self::Break> {
            if s.into.is_some() {
                ControlFlow::Break(())
            } else {
                ControlFlow::Continue(())
            }
        }
        fn pre_visit_expr(&mut self, expr: &ast::Expr) -> ControlFlow<Self::Break> {
            if let ast::Expr::Function(func) = expr {
                let name = func.name.to_string().to_ascii_lowercase();
                let bare = name.rsplit('.').next().unwrap_or(name.as_str());
                if matches!(bare, "nextval" | "setval") {
                    return ControlFlow::Break(());
                }
            }
            ControlFlow::Continue(())
        }
    }
    let mut visitor = GuardVisitor;
    stmts
        .iter()
        .all(|stmt| Visit::visit(stmt, &mut visitor).is_continue())
}

fn is_read_only_plan(plan: &SqlPlan) -> bool {
    match plan {
        SqlPlan::ConstantResult { .. }
        | SqlPlan::Scan { .. }
        | SqlPlan::PointGet { .. }
        | SqlPlan::DocumentIndexLookup(_)
        | SqlPlan::RangeScan(_)
        | SqlPlan::TimeseriesScan(_)
        | SqlPlan::VectorSearch { .. }
        | SqlPlan::MultiVectorSearch { .. }
        | SqlPlan::SparseSearch { .. }
        | SqlPlan::TextSearch(_)
        | SqlPlan::HybridSearch(_)
        | SqlPlan::HybridSearchTriple(_)
        | SqlPlan::SpatialScan { .. }
        | SqlPlan::RecursiveScan(_)
        | SqlPlan::RecursiveValue(_)
        | SqlPlan::ArraySlice(_)
        | SqlPlan::ArrayAgg(_)
        | SqlPlan::ArrayElementwise { .. }
        | SqlPlan::LateralTopK(_)
        | SqlPlan::LateralLoop(_) => true,
        SqlPlan::Join { left, right, .. } => is_read_only_plan(left) && is_read_only_plan(right),
        SqlPlan::Aggregate { input, .. } | SqlPlan::Subquery { input, .. } => {
            is_read_only_plan(input)
        }
        SqlPlan::Union { inputs, .. } => inputs.iter().all(is_read_only_plan),
        SqlPlan::Intersect { left, right, .. } | SqlPlan::Except { left, right, .. } => {
            is_read_only_plan(left) && is_read_only_plan(right)
        }
        SqlPlan::Cte(cte) => {
            cte.definitions
                .iter()
                .all(|(_, def)| is_read_only_plan(def))
                && is_read_only_plan(&cte.outer)
        }
        SqlPlan::Insert(_)
        | SqlPlan::KvInsert(_)
        | SqlPlan::Upsert(_)
        | SqlPlan::InsertSelect { .. }
        | SqlPlan::Update { .. }
        | SqlPlan::UpdateFrom { .. }
        | SqlPlan::Delete { .. }
        | SqlPlan::Truncate { .. }
        | SqlPlan::TimeseriesIngest(_)
        | SqlPlan::CreateArray(_)
        | SqlPlan::DropArray { .. }
        | SqlPlan::AlterArray(_)
        | SqlPlan::InsertArray(_)
        | SqlPlan::DeleteArray(_)
        | SqlPlan::ArrayFlush { .. }
        | SqlPlan::ArrayCompact { .. }
        | SqlPlan::Merge(_)
        | SqlPlan::VectorPrimaryInsert(_)
        | SqlPlan::VectorPrimaryDelete(_)
        | SqlPlan::VectorPrimaryTruncate(_)
        | SqlPlan::VectorPrimaryUpdate(_)
        | SqlPlan::CreateIndex(_)
        | SqlPlan::DropIndex(_) => false,
    }
}

/// Build a non-mutating SELECT probe for `Describe('S')` by relaxing boolean
/// predicates containing `$N` placeholders to `TRUE` and substituting remaining
/// placeholders with Describe NULL defaults.
pub(super) fn build_relaxed_select_probe_sql(
    sql: &str,
    param_types: &[Option<Type>],
) -> Option<String> {
    let (sql_stripped, _) = crate::control::server::session_auth::extract_on_deny(sql);
    let preprocessed = nodedb_sql::parser::preprocess::preprocess(sql_stripped).ok()?;
    let effective_sql = preprocessed
        .as_ref()
        .map_or(sql_stripped, |p| p.sql.as_str());
    let mut stmts = nodedb_sql::parser::statement::parse_sql(effective_sql).ok()?;
    if stmts.len() != 1 || !matches!(stmts.first(), Some(ast::Statement::Query(_))) {
        return None;
    }
    let stmt = stmts.first_mut()?;
    let mut relax = PlaceholderRelaxer;
    let _ = VisitMut::visit(stmt, &mut relax);
    let params = describe_params(param_types);
    nodedb_sql::params::bind_params(stmt, &params);
    Some(stmt.to_string())
}

/// Build non-mutating read probe SQL queries for `UPDATE`/`DELETE`/`MERGE` targets.
pub(super) fn build_dml_probe_sqls(
    sql: &str,
    collection: &str,
    bound_params: Option<&[nodedb_sql::ParamValue]>,
) -> Vec<String> {
    let fallback = format!("SELECT * FROM {} LIMIT 64", quote_ident(collection));
    let Some(contextual) = contextual_dml_probe(sql, bound_params) else {
        return vec![fallback];
    };
    if bound_params.is_some() {
        vec![contextual]
    } else {
        vec![contextual, fallback]
    }
}

fn contextual_dml_probe(
    sql: &str,
    bound_params: Option<&[nodedb_sql::ParamValue]>,
) -> Option<String> {
    let (sql_stripped, _) = crate::control::server::session_auth::extract_on_deny(sql);
    let preprocessed = nodedb_sql::parser::preprocess::preprocess(sql_stripped).ok()?;
    let effective_sql = preprocessed
        .as_ref()
        .map_or(sql_stripped, |p| p.sql.as_str());
    let mut stmts = nodedb_sql::parser::statement::parse_sql(effective_sql).ok()?;
    if stmts.len() != 1 {
        return None;
    }
    let mut stmt = stmts.pop()?;
    let with_prefix = match &stmt {
        ast::Statement::Query(q) => q.with.as_ref().map(|w| format!("{w} ")),
        _ => None,
    };
    if let Some(params) = bound_params {
        nodedb_sql::params::bind_params(&mut stmt, params);
    } else {
        let mut relax = PlaceholderRelaxer;
        let _ = VisitMut::visit(&mut stmt, &mut relax);
    }
    let inner = match stmt {
        ast::Statement::Query(q) => match *q.body {
            ast::SetExpr::Update(s) | ast::SetExpr::Delete(s) | ast::SetExpr::Merge(s) => s,
            _ => return None,
        },
        other => other,
    };
    let select_sql = match inner {
        ast::Statement::Update(u) if u.from.is_none() => match &u.selection {
            Some(sel) => format!("SELECT * FROM {} WHERE {sel} LIMIT 64", u.table),
            None => format!("SELECT * FROM {} LIMIT 64", u.table),
        },
        ast::Statement::Delete(d) => {
            let from_tables = match &d.from {
                ast::FromTable::WithFromKeyword(t) | ast::FromTable::WithoutKeyword(t) => t,
            };
            let first = from_tables.first()?;
            match &d.selection {
                Some(sel) => format!("SELECT * FROM {first} WHERE {sel} LIMIT 64"),
                None => format!("SELECT * FROM {first} LIMIT 64"),
            }
        }
        ast::Statement::Merge(m) => format!("SELECT * FROM {} LIMIT 64", m.table),
        _ => return None,
    };
    Some(match with_prefix {
        Some(prefix) => format!("{prefix}{select_sql}"),
        None => select_sql,
    })
}

struct PlaceholderRelaxer;

impl ast::VisitorMut for PlaceholderRelaxer {
    type Break = ();

    fn pre_visit_query(&mut self, query: &mut ast::Query) -> ControlFlow<Self::Break> {
        if let Some(ref clause) = query.limit_clause
            && limit_clause_has_placeholder(clause)
        {
            query.limit_clause = None;
        }
        ControlFlow::Continue(())
    }

    fn pre_visit_select(&mut self, select: &mut ast::Select) -> ControlFlow<Self::Break> {
        if let Some(expr) = &mut select.selection {
            relax_bool_expr(expr);
        }
        if let Some(expr) = &mut select.having {
            relax_bool_expr(expr);
        }
        if let Some(expr) = &mut select.qualify {
            relax_bool_expr(expr);
        }
        if let Some(expr) = &mut select.prewhere {
            relax_bool_expr(expr);
        }
        for table in &mut select.from {
            for join in &mut table.joins {
                if let Some(ast::JoinConstraint::On(expr)) =
                    join_constraint_mut(&mut join.join_operator)
                {
                    relax_bool_expr(expr);
                }
            }
        }
        ControlFlow::Continue(())
    }

    fn pre_visit_statement(&mut self, stmt: &mut ast::Statement) -> ControlFlow<Self::Break> {
        match stmt {
            ast::Statement::Update(u) => {
                if let Some(expr) = &mut u.selection {
                    relax_bool_expr(expr);
                }
            }
            ast::Statement::Delete(d) => {
                if let Some(expr) = &mut d.selection {
                    relax_bool_expr(expr);
                }
            }
            _ => {}
        }
        ControlFlow::Continue(())
    }
}

fn join_constraint_mut(op: &mut ast::JoinOperator) -> Option<&mut ast::JoinConstraint> {
    match op {
        ast::JoinOperator::Join(c)
        | ast::JoinOperator::Inner(c)
        | ast::JoinOperator::Left(c)
        | ast::JoinOperator::LeftOuter(c)
        | ast::JoinOperator::Right(c)
        | ast::JoinOperator::RightOuter(c)
        | ast::JoinOperator::FullOuter(c)
        | ast::JoinOperator::CrossJoin(c)
        | ast::JoinOperator::Semi(c)
        | ast::JoinOperator::LeftSemi(c)
        | ast::JoinOperator::RightSemi(c)
        | ast::JoinOperator::Anti(c)
        | ast::JoinOperator::LeftAnti(c)
        | ast::JoinOperator::RightAnti(c)
        | ast::JoinOperator::StraightJoin(c)
        | ast::JoinOperator::AsOf { constraint: c, .. } => Some(c),
        ast::JoinOperator::CrossApply
        | ast::JoinOperator::OuterApply
        | ast::JoinOperator::ArrayJoin
        | ast::JoinOperator::LeftArrayJoin
        | ast::JoinOperator::InnerArrayJoin => None,
    }
}

fn relax_bool_expr(expr: &mut ast::Expr) {
    match expr {
        ast::Expr::BinaryOp {
            left,
            op: ast::BinaryOperator::And | ast::BinaryOperator::Or | ast::BinaryOperator::Xor,
            right,
        } => {
            relax_bool_expr(left);
            relax_bool_expr(right);
        }
        ast::Expr::Nested(inner) => relax_bool_expr(inner),
        other if expr_has_placeholder(other) => {
            *other = ast::Expr::value(ast::Value::Boolean(true));
        }
        _ => {}
    }
}

fn expr_has_placeholder(expr: &ast::Expr) -> bool {
    struct Finder;
    impl ast::Visitor for Finder {
        type Break = ();
        fn pre_visit_value(&mut self, value: &ast::ValueWithSpan) -> ControlFlow<Self::Break> {
            if matches!(value.value, ast::Value::Placeholder(_)) {
                ControlFlow::Break(())
            } else {
                ControlFlow::Continue(())
            }
        }
    }
    let mut finder = Finder;
    Visit::visit(expr, &mut finder).is_break()
}

fn limit_clause_has_placeholder(clause: &ast::LimitClause) -> bool {
    match clause {
        ast::LimitClause::LimitOffset {
            limit,
            offset,
            limit_by,
        } => {
            limit.as_ref().is_some_and(expr_has_placeholder)
                || offset
                    .as_ref()
                    .is_some_and(|o| expr_has_placeholder(&o.value))
                || limit_by.iter().any(expr_has_placeholder)
        }
        ast::LimitClause::OffsetCommaLimit { offset, limit } => {
            expr_has_placeholder(offset) || expr_has_placeholder(limit)
        }
    }
}

/// Quote a SQL identifier safely for internal probe statements.
pub(super) fn quote_ident(ident: &str) -> String {
    format!("\"{}\"", ident.replace('"', "\"\""))
}

/// Collect unique source collection names referenced by `plans` for fallback probing.
pub(super) fn collect_plan_collections(plans: &[SqlPlan]) -> Vec<String> {
    let mut out = Vec::new();
    let mut seen = HashSet::new();
    for plan in plans {
        collect_from_plan(plan, &mut out, &mut seen);
    }
    out
}

fn collect_from_plan(plan: &SqlPlan, out: &mut Vec<String>, seen: &mut HashSet<String>) {
    let mut push = |name: &str| {
        if seen.insert(name.to_owned()) {
            out.push(name.to_owned());
        }
    };
    match plan {
        SqlPlan::Scan { collection, .. }
        | SqlPlan::PointGet { collection, .. }
        | SqlPlan::DocumentIndexLookup(nodedb_sql::types::DocumentIndexLookupPlan {
            collection,
            ..
        })
        | SqlPlan::RangeScan(nodedb_sql::types::RangeScanPlan { collection, .. })
        | SqlPlan::TimeseriesScan(nodedb_sql::types::TimeseriesScanPlan { collection, .. })
        | SqlPlan::VectorSearch { collection, .. }
        | SqlPlan::MultiVectorSearch { collection, .. }
        | SqlPlan::SparseSearch { collection, .. }
        | SqlPlan::TextSearch(nodedb_sql::types::TextSearchPlan { collection, .. })
        | SqlPlan::HybridSearch(nodedb_sql::types::HybridSearchPlan { collection, .. })
        | SqlPlan::HybridSearchTriple(nodedb_sql::types::HybridSearchTriplePlan {
            collection,
            ..
        })
        | SqlPlan::SpatialScan { collection, .. } => push(collection),
        SqlPlan::Join { left, right, .. }
        | SqlPlan::Intersect { left, right, .. }
        | SqlPlan::Except { left, right, .. } => {
            collect_from_plan(left, out, seen);
            collect_from_plan(right, out, seen);
        }
        SqlPlan::Aggregate { input, .. } | SqlPlan::Subquery { input, .. } => {
            collect_from_plan(input, out, seen);
        }
        SqlPlan::Union { inputs, .. } => {
            for input in inputs {
                collect_from_plan(input, out, seen);
            }
        }
        SqlPlan::Cte(cte) => {
            for (_, def) in &cte.definitions {
                collect_from_plan(def, out, seen);
            }
            collect_from_plan(&cte.outer, out, seen);
        }
        SqlPlan::LateralTopK(lt) => {
            push(&lt.inner_collection);
            collect_from_plan(&lt.outer, out, seen);
        }
        SqlPlan::LateralLoop(ll) => {
            collect_from_plan(&ll.outer, out, seen);
            collect_from_plan(&ll.inner, out, seen);
        }
        SqlPlan::RecursiveScan(rs) => push(&rs.collection),
        SqlPlan::Insert(p) => push(&p.collection),
        SqlPlan::KvInsert(p) => push(&p.collection),
        SqlPlan::Upsert(p) => push(&p.collection),
        SqlPlan::Update { collection, .. }
        | SqlPlan::UpdateFrom { collection, .. }
        | SqlPlan::Delete { collection, .. } => push(collection),
        SqlPlan::InsertSelect { target, source, .. } => {
            push(target);
            collect_from_plan(source, out, seen);
        }
        SqlPlan::Merge(m) => {
            push(&m.target);
            collect_from_plan(&m.source, out, seen);
        }
        SqlPlan::VectorPrimaryInsert(p) => push(&p.collection),
        SqlPlan::VectorPrimaryUpdate(p) => push(&p.collection),
        SqlPlan::VectorPrimaryDelete(p) => push(&p.collection),
        _ => {}
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn relax_select_probe_keeps_static_filter_and_drops_param_limit() {
        let probed = build_relaxed_select_probe_sql(
            "SELECT * FROM s WHERE kind = 'a' AND id = $1 LIMIT $2",
            &[Some(Type::TEXT), Some(Type::INT8)],
        )
        .expect("probe sql");
        let upper = probed.to_ascii_uppercase();
        assert!(
            upper.contains("KIND = 'A'") || probed.contains("kind = 'a'"),
            "{probed}"
        );
        assert!(upper.contains("TRUE"), "{probed}");
        assert!(!probed.contains("$1") && !probed.contains("$2"), "{probed}");
        assert!(!upper.contains("LIMIT"), "{probed}");
    }

    #[test]
    fn guard_rejects_sequence_mutators_and_writable_ctes() {
        assert!(!is_safe_read_for_portal_start(
            "SELECT *, nextval('seq') FROM s",
            &[]
        ));
        let single_scan = vec![SqlPlan::Scan {
            collection: "s".into(),
            alias: None,
            engine: nodedb_sql::types::query::EngineType::DocumentSchemaless,
            filters: Vec::new(),
            projection: Vec::new(),
            sort_keys: Vec::new(),
            limit: None,
            offset: 0,
            distinct: false,
            window_functions: Vec::new(),
            temporal: nodedb_sql::TemporalScope::default(),
        }];
        assert!(is_safe_read_for_portal_start(
            "SELECT * FROM s WHERE id = $1",
            &single_scan
        ));
        assert!(!is_safe_read_for_portal_start(
            "SELECT *, nextval('seq') FROM s",
            &single_scan
        ));
        assert!(!is_safe_read_for_portal_start(
            "WITH x AS (INSERT INTO s (id) VALUES ('a')) SELECT * FROM s",
            &single_scan
        ));
    }
}
