// SPDX-License-Identifier: BUSL-1.1

//! Static target-collection extraction for `DEFINE EVENT ... THEN <action>`.
//!
//! Resolves placeholder tokens (`$collection`, `$document_id`, `$operation`),
//! preprocesses NodeDB DML sugar (`UPSERT`, object literals, temporal / vector
//! search clauses), parses the resulting SQL AST, and collects every referenced
//! relation name while tracking lexical CTE scopes so CTE definitions cannot
//! shadow same-named collections. Returns `None` whenever the action cannot be
//! statically reduced to resolved plain collections (forcing a tenant-admin
//! check in `field_def::define_event`).

use std::collections::HashSet;
use std::ops::ControlFlow;

use sqlparser::ast::{self, Visit, Visitor};

/// Extract every target collection referenced by `then_action`.
///
/// Returns `None` when `then_action` fails template rendering, fails SQL
/// parsing, contains multiple statements, uses unsupported SQL statements or
/// non-table relation factors (table-valued functions, `TABLE ...`, `SELECT INTO`),
/// or references schema-qualified non-`_system` relations.
pub(super) fn extract_then_targets(then_action: &str, on_collection: &str) -> Option<Vec<String>> {
    let rendered = crate::control::event_trigger::render_template_with_placeholders(
        then_action,
        on_collection,
        "__doc_id__",
        "INSERT",
    )
    .ok()?;
    let preprocessed = nodedb_sql::parser::preprocess::preprocess(&rendered).ok()?;
    let sql_to_parse = preprocessed
        .as_ref()
        .map_or(rendered.as_str(), |p| p.sql.as_str());
    let statements = nodedb_sql::parser::statement::parse_sql(sql_to_parse).ok()?;
    if statements.len() != 1 {
        return None;
    }

    let mut collector = ThenTargetCollector::default();
    let _ = Visit::visit(&statements[0], &mut collector);
    if collector.unresolvable {
        return None;
    }
    Some(collector.targets)
}

struct PendingCte {
    query_ptr: usize,
    name: String,
}

struct CteFrame {
    pending: Vec<PendingCte>,
    visible: HashSet<String>,
}

#[derive(Default)]
struct ThenTargetCollector {
    targets: Vec<String>,
    seen_targets: HashSet<String>,
    write_target_ptrs: HashSet<usize>,
    cte_frames: Vec<CteFrame>,
    unresolvable: bool,
}

impl ThenTargetCollector {
    fn fail(&mut self) -> ControlFlow<()> {
        self.unresolvable = true;
        ControlFlow::Break(())
    }

    fn is_cte_visible(&self, name: &str) -> bool {
        self.cte_frames
            .iter()
            .rev()
            .any(|frame| frame.visible.contains(name))
    }

    fn push_target(&mut self, name: String) {
        if self.seen_targets.insert(name.clone()) {
            self.targets.push(name);
        }
    }

    fn record_unshadowed_relation(&mut self, name: &ast::ObjectName) -> ControlFlow<()> {
        self.write_target_ptrs
            .insert(std::ptr::from_ref(name) as usize);
        match normalize_relation(name) {
            Some(NormalizedRelation::Collection(target)) => {
                self.push_target(target);
                ControlFlow::Continue(())
            }
            Some(NormalizedRelation::Unqualified(target)) => {
                self.push_target(target);
                ControlFlow::Continue(())
            }
            None => self.fail(),
        }
    }

    fn record_table_factor_write_target(&mut self, factor: &ast::TableFactor) -> ControlFlow<()> {
        match factor {
            ast::TableFactor::Table {
                name, args: None, ..
            } => self.record_unshadowed_relation(name),
            _ => self.fail(),
        }
    }
}

impl Visitor for ThenTargetCollector {
    type Break = ();

    fn pre_visit_statement(&mut self, stmt: &ast::Statement) -> ControlFlow<Self::Break> {
        match stmt {
            ast::Statement::Query(_) => ControlFlow::Continue(()),
            ast::Statement::Truncate(trunc) => {
                for target in &trunc.table_names {
                    self.record_unshadowed_relation(&target.name)?;
                }
                ControlFlow::Continue(())
            }
            ast::Statement::Insert(ins) => {
                if !ins.multi_table_into_clauses.is_empty()
                    || !ins.multi_table_when_clauses.is_empty()
                    || ins.multi_table_else_clause.is_some()
                {
                    return self.fail();
                }
                match &ins.table {
                    ast::TableObject::TableName(name) => self.record_unshadowed_relation(name),
                    ast::TableObject::TableFunction(_) | ast::TableObject::TableQuery(_) => {
                        self.fail()
                    }
                }
            }
            ast::Statement::Update(upd) => {
                self.record_table_factor_write_target(&upd.table.relation)
            }
            ast::Statement::Delete(del) => {
                for name in &del.tables {
                    self.record_unshadowed_relation(name)?;
                }
                let from_tables = match &del.from {
                    ast::FromTable::WithFromKeyword(t) | ast::FromTable::WithoutKeyword(t) => t,
                };
                for twj in from_tables {
                    self.record_table_factor_write_target(&twj.relation)?;
                }
                ControlFlow::Continue(())
            }
            ast::Statement::Merge(merge) => self.record_table_factor_write_target(&merge.table),
            _ => self.fail(),
        }
    }

    fn pre_visit_query(&mut self, query: &ast::Query) -> ControlFlow<Self::Break> {
        if set_expr_contains_bare_table(&query.body) {
            return self.fail();
        }
        let mut pending = Vec::new();
        if let Some(with) = &query.with {
            if with.recursive {
                return self.fail();
            }
            for cte in &with.cte_tables {
                let Ok(name) = nodedb_sql::reserved::check_ast_identifier(&cte.alias.name) else {
                    return self.fail();
                };
                pending.push(PendingCte {
                    query_ptr: std::ptr::from_ref(cte.query.as_ref()) as usize,
                    name,
                });
            }
        }
        self.cte_frames.push(CteFrame {
            pending,
            visible: HashSet::new(),
        });
        ControlFlow::Continue(())
    }

    fn post_visit_query(&mut self, query: &ast::Query) -> ControlFlow<Self::Break> {
        let _popped = self.cte_frames.pop();
        let query_ptr = std::ptr::from_ref(query) as usize;
        if let Some(parent) = self.cte_frames.last_mut()
            && let Some(pos) = parent.pending.iter().position(|p| p.query_ptr == query_ptr)
        {
            let finished = parent.pending.swap_remove(pos);
            parent.visible.insert(finished.name);
        }
        ControlFlow::Continue(())
    }

    fn pre_visit_select(&mut self, select: &ast::Select) -> ControlFlow<Self::Break> {
        if select.into.is_some() {
            return self.fail();
        }
        ControlFlow::Continue(())
    }

    fn pre_visit_table_factor(
        &mut self,
        table_factor: &ast::TableFactor,
    ) -> ControlFlow<Self::Break> {
        match table_factor {
            ast::TableFactor::Table { args: None, .. }
            | ast::TableFactor::Derived { .. }
            | ast::TableFactor::NestedJoin { .. } => ControlFlow::Continue(()),
            _ => self.fail(),
        }
    }

    fn pre_visit_relation(&mut self, relation: &ast::ObjectName) -> ControlFlow<Self::Break> {
        let ptr = std::ptr::from_ref(relation) as usize;
        if self.write_target_ptrs.contains(&ptr) {
            return ControlFlow::Continue(());
        }
        match normalize_relation(relation) {
            Some(NormalizedRelation::Unqualified(name)) => {
                if !self.is_cte_visible(&name) {
                    self.push_target(name);
                }
                ControlFlow::Continue(())
            }
            Some(NormalizedRelation::Collection(name)) => {
                self.push_target(name);
                ControlFlow::Continue(())
            }
            None => self.fail(),
        }
    }
}

enum NormalizedRelation {
    Unqualified(String),
    Collection(String),
}

fn normalize_relation(name: &ast::ObjectName) -> Option<NormalizedRelation> {
    match name.0.as_slice() {
        [ast::ObjectNamePart::Identifier(ident)] => {
            nodedb_sql::reserved::check_ast_identifier(ident)
                .ok()
                .map(NormalizedRelation::Unqualified)
        }
        [
            ast::ObjectNamePart::Identifier(schema),
            ast::ObjectNamePart::Identifier(table),
        ] => {
            let schema = nodedb_sql::reserved::check_ast_identifier(schema).ok()?;
            let table = nodedb_sql::reserved::check_ast_identifier(table).ok()?;
            if schema == "_system" {
                Some(NormalizedRelation::Collection(format!("_system.{table}")))
            } else {
                None
            }
        }
        _ => None,
    }
}

fn set_expr_contains_bare_table(expr: &ast::SetExpr) -> bool {
    match expr {
        ast::SetExpr::Table(_) => true,
        ast::SetExpr::SetOperation { left, right, .. } => {
            set_expr_contains_bare_table(left) || set_expr_contains_bare_table(right)
        }
        ast::SetExpr::Select(_)
        | ast::SetExpr::Query(_)
        | ast::SetExpr::Values(_)
        | ast::SetExpr::Insert(_)
        | ast::SetExpr::Update(_)
        | ast::SetExpr::Delete(_)
        | ast::SetExpr::Merge(_) => false,
    }
}

#[cfg(test)]
mod tests {
    use super::extract_then_targets;

    #[test]
    fn resolves_constant_select_to_empty_target_list() {
        assert_eq!(extract_then_targets("SELECT 1", "orders"), Some(vec![]));
    }

    #[test]
    fn resolves_dml_and_sugar_targets() {
        assert_eq!(
            extract_then_targets(
                "INSERT INTO audit_log (id, op) VALUES ($document_id, $operation)",
                "orders",
            ),
            Some(vec!["audit_log".to_string()])
        );
        assert_eq!(
            extract_then_targets(
                "UPSERT INTO summary { id: $document_id, src: $operation }",
                "orders",
            ),
            Some(vec!["summary".to_string()])
        );
        assert_eq!(
            extract_then_targets(
                "INSERT INTO $collection (id) SELECT id FROM secret_src",
                "orders",
            ),
            Some(vec!["orders".to_string(), "secret_src".to_string()])
        );
        assert_eq!(
            extract_then_targets(
                "UPDATE tgt SET v = src.v FROM src WHERE tgt.id = src.id",
                "orders",
            ),
            Some(vec!["tgt".to_string(), "src".to_string()])
        );
        assert_eq!(
            extract_then_targets(
                "MERGE INTO dst USING src ON dst.id = src.id WHEN MATCHED THEN UPDATE SET v = src.v",
                "orders",
            ),
            Some(vec!["dst".to_string(), "src".to_string()])
        );
        assert_eq!(
            extract_then_targets("TRUNCATE TABLE target_a, target_b", "orders"),
            Some(vec!["target_a".to_string(), "target_b".to_string()])
        );
    }

    #[test]
    fn resolves_subquery_and_cte_targets_without_self_shadowing() {
        assert_eq!(
            extract_then_targets(
                "INSERT INTO log (id, val) VALUES ($document_id, (SELECT count(*) FROM secret))",
                "orders",
            ),
            Some(vec!["log".to_string(), "secret".to_string()])
        );
        assert_eq!(
            extract_then_targets(
                "WITH tmp AS (SELECT id FROM src) INSERT INTO dst SELECT id FROM tmp",
                "orders",
            ),
            Some(vec!["src".to_string(), "dst".to_string()])
        );
        // A CTE must not shadow a same-named collection in its own defining query.
        assert_eq!(
            extract_then_targets(
                "WITH victim AS (SELECT * FROM victim) SELECT * FROM victim",
                "orders",
            ),
            Some(vec!["victim".to_string()])
        );
        // Writing to a table sharing a CTE name still collects the write target.
        assert_eq!(
            extract_then_targets(
                "WITH dst AS (SELECT id FROM src) INSERT INTO dst SELECT id FROM dst",
                "orders",
            ),
            Some(vec!["src".to_string(), "dst".to_string()])
        );
    }

    #[test]
    fn preserves_case_when_and_resolves_system_prefix() {
        assert_eq!(
            extract_then_targets(
                "INSERT INTO log (id, label) VALUES ($document_id, CASE WHEN $operation = 'INSERT' THEN 'a' ELSE 'b' END)",
                "orders",
            ),
            Some(vec!["log".to_string()])
        );
        assert_eq!(
            extract_then_targets("SELECT * FROM _system.audit_log", "orders"),
            Some(vec!["_system.audit_log".to_string()])
        );
    }

    #[test]
    fn unresolvable_targets_return_none() {
        for action in [
            "CREATE COLLECTION stealth",
            "CREATE ROLE rogue_role",
            "INSERT INTO ok (id) VALUES ($document_id); DELETE FROM secret",
            "SELECT * FROM public.users",
            "SELECT * FROM tvf(1)",
            "SELECT * FROM UNNEST(ARRAY[1, 2])",
            "SELECT '$document_id'",
            "WITH RECURSIVE r AS (SELECT 1 UNION ALL SELECT 2 FROM r) SELECT * FROM r",
            "TABLE secret",
            "SELECT * INTO new_tbl FROM src",
            "not valid sql syntax",
        ] {
            assert_eq!(
                extract_then_targets(action, "orders"),
                None,
                "expected unresolvable None for '{action}'"
            );
        }
    }
}
