// SPDX-License-Identifier: BUSL-1.1

//! Definition-time and refresh-time redaction refusals for derived objects
//! (`CONTINUOUS AGGREGATE`, periodic `MATERIALIZED VIEW`, `MATERIALIZED_SUM`,
//! and `VALIDATE TYPEGUARD`).
//!
//! Each of these features materializes, groups, aggregates, sums, or inspects
//! stored column values outside the SELECT result-path masker. When any role
//! carries a redaction rule on a source column (or view source collection),
//! computing or copying those values would expose or persist protected data in
//! the clear, so the operation is refused role-agnostically with `42501`.

use std::collections::{HashMap, HashSet};
use std::ops::ControlFlow;

use nodedb_query::expr::SqlExpr;
use nodedb_sql::parser::normalize::{normalize_ident, table_name_from_factor};
use nodedb_sql::parser::preprocess::preprocess;
use nodedb_sql::parser::statement::parse_sql;
use nodedb_types::timeseries::{AggFunction, AggregateExpr};
use nodedb_types::{DatabaseId, QualifiedCollection};
use sqlparser::ast::{Query, SetExpr, Statement, TableFactor, Visit, Visitor};

use crate::control::security::redaction::RedactionStore;

use super::aggregate::collect_columns;
use super::lookup::redaction_refusal;

/// Refuse creating a continuous aggregate whose `group_by` columns or
/// non-`COUNT` aggregate source columns carry any redaction rule on
/// `source_collection` (database-qualified).
pub fn refuse_redacted_aggregate_columns(
    store: &RedactionStore,
    tenant_id: u64,
    source_collection: &str,
    group_by: &[String],
    aggregates: &[AggregateExpr],
) -> crate::Result<()> {
    for column in group_by {
        if field_is_redacted_any_role(store, tenant_id, source_collection, column) {
            return Err(redaction_refusal(
                tenant_id,
                format!(
                    "column '{column}' on '{source_collection}' is redacted: grouping by it in \
                     a continuous aggregate is not permitted — bucket keys persist cleartext \
                     values"
                ),
            ));
        }
    }

    for aggregate in aggregates {
        if matches!(aggregate.function, AggFunction::Count) {
            continue;
        }
        let column = aggregate.source_column.as_str();
        if column.is_empty() || column == "*" {
            continue;
        }
        if field_is_redacted_any_role(store, tenant_id, source_collection, column) {
            return Err(redaction_refusal(
                tenant_id,
                format!(
                    "column '{column}' on '{source_collection}' is redacted: aggregating it with \
                     {} in a continuous aggregate is not permitted — bucket state persists \
                     derived cleartext values",
                    aggregate.function.as_str()
                ),
            ));
        }
    }

    Ok(())
}

/// Refuse creating or refreshing a periodic materialized view whose declared
/// `ON` source or SQL `query_sql` reads any collection carrying a redaction rule
/// for any role in `tenant_id` / `database_id`.
pub fn refuse_redacted_view_sources(
    store: &RedactionStore,
    tenant_id: u64,
    database_id: DatabaseId,
    declared_source: &str,
    query_sql: &str,
) -> crate::Result<()> {
    let qualified_declared = qualify_collection(database_id, declared_source);
    if !qualified_declared.is_empty()
        && store.has_any_rule_for_collection_any_role(tenant_id, &qualified_declared)
    {
        return Err(view_refusal(tenant_id, &qualified_declared));
    }

    if !tenant_has_redaction_rules(store, tenant_id) {
        return Ok(());
    }

    let sources = collect_query_sources(query_sql).map_err(|detail| {
        redaction_refusal(
            tenant_id,
            format!(
                "cannot verify materialized view query sources against active redaction policies: \
                 {detail}"
            ),
        )
    })?;

    for source in sources {
        let qualified = qualify_collection(database_id, &source);
        if !qualified.is_empty()
            && store.has_any_rule_for_collection_any_role(tenant_id, &qualified)
        {
            return Err(view_refusal(tenant_id, &qualified));
        }
    }

    Ok(())
}

/// Refuse adding a `MATERIALIZED_SUM` binding whose `join_column` or any
/// column referenced in `value_expr` carries a redaction rule for any role on
/// `source_collection` (database-qualified).
pub fn refuse_redacted_materialized_sum(
    store: &RedactionStore,
    tenant_id: u64,
    source_collection: &str,
    join_column: &str,
    value_expr: &SqlExpr,
) -> crate::Result<()> {
    if field_is_redacted_any_role(store, tenant_id, source_collection, join_column) {
        return Err(redaction_refusal(
            tenant_id,
            format!(
                "column '{join_column}' on '{source_collection}' is redacted: using it as a \
                 MATERIALIZED_SUM join column is not permitted"
            ),
        ));
    }

    let mut columns = Vec::new();
    collect_columns(value_expr, &mut columns);
    for column in columns {
        if field_is_redacted_any_role(store, tenant_id, source_collection, column) {
            return Err(redaction_refusal(
                tenant_id,
                format!(
                    "column '{column}' on '{source_collection}' is redacted: computing a \
                     MATERIALIZED_SUM over it is not permitted — target totals persist derived \
                     cleartext values"
                ),
            ));
        }
    }

    Ok(())
}

fn field_is_redacted_any_role(
    store: &RedactionStore,
    tenant_id: u64,
    collection: &str,
    field: &str,
) -> bool {
    if store.has_rule_for_field_any_role(tenant_id, Some(collection), field) {
        return true;
    }
    field.rsplit_once('.').is_some_and(|(_, column)| {
        store.has_rule_for_field_any_role(tenant_id, Some(collection), column)
    })
}

fn tenant_has_redaction_rules(store: &RedactionStore, tenant_id: u64) -> bool {
    store
        .policies_for_tenant(tenant_id)
        .iter()
        .any(|policy| !policy.rules.is_empty())
}

fn qualify_collection(database_id: DatabaseId, collection: &str) -> String {
    if collection.is_empty() {
        return String::new();
    }
    QualifiedCollection::from_request(database_id, collection)
        .map(|qualified| qualified.as_str().to_string())
        .unwrap_or_else(|_| {
            QualifiedCollection::new(database_id, collection)
                .as_str()
                .to_string()
        })
}

fn view_refusal(tenant_id: u64, collection: &str) -> crate::Error {
    redaction_refusal(
        tenant_id,
        format!(
            "collection '{collection}' carries a redaction policy: materialized views cannot copy \
             or summarize rows from a redacted collection into target storage"
        ),
    )
}

fn collect_query_sources(query_sql: &str) -> Result<Vec<String>, String> {
    let preprocessed = preprocess(query_sql).map_err(|e| e.to_string())?;
    let effective_sql = preprocessed.as_ref().map_or(query_sql, |p| p.sql.as_str());
    let statements = parse_sql(effective_sql).map_err(|e| e.to_string())?;

    let mut collector = QuerySourceCollector::default();
    for statement in &statements {
        let Statement::Query(query) = statement else {
            return Err("materialized view definition must be a SELECT query".to_string());
        };
        if let ControlFlow::Break(()) = query.visit(&mut collector) {
            return Err(collector
                .error
                .unwrap_or_else(|| "unsupported relation reference in query".to_string()));
        }
    }
    Ok(collector.tables)
}

#[derive(Default)]
struct QuerySourceCollector {
    frames: Vec<HashSet<String>>,
    /// Maps a non-recursive CTE `Query` pointer to `(parent_frame_depth, cte_name)`
    /// so `cte_name` enters scope only after its defining query finishes.
    post_add: HashMap<usize, (usize, String)>,
    tables: Vec<String>,
    error: Option<String>,
}

impl QuerySourceCollector {
    fn is_cte(&self, name: &str) -> bool {
        self.frames.last().is_some_and(|ctes| ctes.contains(name))
    }

    fn record_table(&mut self, name: String) {
        if !self.is_cte(&name) && !self.tables.contains(&name) {
            self.tables.push(name);
        }
    }

    fn collect_direct_table_cmds(&mut self, expr: &SetExpr) -> ControlFlow<()> {
        match expr {
            SetExpr::Table(table) => {
                if let Some(name) = &table.table_name {
                    let normalized = match table.schema_name.as_deref() {
                        None => name.to_lowercase(),
                        Some(schema) => match schema.to_ascii_lowercase().as_str() {
                            "pg_catalog" => name.to_lowercase(),
                            "_system" => format!("_system.{}", name.to_lowercase()),
                            "nodedb" => format!("nodedb.{}", name.to_lowercase()),
                            "information_schema" => {
                                format!("information_schema.{}", name.to_lowercase())
                            }
                            other => {
                                self.error = Some(format!(
                                    "unsupported schema-qualified table '{other}.{name}'"
                                ));
                                return ControlFlow::Break(());
                            }
                        },
                    };
                    self.record_table(normalized);
                }
                ControlFlow::Continue(())
            }
            SetExpr::SetOperation { left, right, .. } => {
                self.collect_direct_table_cmds(left)?;
                self.collect_direct_table_cmds(right)
            }
            SetExpr::Select(_)
            | SetExpr::Query(_)
            | SetExpr::Values(_)
            | SetExpr::Insert(_)
            | SetExpr::Update(_)
            | SetExpr::Delete(_)
            | SetExpr::Merge(_) => ControlFlow::Continue(()),
        }
    }
}

impl Visitor for QuerySourceCollector {
    type Break = ();

    fn pre_visit_query(&mut self, query: &Query) -> ControlFlow<Self::Break> {
        let inherited = self.frames.last().cloned().unwrap_or_default();
        let depth = self.frames.len();
        self.frames.push(inherited);
        if let Some(with) = &query.with {
            for cte in &with.cte_tables {
                let cte_ptr = std::ptr::from_ref(cte.query.as_ref()) as usize;
                let cte_name = normalize_ident(&cte.alias.name);
                self.post_add.insert(cte_ptr, (depth, cte_name));
            }
        }
        ControlFlow::Continue(())
    }

    fn post_visit_query(&mut self, query: &Query) -> ControlFlow<Self::Break> {
        let res = self.collect_direct_table_cmds(&query.body);
        self.frames.pop();
        let query_ptr = std::ptr::from_ref(query) as usize;
        if let Some((parent_depth, cte_name)) = self.post_add.remove(&query_ptr)
            && let Some(frame) = self.frames.get_mut(parent_depth)
        {
            frame.insert(cte_name);
        }
        res
    }

    fn pre_visit_table_factor(&mut self, factor: &TableFactor) -> ControlFlow<Self::Break> {
        match table_name_from_factor(factor) {
            Ok(Some((table, _))) => {
                self.record_table(table);
                ControlFlow::Continue(())
            }
            Ok(None) => ControlFlow::Continue(()),
            Err(error) => {
                self.error = Some(error.to_string());
                ControlFlow::Break(())
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use crate::bridge::expr_eval::SqlExpr;
    use crate::control::security::redaction::{RedactionMode, RedactionPolicy, RedactionRule};

    use super::*;

    const TENANT: u64 = 1;

    fn store_with_rule(collection: &str, role: &str, field: &str) -> RedactionStore {
        let store = RedactionStore::new();
        store.create_policy(RedactionPolicy {
            name: format!("{collection}_{role}_{field}"),
            tenant_id: TENANT,
            collection: collection.into(),
            display_collection: collection.into(),
            for_role: role.into(),
            rules: vec![RedactionRule {
                field: field.into(),
                mode: RedactionMode::Mask("***".into()),
            }],
        });
        store
    }

    fn agg(function: AggFunction, source_column: &str) -> AggregateExpr {
        AggregateExpr {
            function,
            source_column: source_column.to_string(),
            output_column: "out".to_string(),
        }
    }

    fn assert_refused(result: crate::Result<()>) {
        match result {
            Err(crate::Error::RejectedAuthz { .. }) => {}
            other => panic!("expected RejectedAuthz, got {other:?}"),
        }
    }

    #[test]
    fn cagg_refuses_redacted_group_by_and_non_count_aggregates() {
        let store = store_with_rule("2/metrics", "analyst", "secret_val");
        assert_refused(refuse_redacted_aggregate_columns(
            &store,
            TENANT,
            "2/metrics",
            &["secret_val".to_string()],
            &[agg(AggFunction::Count, "*")],
        ));
        assert_refused(refuse_redacted_aggregate_columns(
            &store,
            TENANT,
            "2/metrics",
            &["region".to_string()],
            &[agg(AggFunction::Sum, "secret_val")],
        ));
        assert_refused(refuse_redacted_aggregate_columns(
            &store,
            TENANT,
            "2/metrics",
            &["region".to_string()],
            &[agg(AggFunction::Percentile(0.95), "secret_val")],
        ));
    }

    #[test]
    fn cagg_allows_count_over_redacted_collection() {
        let store = store_with_rule("2/metrics", "analyst", "secret_val");
        assert!(
            refuse_redacted_aggregate_columns(
                &store,
                TENANT,
                "2/metrics",
                &["region".to_string()],
                &[agg(AggFunction::Count, "*"), agg(AggFunction::Sum, "cpu")],
            )
            .is_ok()
        );
    }

    #[test]
    fn view_refuses_direct_join_subquery_and_cte_redacted_sources() {
        let store = store_with_rule("2/secret_users", "support", "ssn");
        let db = DatabaseId::new(2);

        assert_refused(refuse_redacted_view_sources(
            &store,
            TENANT,
            db,
            "secret_users",
            "SELECT id FROM secret_users",
        ));
        assert_refused(refuse_redacted_view_sources(
            &store,
            TENANT,
            db,
            "public_orders",
            "SELECT o.id FROM public_orders o JOIN secret_users u ON o.uid = u.id",
        ));
        assert_refused(refuse_redacted_view_sources(
            &store,
            TENANT,
            db,
            "public_orders",
            "SELECT id FROM public_orders WHERE EXISTS (SELECT 1 FROM secret_users)",
        ));
        assert_refused(refuse_redacted_view_sources(
            &store,
            TENANT,
            db,
            "public_orders",
            "WITH hidden AS (SELECT id FROM secret_users) SELECT * FROM hidden",
        ));
        // Shadowing the redacted collection name with a non-recursive CTE that reads itself
        // must still refuse the inner real table read.
        assert_refused(refuse_redacted_view_sources(
            &store,
            TENANT,
            db,
            "public_orders",
            "WITH secret_users AS (SELECT id FROM secret_users) SELECT * FROM secret_users",
        ));
    }

    #[test]
    fn view_allows_unredacted_sources_and_non_recursive_safe_cte_shadow() {
        let store = store_with_rule("secret_users", "support", "ssn");
        let db = DatabaseId::DEFAULT;

        assert!(
            refuse_redacted_view_sources(
                &store,
                TENANT,
                db,
                "public_orders",
                "WITH secret_users AS (SELECT id FROM public_orders) SELECT * FROM secret_users",
            )
            .is_ok()
        );
    }

    #[test]
    fn materialized_sum_refuses_redacted_join_or_value_column() {
        let store = store_with_rule("2/ledger", "auditor", "secret_amt");
        assert_refused(refuse_redacted_materialized_sum(
            &store,
            TENANT,
            "2/ledger",
            "account_id",
            &SqlExpr::Column("secret_amt".to_string()),
        ));
        assert_refused(refuse_redacted_materialized_sum(
            &store,
            TENANT,
            "2/ledger",
            "secret_amt",
            &SqlExpr::Column("amount".to_string()),
        ));
        assert!(
            refuse_redacted_materialized_sum(
                &store,
                TENANT,
                "2/ledger",
                "account_id",
                &SqlExpr::Column("amount".to_string()),
            )
            .is_ok()
        );
    }
}
