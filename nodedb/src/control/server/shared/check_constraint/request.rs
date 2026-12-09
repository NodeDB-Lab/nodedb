// SPDX-License-Identifier: BUSL-1.1

//! CHECK and enum-label enforcement over every statement of one request.
//!
//! Admission runs this for every transport that plans through it. The request
//! text splits into statements, and each statement is checked alone on its
//! preprocessed text, so an UPSERT and an object-literal INSERT reach the
//! check in their INSERT form.
//!
//! An UPDATE by primary key of a collection an earlier statement of the
//! request writes is not checked here. The stored row is not the row the
//! earlier statement leaves. The transaction route checks its NEW row
//! instead, against the row the transaction holds.

use std::borrow::Cow;

use nodedb_sql::parser::normalize::{normalize_object_name_checked, table_name_from_factor};
use nodedb_sql::parser::preprocess::lex::{first_sql_word, second_sql_word};
use nodedb_sql::parser::statement::parse_sql;
use nodedb_sql::planner::ast_helpers::find_foreign_qualifier;
use nodedb_sql::planner::dml_helpers::extract_point_keys;
use nodedb_sql::types::{CollectionInfo, ColumnInfo, EngineType};
use nodedb_types::{DatabaseId, PrimaryEngine, strip_prefix_ascii_case_insensitive};
use sqlparser::ast;

use crate::control::crs_context::crs_context_for;
use crate::control::planner::catalog_adapter::convert_collection_type;
use crate::control::security::audit::ArcAuditEmitter;
use crate::control::security::auth_context::AuthContext;
use crate::control::security::identity::{AuthenticatedIdentity, Permission};
use crate::control::server::shared::authorization::authorize_collection;
use crate::control::server::shared::ddl::result::DdlError;
use crate::control::server::shared::sql_split::split_sql_statements;
use crate::control::state::SharedState;
use crate::control::target_identity::{TargetPk, resolve_target_pk};
use crate::types::{TenantId, TxnId};

use super::statement::{
    enforce_statement_checks, enforce_statement_enum_labels, extract_collection_from_sql,
};

/// The request-wide inputs of [`enforce_request_checks`].
pub struct RequestChecks<'a> {
    pub state: &'a SharedState,
    pub identity: &'a AuthenticatedIdentity,
    pub tenant_id: TenantId,
    pub database_id: DatabaseId,
    pub auth: &'a AuthContext,
    /// The open transaction an UPDATE's current row is read in. `None`
    /// outside a transaction block.
    pub txn_id: Option<TxnId>,
}

/// Enforce the CHECK constraints and enum labels of every statement in `sql`.
///
/// The first violation refuses the request. A statement that is neither an
/// INSERT, an UPSERT nor an UPDATE passes. The CHECK of an UPDATE by primary
/// key of a collection an earlier statement writes is left to the
/// transaction route.
pub async fn enforce_request_checks(checks: &RequestChecks<'_>, sql: &str) -> crate::Result<()> {
    // The collections the statements before the current one write.
    let mut written: Vec<String> = Vec::new();
    for statement in split_sql_statements(sql) {
        let text = preprocessed(&statement);
        let parsed = parse_single_statement(&text);
        let target = written_collection(parsed.as_ref(), &text);
        let route_checks = target
            .as_ref()
            .is_some_and(|collection| written.contains(collection))
            && checked_by_route(checks, parsed.as_ref())?;
        if !route_checks {
            enforce_statement_checks(
                checks.state,
                checks.identity,
                checks.tenant_id,
                checks.database_id,
                checks.auth,
                checks.txn_id,
                &text,
            )
            .await?;
        }
        enforce_statement_enum_labels(checks.state, checks.tenant_id, checks.database_id, &text)?;
        if let Some(collection) = target {
            written.push(collection);
        }
    }
    Ok(())
}

/// Parse `sql` into a single SQL AST statement when standard SQL (or preprocessed
/// NodeDB extensions) produces one statement.
fn parse_single_statement(sql: &str) -> Option<ast::Statement> {
    if let Ok(mut stmts) = parse_sql(sql)
        && stmts.len() == 1
    {
        return stmts.pop();
    }
    if let Ok(Some(rewritten)) = nodedb_sql::parser::preprocess::preprocess(sql)
        && let Ok(mut stmts) = parse_sql(&rewritten.sql)
        && stmts.len() == 1
    {
        return stmts.pop();
    }
    None
}

/// The collection an INSERT, UPDATE, DELETE, MERGE or TRUNCATE in `sql`
/// writes. `None` for any other statement.
fn written_collection(parsed: Option<&ast::Statement>, sql: &str) -> Option<String> {
    if let Some(stmt) = parsed {
        let unwrapped = match stmt {
            ast::Statement::Query(query) => match query.body.as_ref() {
                ast::SetExpr::Insert(inner)
                | ast::SetExpr::Update(inner)
                | ast::SetExpr::Delete(inner)
                | ast::SetExpr::Merge(inner) => inner,
                _ => return None,
            },
            other => other,
        };
        match unwrapped {
            ast::Statement::Insert(insert) => {
                if let ast::TableObject::TableName(name) = &insert.table {
                    return normalize_object_name_checked(name).ok();
                }
                return None;
            }
            ast::Statement::Update(update) => {
                return table_name_from_factor(&update.table.relation)
                    .ok()
                    .flatten()
                    .map(|(name, _)| name);
            }
            ast::Statement::Delete(delete) => {
                let tables = match &delete.from {
                    ast::FromTable::WithFromKeyword(tables)
                    | ast::FromTable::WithoutKeyword(tables) => tables,
                };
                return tables
                    .first()
                    .and_then(|table| table_name_from_factor(&table.relation).ok().flatten())
                    .map(|(name, _)| name);
            }
            ast::Statement::Merge(merge) => {
                return table_name_from_factor(&merge.table)
                    .ok()
                    .flatten()
                    .map(|(name, _)| name);
            }
            ast::Statement::Truncate(truncate) => {
                return truncate
                    .table_names
                    .first()
                    .and_then(|target| normalize_object_name_checked(&target.name).ok());
            }
            _ => return None,
        }
    }
    if let Some((collection, _)) = extract_collection_from_sql(sql) {
        return Some(collection);
    }
    let after = strip_prefix_ascii_case_insensitive(sql, "DELETE FROM ")?.trim_start();
    let end = after
        .find(|c: char| c.is_whitespace() || c == ';')
        .unwrap_or(after.len());
    Some(after[..end].to_lowercase())
}

/// Whether the transaction route checks the UPDATE in `parsed` against the row
/// the transaction holds: its collection has CHECK constraints, lowers its
/// UPDATE to a `DocumentOp::PointUpdate`, and its only filter is its primary
/// key equal to one literal. Any other UPDATE keeps the admission check.
fn checked_by_route(
    checks: &RequestChecks<'_>,
    parsed: Option<&ast::Statement>,
) -> crate::Result<bool> {
    let update = match parsed {
        Some(ast::Statement::Update(update)) => update,
        Some(ast::Statement::Query(query)) => match query.body.as_ref() {
            ast::SetExpr::Update(ast::Statement::Update(update)) => update,
            _ => return Ok(false),
        },
        _ => return Ok(false),
    };
    if update.from.is_some() || update.limit.is_some() || !update.table.joins.is_empty() {
        return Ok(false);
    }
    let Ok(Some((collection, _))) = table_name_from_factor(&update.table.relation) else {
        return Ok(false);
    };

    // Authorize before reading catalog state so unauthorized SQL cannot probe
    // collection existence or CHECK constraints.
    let audit = ArcAuditEmitter(std::sync::Arc::clone(&checks.state.audit));
    authorize_collection(
        checks.identity,
        checks.database_id,
        &collection,
        Permission::Write,
        &checks.state.permissions,
        &checks.state.roles,
        &audit,
    )
    .map_err(|error| crate::Error::from(DdlError::new("42501", error.resource().to_owned())))?;

    let catalog = checks.state.credentials.catalog();
    let Some(stored) =
        catalog.get_collection(checks.database_id, checks.tenant_id.as_u64(), &collection)?
    else {
        return Ok(false);
    };
    if !stored.check_constraints.iter().any(|c| c.has_subquery)
        || stored.crdt
        || stored.has_implicit_edges
        || (stored.primary == PrimaryEngine::Vector && stored.vector_primary.is_some())
    {
        return Ok(false);
    }
    let Ok(TargetPk::Field { name, .. }) = resolve_target_pk(&stored, "UPDATE") else {
        return Ok(false);
    };
    let (_, columns, _) = convert_collection_type(&stored);
    let crs = crs_context_for(checks.state);
    Ok(update_targets_single_key(update, &name, &columns, &crs))
}

/// Whether `sql` is a single-table `UPDATE` (without `FROM`, `LIMIT`, or
/// joins) whose `WHERE` clause filters exclusively on one primary-key literal
/// of `column`.
#[cfg(test)]
fn filters_one_key(sql: &str, column: &str) -> bool {
    let Some(ast::Statement::Update(update)) = parse_single_statement(sql) else {
        return false;
    };
    let crs = nodedb_crs::CrsContext::builtin_only();
    update_targets_single_key(&update, column, &[], &crs)
}

/// Whether `update` is a single-table `UPDATE` (without `FROM`, `LIMIT`, or
/// joins) whose `WHERE` clause filters exclusively on one constant key of
/// `column` and carries no foreign table qualifiers.
fn update_targets_single_key(
    update: &ast::Update,
    column: &str,
    columns: &[ColumnInfo],
    crs: &nodedb_crs::CrsContext<'_>,
) -> bool {
    if update.from.is_some() || update.limit.is_some() || !update.table.joins.is_empty() {
        return false;
    }
    let Ok(Some((table_name, alias))) = table_name_from_factor(&update.table.relation) else {
        return false;
    };
    let where_ref = alias.as_deref().unwrap_or(table_name.as_str());
    let Some(selection) = update.selection.as_ref() else {
        return false;
    };
    if find_foreign_qualifier(selection, &[where_ref]).is_some() {
        return false;
    }
    let info = CollectionInfo {
        name: table_name,
        engine: EngineType::DocumentSchemaless,
        columns: columns.to_vec(),
        primary_key: Some(column.to_string()),
        has_auto_tier: false,
        indexes: Vec::new(),
        bitemporal: false,
        primary: PrimaryEngine::Document,
        vector_primary: None,
        partition_strategy: nodedb_types::PartitionStrategy::CollectionHomed,
        open_schema: true,
        text_indexes: None,
        vector_indexes: None,
    };
    extract_point_keys(Some(selection), &info, crs).len() == 1
}

/// `statement` in the form the planner parses. An UPSERT reads as an INSERT,
/// and an object literal as a column list.
///
/// Only an INSERT, or an UPSERT that opens with `UPSERT INTO`, is rewritten.
/// Another statement, and a text the rewrite refuses, is checked as written.
/// The planner refuses such text itself.
fn preprocessed(statement: &str) -> Cow<'_, str> {
    let head = first_sql_word(statement).unwrap_or_default();
    let is_upsert_into = head.eq_ignore_ascii_case("UPSERT")
        && second_sql_word(statement).is_some_and(|word| word.eq_ignore_ascii_case("INTO"));
    let rewritable = head.eq_ignore_ascii_case("INSERT") || is_upsert_into;
    if !rewritable {
        return Cow::Borrowed(statement);
    }
    match nodedb_sql::parser::preprocess::preprocess(statement) {
        Ok(Some(rewritten)) => Cow::Owned(rewritten.sql),
        Ok(None) | Err(_) => Cow::Borrowed(statement),
    }
}

#[cfg(test)]
mod tests {
    use super::filters_one_key;

    #[test]
    fn filters_one_key_matches_point_literal_shapes() {
        for sql in [
            "UPDATE t SET lo = 5 WHERE id = 'x1'",
            "UPDATE t SET lo = 5 WHERE id = 'x1';",
            "UPDATE t SET lo = 5 WHERE 'x1' = id",
            "UPDATE t SET lo = 5 WHERE id = -42",
            "UPDATE t SET lo = 5 WHERE id IN ('x1')",
            "UPDATE t SET lo = 5 WHERE id = 'it''s; -- /* */'",
            "UPDATE t SET lo = 5 WHERE \"id\" = 'x1'",
            "UPDATE t SET lo = 5 WHERE ID = 'x1'",
            "UPDATE t SET lo = 5 WHERE t.id = 'x1'",
            "UPDATE t AS r SET lo = 5 WHERE r.id = 'x1'",
            "UPDATE t r SET lo = 5 WHERE r.id = 'x1'",
            "UPDATE t SET lo = 5 WHERE id = 'x1' RETURNING lo",
            "UPDATE t SET lo = 5 WHERE (id = 'x1')",
            "/* lead */ UPDATE t SET note = 'héllo 😀' WHERE /* mid */ id = 'x1'",
            "UPDATE t SET note = ' WHERE id = ''fake''' WHERE id = 'x1'",
            "UPDATE t SET lo = 5\nWHERE\tid = 'x1'",
        ] {
            assert!(filters_one_key(sql, "id"), "expected match for: {sql}");
        }
    }

    #[test]
    fn filters_one_key_handles_unicode_and_quoted_identifiers() {
        assert!(filters_one_key(
            "UPDATE \"MyTable\" AS \"M\" SET lo = 5 WHERE \"M\".\"é\" = 'café'",
            "é"
        ));
        assert!(!filters_one_key(
            "UPDATE t SET lo = 5 WHERE \"ID\" = 'x1'",
            "id"
        ));
    }

    #[test]
    fn filters_one_key_rejects_non_point_and_foreign_filters() {
        for sql in [
            "UPDATE t SET lo = 5",
            "UPDATE t SET note = ' WHERE id = ''fake'''",
            "UPDATE t SET lo = 5 WHERE id = 'x1' AND hi > 0",
            "UPDATE t SET lo = 5 WHERE id = 'x1' OR id = 'x2'",
            "UPDATE t SET lo = 5 WHERE id IN ('x1', 'x2')",
            "UPDATE t SET lo = 5 WHERE NOT (id = 'x1')",
            "UPDATE t SET lo = 5 WHERE id = NULL",
            "UPDATE t SET lo = 5 WHERE id = other_col",
            "UPDATE t SET lo = 5 WHERE id = $1",
            "UPDATE t SET lo = 5 WHERE id = (SELECT 'x1')",
            "UPDATE t SET lo = 5 WHERE userid = 'x1'",
            "UPDATE t SET lo = 5 WHERE other.id = 'x1'",
            "UPDATE t AS r SET lo = 5 WHERE t.id = 'x1'",
            "UPDATE t SET lo = 5 FROM other WHERE id = 'x1'",
            "UPDATE t SET lo = 5 WHERE id = 'x1' LIMIT 1",
            "SELECT * FROM t WHERE id = 'x1'",
        ] {
            assert!(!filters_one_key(sql, "id"), "expected reject for: {sql}");
        }
    }
}
