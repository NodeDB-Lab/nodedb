// SPDX-License-Identifier: BUSL-1.1

use std::collections::HashMap;

use nodedb_sql::parser::preprocess::lex::{first_sql_word, keyword_position_outside_literals};

use crate::control::security::identity::AuthenticatedIdentity;
use crate::control::server::shared::ddl::result::DdlError;
use crate::control::server::shared::ddl::sql_parse::{
    parse_sql_value_with_session, resolve_name_token, split_value_tuples, split_values,
};
use crate::control::state::SharedState;
use crate::types::DatabaseId;

use super::types::{ParsedInsert, ParsedRow, ddl_err};
use super::values_columns::{extract_column_list, missing_values_detail};

const RETURNING_KEYWORD: &str = "RETURNING";

/// Parse an INSERT/UPSERT SQL statement into structured fields.
///
/// `keyword` is the SQL prefix to match (e.g., "INSERT INTO " or "UPSERT INTO ").
/// Returns `None` if the collection has a typed schema (let the SQL path handle it).
///
/// A trailing `RETURNING` list is split off the text up front and carried on
/// [`ParsedInsert::returning_clause`] for the caller to re-attach. Every form
/// below REBUILDS the statement from the parsed fields, so a clause left in the
/// text is discarded by that rebuild — and the object-literal rewriter refuses
/// input it cannot account for, so leaving it there would refuse a clause the
/// pipeline can in fact carry.
#[cfg(test)]
pub(in crate::control::server::shared::ddl::neutral::collection) fn parse_write_statement(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    database_id: DatabaseId,
    sql: &str,
    keyword: &str,
) -> Option<Result<ParsedInsert, DdlError>> {
    parse_write_statement_with_encoding(state, identity, database_id, sql, keyword, "UTF8")
}

/// Like [`parse_write_statement`], resolving session scalar functions
/// (`current_user`, `current_database()`, `pg_client_encoding()`, etc.) against
/// the caller identity, target database, and active `client_encoding`.
pub(in crate::control::server::shared::ddl::neutral::collection) fn parse_write_statement_with_encoding(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    database_id: DatabaseId,
    sql: &str,
    keyword: &str,
    client_encoding: &str,
) -> Option<Result<ParsedInsert, DdlError>> {
    let verb = keyword.split_whitespace().next()?;
    let (sql, returning_clause) = split_returning(sql.trim_end());
    let after_into = after_verb_into(sql, verb)?;
    let (coll_name_str, after_coll_name) = split_collection_token(after_into)?;
    let coll_name = resolve_name_token(coll_name_str);

    // Check if collection is schemaless. Let the SQL path handle typed INSERT
    // with VALUES syntax, but always handle here for pre-write concerns:
    // - UPSERT (triggers + nodedb-sql handles the routing)
    // - { } and [{ }] object literal syntax (triggers + nodedb-sql handles routing)
    let tenant_id = identity.tenant_id;
    let is_upsert = keyword.starts_with("UPSERT");
    let is_object_literal = after_coll_name.starts_with('{') || after_coll_name.starts_with('[');
    let mut coll_type: Option<nodedb_types::CollectionType> = None;
    let mut defaulted_cols: Vec<String> = Vec::new();
    let catalog = state.credentials.catalog();
    let found = match catalog.get_collection(database_id, tenant_id.as_u64(), &coll_name) {
        Ok(found) => found,
        Err(e) => {
            return Some(Err(DdlError::from_error_in_context(
                "read collection metadata",
                &e,
            )));
        }
    };
    if let Some(coll) = found {
        // Skip non-schemaless collections for standard VALUES INSERT (let SQL path handle).
        // But always handle here for: UPSERT, { } / [{ }] object literal (any collection type).
        if !is_upsert && !is_object_literal && !coll.collection_type.is_schemaless() {
            return None;
        }
        defaulted_cols = collect_defaulted_columns(&coll);
        coll_type = Some(coll.collection_type.clone());
    }

    let current_database = catalog
        .get_database_name_by_id(database_id)
        .ok()
        .flatten()
        .unwrap_or_else(|| "default".to_owned());
    let session = nodedb_sql::SessionEvalContext::default()
        .with_current_user(&identity.username)
        .with_session_user(&identity.username)
        .with_current_database(current_database)
        .with_client_encoding(client_encoding);

    let crs = crate::control::crs_context::crs_context_for(state);

    // Parse { } and [{ }] object literals directly without filling missing keys
    // with NULL so heterogeneous rows keep omitted DEFAULTs and UPSERTs preserve
    // unmentioned stored fields.
    if is_object_literal {
        return with_returning(
            parse_object_literal_form(
                after_coll_name,
                &coll_name,
                coll_type,
                &crs,
                &session,
                tenant_id,
            ),
            returning_clause,
        );
    }

    with_returning(
        parse_values_body_with_session(
            after_coll_name,
            keyword,
            &coll_name,
            coll_type,
            &defaulted_cols,
            &crs,
            &session,
            tenant_id,
        ),
        returning_clause,
    )
}

fn collect_defaulted_columns(
    coll: &crate::control::security::catalog::StoredCollection,
) -> Vec<String> {
    use nodedb_types::{CollectionType, DocumentMode};
    let mut cols = Vec::new();
    match &coll.collection_type {
        CollectionType::Document(DocumentMode::Strict(schema)) => {
            for col in &schema.columns {
                if col.default.is_some() {
                    cols.push(col.name.clone());
                }
            }
        }
        CollectionType::KeyValue(config) => {
            for col in &config.schema.columns {
                if col.default.is_some() {
                    cols.push(col.name.clone());
                }
            }
        }
        CollectionType::Document(DocumentMode::Schemaless) | CollectionType::Columnar(_) => {
            for (name, type_str) in &coll.fields {
                let (_, _, _, default_expr) =
                    nodedb_sql::ddl_ast::collection_type::parse_column_type_str_full(type_str);
                if default_expr.is_some() {
                    cols.push(name.clone());
                }
            }
        }
    }
    for def in &coll.field_defs {
        if (!def.default_expr.is_empty() || def.sequence_name.is_some())
            && !cols.iter().any(|c| c.eq_ignore_ascii_case(&def.name))
        {
            cols.push(def.name.clone());
        }
    }
    cols
}

/// Return the slice after `<verb> INTO <ws>`, skipping leading comments.
fn after_verb_into<'a>(sql: &'a str, verb: &str) -> Option<&'a str> {
    let first = first_sql_word(sql)?;
    if !first.eq_ignore_ascii_case(verb) {
        return None;
    }
    let verb_end = first.as_ptr() as usize - sql.as_ptr() as usize + first.len();
    let rest = sql.get(verb_end..)?;
    let rest = rest.strip_prefix(char::is_whitespace)?.trim_start();
    if !nodedb_types::starts_with_ascii_case_insensitive(rest, "INTO") {
        return None;
    }
    let rest = rest.get("INTO".len()..)?;
    rest.strip_prefix(char::is_whitespace).map(str::trim_start)
}

/// Split the collection token (quoted or bare) from the trimmed clause following it.
fn split_collection_token(after_into: &str) -> Option<(&str, &str)> {
    let bytes = after_into.as_bytes();
    let end = if bytes.first() == Some(&b'"') {
        let mut i = 1;
        while i < bytes.len() {
            if bytes[i] == b'"' {
                i += 1;
                if i < bytes.len() && bytes[i] == b'"' {
                    i += 1;
                } else {
                    break;
                }
            } else {
                i += 1;
            }
        }
        i
    } else {
        after_into
            .find(|c: char| c.is_ascii_whitespace() || matches!(c, '{' | '[' | '('))
            .unwrap_or(after_into.len())
    };
    if end == 0 {
        return None;
    }
    let head = after_into.get(..end)?;
    let tail = after_into.get(end..)?.trim_start();
    Some((head, tail))
}

/// Recursively evaluate an object-literal template value, evaluating
/// `Literal::Expr` through the same constant-expression path as `VALUES`.
fn eval_object_literal_value(
    lit: nodedb_sql::parser::object_literal::Literal,
    crs: &nodedb_crs::CrsContext<'_>,
    session: &nodedb_sql::SessionEvalContext,
    tenant_id: crate::types::TenantId,
) -> Result<nodedb_types::Value, DdlError> {
    use nodedb_sql::parser::object_literal::Literal;
    match lit {
        Literal::Value(v) => Ok(v),
        Literal::Param(n) => Literal::Param(n)
            .into_value()
            .map_err(|e| DdlError::from_sql_error(e, tenant_id)),
        Literal::Expr(raw) => {
            crate::control::server::shared::ddl::sql_parse::parse_constant_sql_value_with_session(
                &raw, crs, session,
            )
            .map_err(|e| DdlError::from_sql_error(e, tenant_id))
        }
        Literal::Array(items) => items
            .into_iter()
            .map(|item| eval_object_literal_value(item, crs, session, tenant_id))
            .collect::<Result<Vec<_>, _>>()
            .map(nodedb_types::Value::Array),
        Literal::Object(fields) => fields
            .into_iter()
            .map(|(k, v)| eval_object_literal_value(v, crs, session, tenant_id).map(|ev| (k, ev)))
            .collect::<Result<HashMap<_, _>, _>>()
            .map(nodedb_types::Value::Object),
    }
}

/// Parse `{ ... }` or `[{ ... }, ...]` strictly without padding omitted keys.
fn parse_object_literal_form(
    literal: &str,
    coll_name: &str,
    coll_type: Option<nodedb_types::CollectionType>,
    crs: &nodedb_crs::CrsContext<'_>,
    session: &nodedb_sql::SessionEvalContext,
    tenant_id: crate::types::TenantId,
) -> Option<Result<ParsedInsert, DdlError>> {
    let parsed = if literal.starts_with('[') {
        nodedb_sql::parser::object_literal::parse_object_template_array_complete(literal)?
    } else {
        nodedb_sql::parser::object_literal::parse_object_template_complete(literal)?
            .map(|fields| vec![fields])
    };
    let templates = match parsed {
        Ok(templates) => templates,
        Err(error) => return Some(Err(DdlError::from_sql_error(error, tenant_id))),
    };
    if templates.is_empty() || templates.iter().any(HashMap::is_empty) {
        return Some(Err(ddl_err(
            "42601",
            "failed to parse object literal in INSERT/UPSERT statement",
        )));
    }
    let mut rows = Vec::with_capacity(templates.len());
    for tpl in templates {
        let mut fields = HashMap::with_capacity(tpl.len());
        for (k, v) in tpl {
            match eval_object_literal_value(v, crs, session, tenant_id) {
                Ok(val) => {
                    fields.insert(k, val);
                }
                Err(e) => return Some(Err(e)),
            }
        }
        rows.push(ParsedRow {
            doc_id: extract_doc_id(&fields),
            fields,
        });
    }
    Some(Ok(ParsedInsert {
        coll_name: coll_name.to_string(),
        rows,
        // Stamped by `parse_write_statement`, which owns the split.
        returning_clause: None,
        collection_type: coll_type,
    }))
}

/// Extract row identity from object-literal fields or mint a fresh UUIDv7.
fn extract_doc_id(fields: &HashMap<String, nodedb_types::Value>) -> String {
    for candidate in ["id", "document_id", "key"] {
        if let Some((_, value)) = fields
            .iter()
            .find(|(k, _)| k.eq_ignore_ascii_case(candidate))
            && let Some(id) = nodedb_types::row_identity::value_to_pk_string(value)
            && !id.is_empty()
        {
            return id;
        }
    }
    nodedb_types::id_gen::uuid_v7()
}

/// Split a trailing `RETURNING <columns>` off the statement text.
///
/// Returns the statement without the clause plus the projected column list.
/// An empty `RETURNING` clause is left on the text so the literal parser refuses
/// it by name. The keyword is located outside string literals so a value
/// containing the word is data, not a clause.
fn split_returning(sql: &str) -> (&str, Option<String>) {
    match keyword_position_outside_literals(sql, RETURNING_KEYWORD) {
        Some(pos) => {
            let clause = sql
                .get(pos + RETURNING_KEYWORD.len()..)
                .unwrap_or_default()
                .trim()
                .trim_end_matches(';')
                .trim();
            if clause.is_empty() {
                (sql, None)
            } else {
                match sql.get(..pos) {
                    Some(prefix) => (prefix, Some(clause.to_string())),
                    None => (sql, None),
                }
            }
        }
        None => (sql, None),
    }
}

/// Stamp the split-off projection onto a successfully parsed statement.
fn with_returning(
    parsed: Option<Result<ParsedInsert, DdlError>>,
    returning_clause: Option<String>,
) -> Option<Result<ParsedInsert, DdlError>> {
    parsed.map(|result| {
        result.map(|mut parsed| {
            parsed.returning_clause = returning_clause;
            parsed
        })
    })
}

/// Parse the `(cols) VALUES (row), (row), ...` form into one row per tuple.
///
/// Any trailing `RETURNING` is already gone — [`parse_write_statement`] splits
/// it off before either form is examined. Text after the last tuple is
/// refused, so a `RETURNING upper(x)` left in place would fail the statement.
#[cfg(test)]
fn parse_values_form(
    sql: &str,
    keyword: &str,
    coll_name: &str,
    coll_type: Option<nodedb_types::CollectionType>,
    defaulted_cols: &[String],
    crs: &nodedb_crs::CrsContext<'_>,
    tenant_id: crate::types::TenantId,
) -> Option<Result<ParsedInsert, DdlError>> {
    parse_values_form_with_session(
        sql,
        keyword,
        coll_name,
        coll_type,
        defaulted_cols,
        crs,
        &nodedb_sql::SessionEvalContext::default(),
        tenant_id,
    )
}

#[cfg(test)]
#[expect(
    clippy::too_many_arguments,
    reason = "internal write-form parser carries parsed clause context"
)]
fn parse_values_form_with_session(
    sql: &str,
    keyword: &str,
    coll_name: &str,
    coll_type: Option<nodedb_types::CollectionType>,
    defaulted_cols: &[String],
    crs: &nodedb_crs::CrsContext<'_>,
    session: &nodedb_sql::SessionEvalContext,
    tenant_id: crate::types::TenantId,
) -> Option<Result<ParsedInsert, DdlError>> {
    let (sql, returning_clause) = split_returning(sql.trim_end());
    let verb = keyword.split_whitespace().next()?;
    let after_into = after_verb_into(sql, verb)?;
    let (_, after_coll_name) = split_collection_token(after_into)?;
    with_returning(
        parse_values_body_with_session(
            after_coll_name,
            keyword,
            coll_name,
            coll_type,
            defaulted_cols,
            crs,
            session,
            tenant_id,
        ),
        returning_clause,
    )
}

#[expect(
    clippy::too_many_arguments,
    reason = "internal write-form parser carries parsed clause context"
)]
fn parse_values_body_with_session(
    body: &str,
    keyword: &str,
    coll_name: &str,
    coll_type: Option<nodedb_types::CollectionType>,
    defaulted_cols: &[String],
    crs: &nodedb_crs::CrsContext<'_>,
    session: &nodedb_sql::SessionEvalContext,
    tenant_id: crate::types::TenantId,
) -> Option<Result<ParsedInsert, DdlError>> {
    let Some(values_kw) = keyword_position_outside_literals(body, "VALUES") else {
        return Some(Err(ddl_err("42601", missing_values_detail(body, keyword))));
    };

    let Some(before_values) = body.get(..values_kw) else {
        return Some(Err(ddl_err("42601", "invalid VALUES offset")));
    };
    let Some(after_values) = body.get(values_kw + "VALUES".len()..) else {
        return Some(Err(ddl_err("42601", "missing VALUES clause")));
    };

    let columns = match extract_column_list(before_values, keyword) {
        Ok(cols) => cols,
        Err(error) => return Some(Err(error)),
    };

    let tuples = match split_value_tuples(after_values.trim_end().trim_end_matches(';')) {
        Ok(tuples) => tuples,
        Err(detail) => return Some(Err(ddl_err("42601", detail))),
    };
    let mut rows = Vec::with_capacity(tuples.len());
    for tuple in tuples {
        match parse_row(&columns, tuple, defaulted_cols, crs, session, tenant_id) {
            Ok(row) => rows.push(row),
            Err(error) => return Some(Err(error)),
        }
    }

    Some(Ok(ParsedInsert {
        coll_name: coll_name.to_string(),
        rows,
        // Stamped by `parse_write_statement`, which owns the split.
        returning_clause: None,
        collection_type: coll_type,
    }))
}

/// One `VALUES` tuple matched against the column list.
fn parse_row(
    columns: &[&str],
    tuple: &str,
    defaulted_cols: &[String],
    crs: &nodedb_crs::CrsContext<'_>,
    session: &nodedb_sql::SessionEvalContext,
    tenant_id: crate::types::TenantId,
) -> Result<ParsedRow, DdlError> {
    let values: Vec<&str> = split_values(tuple).map_err(|detail| ddl_err("42601", detail))?;
    if columns.len() != values.len() {
        return Err(ddl_err(
            "42601",
            format!(
                "column count ({}) doesn't match value count ({})",
                columns.len(),
                values.len()
            ),
        ));
    }
    let mut doc_id = String::new();
    let mut fields = HashMap::new();
    for (col, val) in columns.iter().zip(values.iter()) {
        let raw_col = col.trim();
        let unquoted = raw_col
            .strip_prefix('"')
            .and_then(|s| s.strip_suffix('"'))
            .map(|inner| inner.replace("\"\"", "\""));
        let col = unquoted.as_deref().unwrap_or(raw_col);
        if col.is_empty() {
            return Err(ddl_err("42601", "empty column name in column list"));
        }
        let val = val.trim();
        if val.eq_ignore_ascii_case("default") {
            if defaulted_cols.iter().any(|c| c.eq_ignore_ascii_case(col)) {
                continue;
            }
            fields.insert(col.to_string(), nodedb_types::Value::Null);
            continue;
        }
        let value = parse_sql_value_with_session(val, crs, session)
            .map_err(|error| DdlError::from_sql_error(error, tenant_id))?;
        if col.eq_ignore_ascii_case("id")
            || col.eq_ignore_ascii_case("document_id")
            || col.eq_ignore_ascii_case("key")
        {
            doc_id = nodedb_types::row_identity::value_to_pk_string(&value)
                .unwrap_or_else(|| val.trim_matches('\'').to_string());
        }
        fields.insert(col.to_string(), value);
    }
    if doc_id.is_empty() {
        doc_id = nodedb_types::id_gen::uuid_v7();
    }
    Ok(ParsedRow { doc_id, fields })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn values_keyword_after_unicode_identifier_preserves_original_offsets() {
        let sql = "INSERT INTO tﬀﬀ (a) VALUES (42)";
        let parsed = parse_values_form(
            sql,
            "INSERT INTO ",
            "tﬀﬀ",
            None,
            &[],
            &nodedb_crs::CrsContext::builtin_only(),
            crate::types::TenantId::new(1),
        )
        .expect("statement should be recognized")
        .expect("statement should parse");
        assert_eq!(
            parsed.rows[0].fields.get("a"),
            Some(&nodedb_types::Value::Integer(42))
        );
    }

    #[test]
    fn every_values_row_parses_in_order() {
        let sql = "UPSERT INTO c (key, n) VALUES ('a', 2), ('b', 3);";
        let parsed = parse_values_form(
            sql,
            "UPSERT INTO ",
            "c",
            None,
            &[],
            &nodedb_crs::CrsContext::builtin_only(),
            crate::types::TenantId::new(1),
        )
        .expect("statement should be recognized")
        .expect("statement should parse");
        let keys: Vec<&str> = parsed.rows.iter().map(|row| row.doc_id.as_str()).collect();
        assert_eq!(keys, vec!["a", "b"]);
        assert_eq!(
            parsed.rows[1].fields.get("n"),
            Some(&nodedb_types::Value::Integer(3))
        );
    }

    #[test]
    fn heterogeneous_object_literal_array_keeps_omitted_keys_absent() {
        let sql = "INSERT INTO c [{ id: 'a', tag: 'x' }, { id: 'b' }];";
        let after = after_verb_into(sql, "INSERT").expect("matches INSERT INTO");
        let (coll, lit) = split_collection_token(after).expect("collection token");
        assert_eq!(coll, "c");
        let crs = nodedb_crs::CrsContext::builtin_only();
        let session = nodedb_sql::SessionEvalContext::default();
        let parsed = parse_object_literal_form(
            lit,
            coll,
            None,
            &crs,
            &session,
            crate::types::TenantId::new(1),
        )
        .expect("recognized")
        .expect("parses");
        assert_eq!(parsed.rows[0].doc_id, "a");
        assert!(parsed.rows[0].fields.contains_key("tag"));
        assert_eq!(parsed.rows[1].doc_id, "b");
        assert!(
            !parsed.rows[1].fields.contains_key("tag"),
            "omitted key must stay absent, got: {:?}",
            parsed.rows[1].fields
        );
    }

    #[test]
    fn object_literal_trailing_clause_and_empty_returning_are_refused() {
        for sql in [
            "INSERT INTO c [{ id: 'a' }] ON CONFLICT (id) DO NOTHING",
            "INSERT INTO c { id: 'a' } RETURNING",
        ] {
            let (body, ret) = split_returning(sql);
            assert!(ret.is_none(), "{sql}");
            let after = after_verb_into(body, "INSERT").expect("matches");
            let (coll, lit) = split_collection_token(after).expect("coll");
            let crs = nodedb_crs::CrsContext::builtin_only();
            let session = nodedb_sql::SessionEvalContext::default();
            assert!(
                parse_object_literal_form(
                    lit,
                    coll,
                    None,
                    &crs,
                    &session,
                    crate::types::TenantId::new(1),
                )
                .expect("recognized")
                .is_err(),
                "{sql} must fail"
            );
        }
    }

    #[test]
    fn values_form_resolves_session_functions_into_doc_id_and_fields() {
        let sql = "INSERT INTO schemaless_t (id, who, db, enc) VALUES (current_user, current_role, current_database(), pg_client_encoding())";
        let session = nodedb_sql::SessionEvalContext::default()
            .with_current_user("u2")
            .with_current_database("d2")
            .with_client_encoding("LATIN1");
        let parsed = parse_values_form_with_session(
            sql,
            "INSERT INTO ",
            "schemaless_t",
            None,
            &[],
            &nodedb_crs::CrsContext::builtin_only(),
            &session,
            crate::types::TenantId::new(1),
        )
        .expect("statement should be recognized")
        .expect("statement should parse");
        assert_eq!(parsed.rows[0].doc_id, "u2");
        assert_eq!(
            parsed.rows[0].fields.get("id"),
            Some(&nodedb_types::Value::String("u2".into()))
        );
        assert_eq!(
            parsed.rows[0].fields.get("who"),
            Some(&nodedb_types::Value::String("u2".into()))
        );
        assert_eq!(
            parsed.rows[0].fields.get("db"),
            Some(&nodedb_types::Value::String("d2".into()))
        );
        assert_eq!(
            parsed.rows[0].fields.get("enc"),
            Some(&nodedb_types::Value::String("LATIN1".into()))
        );
    }

    #[test]
    fn upsert_without_column_list_returns_42601_without_panicking() {
        for sql in [
            "UPSERT INTO t VALUES (1, 'a')",
            "UPSERT INTO t VALUES ('a', 1) RETURNING id",
            "/* (VALUES) */ UPSERT INTO t VALUES (1)",
            "UPSERT INTO \"my(t)\" VALUES (1)",
            "UPSERT INTO t () VALUES (1)",
            "UPSERT INTO t (   ) VALUES (1)",
            "UPSERT INTO t (a, ) VALUES (1, 2)",
            "UPSERT INTO t (a VALUES (1)",
            "UPSERT INTO t ) ( VALUES (1)",
            "UPSERT INTO t (a) extra VALUES (1)",
            "UPSERT INTO t (\"\") VALUES (1)",
        ] {
            let err = parse_values_form(
                sql,
                "UPSERT INTO ",
                "t",
                None,
                &[],
                &nodedb_crs::CrsContext::builtin_only(),
                crate::types::TenantId::new(1),
            )
            .expect("statement should be recognized")
            .err()
            .expect(sql);
            assert_eq!(err.sqlstate, "42601", "for `{sql}`: {}", err.message);
        }
    }

    #[test]
    fn upsert_with_quoted_paren_or_values_column_name_parses() {
        let sql = "UPSERT INTO t (\"a)b\", \"VALUES\") VALUES (10, 'ok')";
        let parsed = parse_values_form(
            sql,
            "UPSERT INTO ",
            "t",
            None,
            &[],
            &nodedb_crs::CrsContext::builtin_only(),
            crate::types::TenantId::new(1),
        )
        .expect("statement should be recognized")
        .expect("quoted column names with ) or VALUES should parse");
        assert_eq!(
            parsed.rows[0].fields.get("a)b"),
            Some(&nodedb_types::Value::Integer(10))
        );
        assert_eq!(
            parsed.rows[0].fields.get("VALUES"),
            Some(&nodedb_types::Value::String("ok".into()))
        );
    }
}
