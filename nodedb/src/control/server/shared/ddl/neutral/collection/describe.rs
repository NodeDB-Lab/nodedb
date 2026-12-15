// SPDX-License-Identifier: BUSL-1.1

//! Protocol-neutral DESCRIBE COLLECTION and SHOW COLLECTIONS DDL.
//!
//! The catalog reads, row ordering, and error paths run here. The result is
//! the protocol-neutral `DdlResult` over `ShapedRows`.

use nodedb_types::DatabaseId;
use serde_json::{Map, Value as JsonValue};

use crate::control::security::catalog::StoredCollection;
use crate::control::security::identity::AuthenticatedIdentity;
use crate::control::server::response_shape::types::{ColumnSpec, DdlColType, ShapedRows};
use crate::control::server::shared::ddl::sql_parse::parse_ident_token;
use crate::control::state::SharedState;

use super::super::super::result::{DdlError, DdlResult};

/// Push a `(field, type, nullable, primary_key)` row into `rows`.
fn push_describe_row(
    rows: &mut Vec<Map<String, JsonValue>>,
    field: &str,
    ty: &str,
    nullable: &str,
    primary_key: bool,
) {
    let mut row = Map::new();
    row.insert("field".to_string(), JsonValue::String(field.to_string()));
    row.insert("type".to_string(), JsonValue::String(ty.to_string()));
    row.insert(
        "nullable".to_string(),
        JsonValue::String(nullable.to_string()),
    );
    row.insert("primary_key".to_string(), JsonValue::Bool(primary_key));
    rows.push(row);
}

/// Columns of `describe_collection`.
pub(crate) const DESCRIBE_COLLECTION_COLUMNS: &[ColumnSpec] = &[
    ColumnSpec::new("field", DdlColType::Text),
    ColumnSpec::new("type", DdlColType::Text),
    ColumnSpec::new("nullable", DdlColType::Text),
    ColumnSpec::new("primary_key", DdlColType::Bool),
];

/// DESCRIBE <collection> — show fields, types, and schema info.
///
/// Columns: `field`, `type`, `nullable` (text) and `primary_key` (bool).
pub fn describe_collection(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    parts: &[&str],
    database_id: DatabaseId,
) -> Result<Vec<DdlResult>, DdlError> {
    if parts.len() < 2 {
        return Err(DdlError::new("42601", "syntax: DESCRIBE <collection>"));
    }

    let name_lower = parse_ident_token(parts[1])?;
    let name = name_lower.as_str();
    let tenant_id = identity.tenant_id;

    let catalog = state.credentials.catalog();

    let coll = match catalog.get_collection(database_id, tenant_id.as_u64(), name) {
        Ok(Some(c)) if c.is_active => c,
        _ => {
            if let Some(described) =
                super::describe_array::describe_array(state, tenant_id, database_id, name)
            {
                return described;
            }
            return Err(DdlError::new(
                "42P01",
                format!("collection '{name}' not found"),
            ));
        }
    };

    let columns = ColumnSpec::names(DESCRIBE_COLLECTION_COLUMNS);
    let rows = describe_collection_rows(&coll);
    Ok(vec![DdlResult::Rows(ShapedRows::from_json_rows(
        columns,
        ColumnSpec::types(DESCRIBE_COLLECTION_COLUMNS),
        rows,
    ))])
}

/// Build the `DESCRIBE <collection>` rows for `coll`.
///
/// The planner's column conversion is the single source of truth for which
/// columns exist (including an implicit generated `id` on schemaless documents
/// and keyless columnar/spatial collections) and which column(s) form the
/// primary key.
fn describe_collection_rows(coll: &StoredCollection) -> Vec<Map<String, JsonValue>> {
    let (_, plan_columns, _) =
        crate::control::planner::catalog_adapter::convert_collection_type(coll);
    let pk_names: Vec<&str> = plan_columns
        .iter()
        .filter(|c| c.is_primary_key)
        .map(|c| c.name.as_str())
        .collect();
    let is_pk = |name: &str| pk_names.iter().any(|pk| pk.eq_ignore_ascii_case(name));

    let mut rows = Vec::new();

    // Emit the implicit `id` row only when the collection has no declared `id`
    // field AND the engine actually generates an implicit `id` column (such
    // as schemaless documents without a declared PK or keyless
    // columnar/spatial collections). Engines without an implicit `id` (`kv`,
    // `timeseries`, `document_strict` with another key or `_rowid`, keyed
    // `columnar`/`spatial`, schemaless with a declared non-`id` key) must not
    // advertise a phantom `id` column.
    let declares_id = coll
        .fields
        .iter()
        .any(|(name, _)| name.eq_ignore_ascii_case("id"));
    let has_implicit_id = !declares_id
        && plan_columns
            .iter()
            .any(|c| c.name.eq_ignore_ascii_case("id"));
    if has_implicit_id {
        push_describe_row(&mut rows, "id", "TEXT", "false", is_pk("id"));
    }

    if coll.fields.is_empty() {
        if coll.collection_type.is_schemaless() {
            push_describe_row(&mut rows, "document", "JSON", "true", false);
        }
    } else {
        for (field_name, field_type) in &coll.fields {
            let primary_key = is_pk(field_name);
            let (_, type_pk, is_not_null, _) =
                nodedb_sql::ddl_ast::collection_type::parse_column_type_str_full(field_type);
            let nullable = if primary_key || type_pk || is_not_null {
                "false"
            } else {
                "true"
            };
            push_describe_row(&mut rows, field_name, field_type, nullable, primary_key);
        }
    }

    // The storage engine, for every collection kind. It is the name
    // `WITH (engine='...')` selects it by. A vector-primary collection keeps
    // its metadata in a document store, but its engine is `vector`.
    let engine = if matches!(coll.primary, nodedb_types::PrimaryEngine::Vector) {
        "vector"
    } else {
        coll.collection_type.as_str()
    };
    push_describe_row(&mut rows, "__storage", engine, "false", false);

    // Timeseries-specific info: show collection_type and config.
    if coll.collection_type.is_timeseries() {
        push_describe_row(&mut rows, "__collection_type", "timeseries", "false", false);

        if let Some(config) = coll.get_timeseries_config() {
            for (key, value) in config.as_object().into_iter().flatten() {
                let val_str = match value {
                    serde_json::Value::String(s) => s.clone(),
                    other => other.to_string(),
                };
                push_describe_row(&mut rows, &format!("__ts_{key}"), &val_str, "config", false);
            }
        }
    }

    // KV-specific info: show TTL policy and key type.
    if let Some(kv_config) = coll.collection_type.kv_config() {
        if let Some(pk) = kv_config.primary_key_column() {
            push_describe_row(
                &mut rows,
                "__kv_key",
                &format!("{} ({})", pk.name, pk.declared_type_name()),
                "false",
                false,
            );
        }
        if let Some(ttl) = &kv_config.ttl {
            let ttl_str = match ttl {
                nodedb_types::KvTtlPolicy::FixedDuration { duration_ms } => {
                    format!("INTERVAL '{duration_ms}ms'")
                }
                nodedb_types::KvTtlPolicy::FieldBased { field, offset_ms } => {
                    format!("{field} + INTERVAL '{offset_ms}ms'")
                }
                _ => "UNKNOWN TTL POLICY".to_string(),
            };
            push_describe_row(&mut rows, "__kv_ttl", &ttl_str, "false", false);
        }
    }

    rows
}

/// SHOW COLLECTIONS
///
/// Lists all active collections for the current tenant.
/// Columns of `SHOW COLLECTIONS`.
pub(crate) const COLLECTIONS_COLUMNS: &[ColumnSpec] = &[
    ColumnSpec::new("name", DdlColType::Text),
    ColumnSpec::new("owner", DdlColType::Text),
    ColumnSpec::new("created_at", DdlColType::Int8),
    ColumnSpec::new("partition_strategy", DdlColType::Text),
];

pub fn show_collections(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    database_id: DatabaseId,
) -> Result<Vec<DdlResult>, DdlError> {
    let tenant_id = identity.tenant_id;

    let columns = ColumnSpec::names(COLLECTIONS_COLUMNS);
    let column_types = ColumnSpec::types(COLLECTIONS_COLUMNS);

    let collections = {
        let catalog = state.credentials.catalog();
        if identity.is_superuser {
            catalog
                .load_all_collections(database_id)
                .unwrap_or_default()
                .into_iter()
                .filter(|c| c.is_active)
                .collect::<Vec<_>>()
        } else {
            catalog
                .load_collections_for_tenant(database_id, tenant_id.as_u64())
                .unwrap_or_default()
        }
    };

    // Array (`CREATE ARRAY`) collections live in the dedicated
    // `array_catalog`, not in `StoredCollection` — `CollectionType` has no
    // Array variant (Array uses its own DDL family and schema model, never
    // `WITH (engine='array')`). Without this merge, arrays are silently
    // absent from `SHOW COLLECTIONS`, unlike every other engine. Merge in
    // the array_catalog entries visible to this identity so introspection
    // is uniform across all eight engines.
    let array_entries: Vec<crate::control::array_catalog::entry::ArrayCatalogEntry> = state
        .array_catalog
        .read()
        .unwrap_or_else(|p| p.into_inner())
        .all_entries()
        .into_iter()
        .filter(|e| {
            e.array_id.database_id == database_id
                && (identity.is_superuser || e.array_id.tenant_id == tenant_id)
        })
        .collect();

    let mut rows = Vec::with_capacity(collections.len() + array_entries.len());

    for coll in &collections {
        let mut row = Map::new();
        row.insert("name".to_string(), JsonValue::String(coll.name.clone()));
        row.insert("owner".to_string(), JsonValue::String(coll.owner.clone()));
        row.insert(
            "created_at".to_string(),
            JsonValue::String((coll.created_at as i64).to_string()),
        );
        row.insert(
            "partition_strategy".to_string(),
            JsonValue::String(coll.partition_strategy.as_str().to_string()),
        );
        rows.push(row);
    }

    for entry in &array_entries {
        let mut row = Map::new();
        row.insert("name".to_string(), JsonValue::String(entry.name.clone()));
        row.insert("owner".to_string(), JsonValue::String(String::new()));
        row.insert(
            "created_at".to_string(),
            JsonValue::String(entry.created_at_ms.to_string()),
        );
        row.insert(
            "partition_strategy".to_string(),
            JsonValue::String("array".to_string()),
        );
        rows.push(row);
    }

    Ok(vec![DdlResult::Rows(ShapedRows::from_json_rows(
        columns,
        column_types,
        rows,
    ))])
}

#[cfg(test)]
#[path = "describe_tests.rs"]
mod tests;
