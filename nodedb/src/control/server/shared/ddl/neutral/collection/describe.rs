// SPDX-License-Identifier: BUSL-1.1

//! Protocol-neutral DESCRIBE COLLECTION and SHOW COLLECTIONS DDL.
//!
//! The catalog reads, row ordering, and error paths run here. The result is
//! the protocol-neutral `DdlResult` over `ShapedRows`.

use nodedb_types::DatabaseId;
use serde_json::{Map, Value as JsonValue};

use crate::control::security::identity::AuthenticatedIdentity;
use crate::control::server::response_shape::types::{ColumnSpec, DdlColType, ShapedRows};
use crate::control::server::shared::ddl::sql_parse::parse_ident_token;
use crate::control::state::SharedState;

use super::super::super::result::{DdlError, DdlResult};

/// Push a `(field, type, nullable)` row into `rows`.
fn push_describe_row(
    rows: &mut Vec<Map<String, JsonValue>>,
    field: &str,
    ty: &str,
    nullable: &str,
) {
    let mut row = Map::new();
    row.insert("field".to_string(), JsonValue::String(field.to_string()));
    row.insert("type".to_string(), JsonValue::String(ty.to_string()));
    row.insert(
        "nullable".to_string(),
        JsonValue::String(nullable.to_string()),
    );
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
    let mut rows = Vec::new();

    // Synthesize the implicit 'id' field only when the collection does not
    // already declare one — a strict collection created with an explicit
    // `id ... PRIMARY KEY` stores `id` in `coll.fields`, so emitting the
    // synthetic row too would list `id` twice with contradictory nullability.
    let declares_id = coll
        .fields
        .iter()
        .any(|(name, _)| name.eq_ignore_ascii_case("id"));
    if !declares_id {
        push_describe_row(&mut rows, "id", "TEXT", "false");
    }
    if coll.fields.is_empty() {
        push_describe_row(&mut rows, "document", "JSON", "true");
    } else {
        for (field_name, field_type) in &coll.fields {
            let upper = field_type.to_uppercase();
            let nullable = if upper.contains("PRIMARY KEY") || upper.contains("NOT NULL") {
                "false"
            } else {
                "true"
            };
            push_describe_row(&mut rows, field_name, field_type, nullable);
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
    push_describe_row(&mut rows, "__storage", engine, "false");

    // Timeseries-specific info: show collection_type and config.
    if coll.collection_type.is_timeseries() {
        push_describe_row(&mut rows, "__collection_type", "timeseries", "false");

        if let Some(config) = coll.get_timeseries_config() {
            for (key, value) in config.as_object().into_iter().flatten() {
                let val_str = match value {
                    serde_json::Value::String(s) => s.clone(),
                    other => other.to_string(),
                };
                push_describe_row(&mut rows, &format!("__ts_{key}"), &val_str, "config");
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
            push_describe_row(&mut rows, "__kv_ttl", &ttl_str, "false");
        }
    }

    mark_primary_key(&mut rows, &coll);
    Ok(vec![DdlResult::Rows(ShapedRows::from_json_rows(
        columns,
        ColumnSpec::types(DESCRIBE_COLLECTION_COLUMNS),
        rows,
    ))])
}

/// Set each row's `primary_key` cell: whether the row's field is the
/// collection's key column.
///
/// The key column is the one the SQL planner keys the collection by. A
/// schemaless collection's key is its declared primary key, else `id`. A
/// client reads it here to name the key in the SQL it generates.
fn mark_primary_key(
    rows: &mut [Map<String, JsonValue>],
    coll: &crate::control::security::catalog::StoredCollection,
) {
    let (_, _, primary_key) =
        crate::control::planner::catalog_adapter::convert_collection_type(coll);
    for row in rows.iter_mut() {
        let is_key = match (row.get("field"), primary_key.as_deref()) {
            (Some(JsonValue::String(field)), Some(key)) => field.eq_ignore_ascii_case(key),
            _ => false,
        };
        row.insert("primary_key".to_string(), JsonValue::Bool(is_key));
    }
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
        .filter(|e| identity.is_superuser || e.array_id.tenant_id == tenant_id)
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
