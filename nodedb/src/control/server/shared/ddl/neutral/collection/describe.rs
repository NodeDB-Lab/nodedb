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
            let upper = field_type.to_uppercase();
            let nullable =
                if primary_key || upper.contains("PRIMARY KEY") || upper.contains("NOT NULL") {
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
mod tests {
    use nodedb_types::columnar::{ColumnDef, ColumnType, StrictSchema};
    use nodedb_types::{CollectionType, PrimaryEngine, VectorPrimaryConfig};

    use super::*;

    fn rows_summary(rows: &[Map<String, JsonValue>]) -> Vec<(String, String, String, bool)> {
        rows.iter()
            .map(|r| {
                let field = r
                    .get("field")
                    .and_then(JsonValue::as_str)
                    .expect("field str")
                    .to_string();
                let ty = r
                    .get("type")
                    .and_then(JsonValue::as_str)
                    .expect("type str")
                    .to_string();
                let nullable = r
                    .get("nullable")
                    .and_then(JsonValue::as_str)
                    .expect("nullable str")
                    .to_string();
                let pk = r
                    .get("primary_key")
                    .and_then(JsonValue::as_bool)
                    .expect("primary_key bool");
                (field, ty, nullable, pk)
            })
            .collect()
    }

    fn fields(pairs: &[(&str, &str)]) -> Vec<(String, String)> {
        pairs
            .iter()
            .map(|(n, t)| (n.to_string(), t.to_string()))
            .collect()
    }

    fn make_coll(
        name: &str,
        collection_type: CollectionType,
        declared_pk: &[&str],
        cols: &[(&str, &str)],
    ) -> StoredCollection {
        let mut c = StoredCollection::new(1, name, "owner");
        c.collection_type = collection_type;
        c.declared_primary_key = declared_pk.iter().map(|s| s.to_string()).collect();
        c.fields = fields(cols);
        c
    }

    #[test]
    fn kv_never_emits_phantom_id_and_flags_declared_key() {
        let schema = StrictSchema::new(vec![
            ColumnDef::required("key", ColumnType::String).with_primary_key(),
            ColumnDef::nullable("value", ColumnType::String),
        ])
        .expect("valid kv schema");
        let coll = make_coll(
            "kvp",
            CollectionType::kv(schema),
            &["key"],
            &[("key", "TEXT PRIMARY KEY"), ("value", "TEXT")],
        );
        assert_eq!(
            rows_summary(&describe_collection_rows(&coll)),
            vec![
                (
                    "key".into(),
                    "TEXT PRIMARY KEY".into(),
                    "false".into(),
                    true
                ),
                ("value".into(), "TEXT".into(), "true".into(), false),
                ("__storage".into(), "kv".into(), "false".into(), false),
                (
                    "__kv_key".into(),
                    "key (TEXT)".into(),
                    "false".into(),
                    false
                ),
            ]
        );

        let id_pk_schema = StrictSchema::new(vec![
            ColumnDef::required("id", ColumnType::String).with_primary_key(),
            ColumnDef::nullable("value", ColumnType::String),
        ])
        .expect("valid kv id pk schema");
        let id_pk = make_coll(
            "kvi",
            CollectionType::kv(id_pk_schema),
            &["id"],
            &[("id", "TEXT PRIMARY KEY"), ("value", "TEXT")],
        );
        assert_eq!(
            rows_summary(&describe_collection_rows(&id_pk)),
            vec![
                ("id".into(), "TEXT PRIMARY KEY".into(), "false".into(), true),
                ("value".into(), "TEXT".into(), "true".into(), false),
                ("__storage".into(), "kv".into(), "false".into(), false),
                ("__kv_key".into(), "id (TEXT)".into(), "false".into(), false),
            ]
        );

        let non_pk_id_schema = StrictSchema::new(vec![
            ColumnDef::required("k", ColumnType::String).with_primary_key(),
            ColumnDef::nullable("id", ColumnType::String),
            ColumnDef::nullable("value", ColumnType::String),
        ])
        .expect("valid kv schema with non-key id");
        let non_pk_id = make_coll(
            "kvid",
            CollectionType::kv(non_pk_id_schema),
            &["k"],
            &[("k", "TEXT PRIMARY KEY"), ("id", "TEXT"), ("value", "TEXT")],
        );
        assert_eq!(
            rows_summary(&describe_collection_rows(&non_pk_id)),
            vec![
                ("k".into(), "TEXT PRIMARY KEY".into(), "false".into(), true),
                ("id".into(), "TEXT".into(), "true".into(), false),
                ("value".into(), "TEXT".into(), "true".into(), false),
                ("__storage".into(), "kv".into(), "false".into(), false),
                ("__kv_key".into(), "k (TEXT)".into(), "false".into(), false),
            ]
        );
    }

    #[test]
    fn timeseries_never_emits_phantom_id_and_flags_no_primary_key() {
        let ts = make_coll(
            "ts",
            CollectionType::timeseries("timestamp", "1h"),
            &[],
            &[
                ("timestamp", "TIMESTAMP TIME_KEY"),
                ("host", "TEXT"),
                ("cpu", "FLOAT"),
            ],
        );
        assert_eq!(
            rows_summary(&describe_collection_rows(&ts)),
            vec![
                (
                    "timestamp".into(),
                    "TIMESTAMP TIME_KEY".into(),
                    "true".into(),
                    false
                ),
                ("host".into(), "TEXT".into(), "true".into(), false),
                ("cpu".into(), "FLOAT".into(), "true".into(), false),
                (
                    "__storage".into(),
                    "timeseries".into(),
                    "false".into(),
                    false
                ),
                (
                    "__collection_type".into(),
                    "timeseries".into(),
                    "false".into(),
                    false
                ),
            ]
        );

        let ts_with_id = make_coll(
            "ts_id",
            CollectionType::timeseries("timestamp", "1h"),
            &[],
            &[
                ("timestamp", "TIMESTAMP TIME_KEY NOT NULL"),
                ("id", "TEXT"),
                ("cpu", "FLOAT"),
            ],
        );
        assert_eq!(
            rows_summary(&describe_collection_rows(&ts_with_id)),
            vec![
                (
                    "timestamp".into(),
                    "TIMESTAMP TIME_KEY NOT NULL".into(),
                    "false".into(),
                    false
                ),
                ("id".into(), "TEXT".into(), "true".into(), false),
                ("cpu".into(), "FLOAT".into(), "true".into(), false),
                (
                    "__storage".into(),
                    "timeseries".into(),
                    "false".into(),
                    false
                ),
                (
                    "__collection_type".into(),
                    "timeseries".into(),
                    "false".into(),
                    false
                ),
            ]
        );
    }

    #[test]
    fn document_strict_handles_alt_key_keyless_and_real_id() {
        let alt_schema = StrictSchema::new(vec![
            ColumnDef::required("code", ColumnType::String).with_primary_key(),
            ColumnDef::nullable("v", ColumnType::Int64),
        ])
        .expect("alt pk schema");
        let alt = make_coll(
            "sk",
            CollectionType::strict(alt_schema),
            &["code"],
            &[("code", "TEXT PRIMARY KEY"), ("v", "INT")],
        );
        assert_eq!(
            rows_summary(&describe_collection_rows(&alt)),
            vec![
                (
                    "code".into(),
                    "TEXT PRIMARY KEY".into(),
                    "false".into(),
                    true
                ),
                ("v".into(), "INT".into(), "true".into(), false),
                (
                    "__storage".into(),
                    "document_strict".into(),
                    "false".into(),
                    false
                ),
            ]
        );

        let keyless_schema = StrictSchema::new(vec![
            ColumnDef::required("_rowid", ColumnType::Int64).with_primary_key(),
            ColumnDef::nullable("a", ColumnType::Int64),
            ColumnDef::nullable("b", ColumnType::String),
        ])
        .expect("keyless strict schema");
        let keyless = make_coll(
            "sn",
            CollectionType::strict(keyless_schema),
            &[],
            &[("a", "INT"), ("b", "TEXT")],
        );
        assert_eq!(
            rows_summary(&describe_collection_rows(&keyless)),
            vec![
                ("a".into(), "INT".into(), "true".into(), false),
                ("b".into(), "TEXT".into(), "true".into(), false),
                (
                    "__storage".into(),
                    "document_strict".into(),
                    "false".into(),
                    false
                ),
            ]
        );

        let non_key_id_schema = StrictSchema::new(vec![
            ColumnDef::required("code", ColumnType::String).with_primary_key(),
            ColumnDef::nullable("id", ColumnType::String),
            ColumnDef::nullable("v", ColumnType::Int64),
        ])
        .expect("non-key id strict schema");
        let non_key_id = make_coll(
            "sid",
            CollectionType::strict(non_key_id_schema),
            &["code"],
            &[("code", "TEXT PRIMARY KEY"), ("id", "TEXT"), ("v", "INT")],
        );
        assert_eq!(
            rows_summary(&describe_collection_rows(&non_key_id)),
            vec![
                (
                    "code".into(),
                    "TEXT PRIMARY KEY".into(),
                    "false".into(),
                    true
                ),
                ("id".into(), "TEXT".into(), "true".into(), false),
                ("v".into(), "INT".into(), "true".into(), false),
                (
                    "__storage".into(),
                    "document_strict".into(),
                    "false".into(),
                    false
                ),
            ]
        );

        // Simulated ALTER COLUMN TYPE stripping `PRIMARY KEY` from `coll.fields`
        // while keeping `primary_key = true` in StrictSchema.
        let id_pk_schema = StrictSchema::new(vec![
            ColumnDef::required("id", ColumnType::Int64).with_primary_key(),
            ColumnDef::nullable("v", ColumnType::Int64),
        ])
        .expect("id pk schema");
        let id_pk = make_coll(
            "si",
            CollectionType::strict(id_pk_schema),
            &["id"],
            &[("id", "BIGINT"), ("v", "INT")],
        );
        assert_eq!(
            rows_summary(&describe_collection_rows(&id_pk)),
            vec![
                ("id".into(), "BIGINT".into(), "false".into(), true),
                ("v".into(), "INT".into(), "true".into(), false),
                (
                    "__storage".into(),
                    "document_strict".into(),
                    "false".into(),
                    false
                ),
            ]
        );
    }

    #[test]
    fn columnar_and_spatial_follow_declared_or_implicit_keys() {
        let ck = make_coll(
            "ck",
            CollectionType::columnar(),
            &["code"],
            &[("code", "TEXT PRIMARY KEY"), ("v", "INT")],
        );
        assert_eq!(
            rows_summary(&describe_collection_rows(&ck)),
            vec![
                (
                    "code".into(),
                    "TEXT PRIMARY KEY".into(),
                    "false".into(),
                    true
                ),
                ("v".into(), "INT".into(), "true".into(), false),
                ("__storage".into(), "columnar".into(), "false".into(), false),
            ]
        );

        let cid = make_coll(
            "cid",
            CollectionType::columnar(),
            &["code"],
            &[("code", "TEXT PRIMARY KEY"), ("id", "TEXT"), ("v", "INT")],
        );
        assert_eq!(
            rows_summary(&describe_collection_rows(&cid)),
            vec![
                (
                    "code".into(),
                    "TEXT PRIMARY KEY".into(),
                    "false".into(),
                    true
                ),
                ("id".into(), "TEXT".into(), "true".into(), false),
                ("v".into(), "INT".into(), "true".into(), false),
                ("__storage".into(), "columnar".into(), "false".into(), false),
            ]
        );

        let kc = make_coll(
            "kc",
            CollectionType::columnar(),
            &[],
            &[("a", "INT"), ("b", "TEXT")],
        );
        assert_eq!(
            rows_summary(&describe_collection_rows(&kc)),
            vec![
                ("id".into(), "TEXT".into(), "false".into(), true),
                ("a".into(), "INT".into(), "true".into(), false),
                ("b".into(), "TEXT".into(), "true".into(), false),
                ("__storage".into(), "columnar".into(), "false".into(), false),
            ]
        );

        let explicit_keyless_id = make_coll(
            "kid",
            CollectionType::columnar(),
            &[],
            &[("id", "INT"), ("v", "INT")],
        );
        assert_eq!(
            rows_summary(&describe_collection_rows(&explicit_keyless_id)),
            vec![
                ("id".into(), "INT".into(), "false".into(), true),
                ("v".into(), "INT".into(), "true".into(), false),
                ("__storage".into(), "columnar".into(), "false".into(), false),
            ]
        );

        let empty_col = make_coll("kempty", CollectionType::columnar(), &[], &[]);
        assert_eq!(
            rows_summary(&describe_collection_rows(&empty_col)),
            vec![
                ("id".into(), "TEXT".into(), "false".into(), true),
                ("__storage".into(), "columnar".into(), "false".into(), false),
            ]
        );

        let comp = make_coll(
            "comp",
            CollectionType::columnar(),
            &["region", "code"],
            &[
                ("region", "TEXT PRIMARY KEY"),
                ("code", "INT PRIMARY KEY"),
                ("id", "TEXT"),
                ("x", "INT"),
            ],
        );
        assert_eq!(
            rows_summary(&describe_collection_rows(&comp)),
            vec![
                (
                    "region".into(),
                    "TEXT PRIMARY KEY".into(),
                    "false".into(),
                    true
                ),
                (
                    "code".into(),
                    "INT PRIMARY KEY".into(),
                    "false".into(),
                    true
                ),
                ("id".into(), "TEXT".into(), "true".into(), false),
                ("x".into(), "INT".into(), "true".into(), false),
                ("__storage".into(), "columnar".into(), "false".into(), false),
            ]
        );

        let sp = make_coll(
            "sp",
            CollectionType::spatial("geom"),
            &["code"],
            &[
                ("code", "TEXT PRIMARY KEY"),
                ("geom", "GEOMETRY SPATIAL_INDEX"),
                ("name", "VARCHAR"),
            ],
        );
        assert_eq!(
            rows_summary(&describe_collection_rows(&sp)),
            vec![
                (
                    "code".into(),
                    "TEXT PRIMARY KEY".into(),
                    "false".into(),
                    true
                ),
                (
                    "geom".into(),
                    "GEOMETRY SPATIAL_INDEX".into(),
                    "true".into(),
                    false
                ),
                ("name".into(), "VARCHAR".into(), "true".into(), false),
                ("__storage".into(), "spatial".into(), "false".into(), false),
            ]
        );

        let spid = make_coll(
            "spid",
            CollectionType::spatial("geom"),
            &["code"],
            &[
                ("code", "TEXT PRIMARY KEY"),
                ("id", "TEXT"),
                ("geom", "GEOMETRY SPATIAL_INDEX"),
            ],
        );
        assert_eq!(
            rows_summary(&describe_collection_rows(&spid)),
            vec![
                (
                    "code".into(),
                    "TEXT PRIMARY KEY".into(),
                    "false".into(),
                    true
                ),
                ("id".into(), "TEXT".into(), "true".into(), false),
                (
                    "geom".into(),
                    "GEOMETRY SPATIAL_INDEX".into(),
                    "true".into(),
                    false
                ),
                ("__storage".into(), "spatial".into(), "false".into(), false),
            ]
        );

        let ks = make_coll(
            "ks",
            CollectionType::spatial("geom"),
            &[],
            &[("geom", "GEOMETRY SPATIAL_INDEX"), ("name", "VARCHAR")],
        );
        assert_eq!(
            rows_summary(&describe_collection_rows(&ks)),
            vec![
                ("id".into(), "TEXT".into(), "false".into(), true),
                (
                    "geom".into(),
                    "GEOMETRY SPATIAL_INDEX".into(),
                    "true".into(),
                    false
                ),
                ("name".into(), "VARCHAR".into(), "true".into(), false),
                ("__storage".into(), "spatial".into(), "false".into(), false),
            ]
        );
    }

    #[test]
    fn schemaless_and_vector_primary_handle_implicit_and_declared_keys() {
        let bare = make_coll("bare", CollectionType::document(), &[], &[]);
        assert_eq!(
            rows_summary(&describe_collection_rows(&bare)),
            vec![
                ("id".into(), "TEXT".into(), "false".into(), true),
                ("document".into(), "JSON".into(), "true".into(), false),
                (
                    "__storage".into(),
                    "document_schemaless".into(),
                    "false".into(),
                    false
                ),
            ]
        );

        let advisory_no_id = make_coll(
            "adv",
            CollectionType::document(),
            &[],
            &[("a", "INT"), ("b", "TEXT")],
        );
        assert_eq!(
            rows_summary(&describe_collection_rows(&advisory_no_id)),
            vec![
                ("id".into(), "TEXT".into(), "false".into(), true),
                ("a".into(), "INT".into(), "true".into(), false),
                ("b".into(), "TEXT".into(), "true".into(), false),
                (
                    "__storage".into(),
                    "document_schemaless".into(),
                    "false".into(),
                    false
                ),
            ]
        );

        let alt_pk = make_coll(
            "sl_sku",
            CollectionType::document(),
            &["sku"],
            &[
                ("sku", "TEXT PRIMARY KEY"),
                ("id", "TEXT"),
                ("name", "TEXT"),
            ],
        );
        assert_eq!(
            rows_summary(&describe_collection_rows(&alt_pk)),
            vec![
                (
                    "sku".into(),
                    "TEXT PRIMARY KEY".into(),
                    "false".into(),
                    true
                ),
                ("id".into(), "TEXT".into(), "true".into(), false),
                ("name".into(), "TEXT".into(), "true".into(), false),
                (
                    "__storage".into(),
                    "document_schemaless".into(),
                    "false".into(),
                    false
                ),
            ]
        );

        let mut vec_alt = make_coll(
            "vp",
            CollectionType::document(),
            &["sku"],
            &[("sku", "TEXT PRIMARY KEY"), ("vec", "VECTOR(3)")],
        );
        vec_alt.primary = PrimaryEngine::Vector;
        vec_alt.vector_primary = Some(VectorPrimaryConfig {
            vector_field: "vec".to_string(),
            dim: 3,
            ..Default::default()
        });
        assert_eq!(
            rows_summary(&describe_collection_rows(&vec_alt)),
            vec![
                (
                    "sku".into(),
                    "TEXT PRIMARY KEY".into(),
                    "false".into(),
                    true
                ),
                ("vec".into(), "VECTOR(3)".into(), "true".into(), false),
                ("__storage".into(), "vector".into(), "false".into(), false),
            ]
        );
    }
}
