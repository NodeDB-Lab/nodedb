// SPDX-License-Identifier: BUSL-1.1

//! Conversion helpers: `StoredCollection` → planner-facing catalog types.

use nodedb_sql::types::{ColumnInfo, EngineType, SqlDataType};
use nodedb_types::columnar::{FloatWidth, IntWidth};

/// The declared key column of a document collection, per
/// `nodedb_types::declared_key` over the primary key
/// [`convert_collection_type`] resolves. `None` for a collection keyed by the
/// implicit `id` or `_rowid`, and for every non-document collection: a KV row
/// names its key by its own rule, and a columnar row is not a sparse row.
///
/// The one source the Data-Plane register config and the Control-Plane write
/// admission both read, so a scan row and a write image name the identity
/// column alike.
pub(crate) fn document_declared_key(
    stored: &crate::control::security::catalog::StoredCollection,
) -> Option<String> {
    match &stored.collection_type {
        nodedb_types::CollectionType::Document(_) => {
            let (_, _, primary_key) = convert_collection_type(stored);
            nodedb_types::declared_key(primary_key.as_deref()).map(str::to_string)
        }
        nodedb_types::CollectionType::KeyValue(_) | nodedb_types::CollectionType::Columnar(_) => {
            None
        }
    }
}

/// Convert a StoredCollection to engine type, columns, and primary key.
pub(crate) fn convert_collection_type(
    stored: &crate::control::security::catalog::StoredCollection,
) -> (EngineType, Vec<ColumnInfo>, Option<String>) {
    use nodedb_types::CollectionType;
    use nodedb_types::columnar::DocumentMode;

    // Strict and KV columns take their declared numeric width from the typed
    // schema, the same width the Data Plane enforces on write. Schemaless and
    // columnar-family columns resolve it from the declared text in `fields`,
    // the text their write rule is built from.
    match &stored.collection_type {
        CollectionType::Document(DocumentMode::Strict(schema)) => {
            let columns = schema.columns.iter().map(schema_column_info).collect();
            let pk = schema
                .columns
                .iter()
                .find(|c| c.primary_key)
                .map(|c| c.name.clone());
            (EngineType::DocumentStrict, columns, pk)
        }

        CollectionType::Document(DocumentMode::Schemaless) => {
            // Schemaless collections normally key documents off the
            // built-in `id` field, but `CREATE COLLECTION` may have
            // declared an explicit `PRIMARY KEY` column instead (e.g.
            // `sku STRING PRIMARY KEY`); fall back to `id` when absent.
            // A schemaless collection declares at most one key column:
            // CREATE refuses a composite key on it.
            let pk_name = stored
                .single_declared_key()
                .map(str::to_string)
                .unwrap_or_else(|| "id".to_string());
            let pk_col = stored
                .fields
                .iter()
                .find(|(name, _)| name.eq_ignore_ascii_case(&pk_name))
                .map(|(_, type_str)| {
                    let info = declared_column_info(&pk_name, type_str);
                    let data_type = if matches!(info.data_type, SqlDataType::Unknown) {
                        SqlDataType::String
                    } else {
                        info.data_type
                    };
                    ColumnInfo {
                        is_primary_key: true,
                        nullable: false,
                        data_type,
                        ..info
                    }
                })
                .unwrap_or_else(|| ColumnInfo {
                    name: pk_name.clone(),
                    data_type: SqlDataType::String,
                    nullable: false,
                    is_primary_key: true,
                    default: None,
                    raw_type: None,
                    int_width: None,
                    float_width: None,
                });
            let mut columns = vec![pk_col];
            // Add tracked fields from catalog.
            for (name, type_str) in &stored.fields {
                if name.eq_ignore_ascii_case(&pk_name) {
                    continue;
                }
                columns.push(declared_column_info(name, type_str));
            }
            (EngineType::DocumentSchemaless, columns, Some(pk_name))
        }

        CollectionType::KeyValue(config) => {
            let columns = config
                .schema
                .columns
                .iter()
                .map(schema_column_info)
                .collect();
            let pk = config
                .schema
                .columns
                .iter()
                .find(|c| c.primary_key)
                .map(|c| c.name.clone())
                .or_else(|| Some("key".into()));
            (EngineType::KeyValue, columns, pk)
        }

        CollectionType::Columnar(profile) => {
            let engine = if profile.is_timeseries() {
                EngineType::Timeseries
            } else if profile.is_spatial() {
                EngineType::Spatial
            } else {
                EngineType::Columnar
            };
            let pk_name = crate::control::planner::sql_plan_convert::dml::DEFAULT_IDENTITY_COLUMN;
            // If the DDL declared its own `id` field, the synthetic primary key
            // adopts that declared type and is client-supplied — an explicit
            // `id INT PRIMARY KEY` must stay INT rather than being dropped in
            // favor of a String surrogate (which would make every insert fail a
            // type check). With no declared `id`, synthesize a UUID_V7 String
            // surrogate primary key.
            //
            // The column list is the storage order `build_columnar_schema`
            // lays out. The declared fields keep DDL order, a declared `id`
            // included. A synthesized `id` comes first.
            // A second field that differs from `id` only in case adds no
            // column: the collection carries one key.
            //
            // Storage keys the rows by the declared PRIMARY KEY when the DDL
            // names one. A declared `sku` key stores no `id` column, so none
            // is synthesized here.
            let keyed = !profile.is_timeseries();
            // A declared key, one column or a composite, is stored as the
            // declared columns. With none, the key is `id`.
            let listed = |identity: &str| {
                stored
                    .fields
                    .iter()
                    .any(|(name, _)| name.eq_ignore_ascii_case(identity))
            };
            let declared_pk = if stored.declared_primary_key.is_empty() {
                listed(pk_name)
            } else {
                stored.declared_primary_key.iter().all(|key| listed(key))
            };
            let mut columns = Vec::with_capacity(stored.fields.len() + 1);
            if keyed && !declared_pk {
                columns.push(columnar_key_column(pk_name, None));
            }
            let mut key_placed = false;
            for (name, type_str) in &stored.fields {
                if !stored.declared_primary_key.is_empty() {
                    if keyed
                        && stored
                            .declared_primary_key
                            .iter()
                            .any(|key| key.eq_ignore_ascii_case(name))
                    {
                        columns.push(columnar_key_column(name, Some(type_str.as_str())));
                    } else {
                        columns.push(declared_column_info(name, type_str));
                    }
                } else if !keyed || !name.eq_ignore_ascii_case(pk_name) {
                    columns.push(declared_column_info(name, type_str));
                } else if !key_placed {
                    columns.push(columnar_key_column(pk_name, Some(type_str.as_str())));
                    key_placed = true;
                }
            }
            let pk = if !keyed {
                None
            } else {
                match stored.declared_primary_key.as_slice() {
                    [] => Some(pk_name.into()),
                    [single] => columns
                        .iter()
                        .find(|c| c.is_primary_key && c.name.eq_ignore_ascii_case(single))
                        .map(|c| c.name.clone())
                        .or_else(|| Some(single.clone())),
                    // A composite key has no single primary-key column: every
                    // key column carries `is_primary_key = true` on `columns`,
                    // while single-column point-lookup rewrites (`PointGet`,
                    // `extract_point_keys`) must not key on one column alone.
                    [_, _, ..] => None,
                }
            };
            (engine, columns, pk)
        }
    }
}

/// The planner-facing column a raw DDL declaration (`name`, `type_str`)
/// resolves to: its SQL type, declared numeric width, DEFAULT text, and the
/// declared text itself.
///
/// `type_str` is the text that followed the column name in the DDL, modifiers
/// included (`SMALLINT DEFAULT 5`, `TIMESTAMP TIME_KEY`). The schemaless and
/// columnar-family catalog arms read their tracked fields through this, and
/// the DDL gate checks a declared DEFAULT against the same resolution, so a
/// default is judged against exactly the type its column will carry at
/// INSERT time.
pub(crate) fn declared_column_info(name: &str, type_str: &str) -> ColumnInfo {
    let (_, is_pk, is_not_null, default) =
        nodedb_sql::ddl_ast::collection_type::parse_column_type_str_full(type_str);
    ColumnInfo {
        name: name.to_string(),
        data_type: parse_type_str(type_str),
        nullable: !is_not_null && !is_pk,
        is_primary_key: false,
        default,
        raw_type: Some(type_str.to_string()),
        int_width: IntWidth::from_declared_type(type_str),
        float_width: FloatWidth::from_declared_type(type_str),
    }
}

/// The key column of a non-timeseries columnar collection.
///
/// `declared` is the DDL text of a declared `id` column. That column keeps its
/// declared type and DEFAULT, so an `id INT PRIMARY KEY` stays INT. With no
/// declared `id`, the key is a String surrogate that defaults to `UUID_V7`.
fn columnar_key_column(name: &str, declared: Option<&str>) -> ColumnInfo {
    let (data_type, default) = match declared {
        Some(type_str) => (parse_type_str(type_str), declared_default(type_str)),
        None => (SqlDataType::String, Some("UUID_V7".into())),
    };
    ColumnInfo {
        name: name.to_string(),
        data_type,
        nullable: false,
        is_primary_key: true,
        default,
        raw_type: declared.map(str::to_string),
        int_width: declared.and_then(IntWidth::from_declared_type),
        float_width: declared.and_then(FloatWidth::from_declared_type),
    }
}

/// Extract the `DEFAULT <expr>` clause a columnar-family column declared.
///
/// The columnar catalog stores each column as the raw DDL type string with its
/// modifiers still attached, so the default has to be recovered from that text.
/// It goes through the SAME parser the strict-document and key-value schema
/// builders use, so `DEFAULT concat('a', 'b')` delimits identically on every
/// engine rather than each one guessing where the expression ends.
fn declared_default(type_str: &str) -> Option<String> {
    let (_, _, _, default_expr) =
        nodedb_sql::ddl_ast::collection_type::parse_column_type_str_full(type_str);
    default_expr
}

/// The planner-facing column a typed strict or KV schema column is.
///
/// The declared numeric width comes from the schema column, the width the
/// Data Plane enforces on write. An absent width is the widest wire type of
/// its family (`BIGINT` / `double precision`).
fn schema_column_info(column: &nodedb_types::columnar::ColumnDef) -> ColumnInfo {
    ColumnInfo {
        name: column.name.clone(),
        data_type: convert_column_type(&column.column_type),
        nullable: column.nullable,
        is_primary_key: column.primary_key,
        default: column.default.clone(),
        raw_type: matches!(
            column.column_type,
            nodedb_types::columnar::ColumnType::Array
        )
        .then(|| "ARRAY".to_string()),
        int_width: column.int_width,
        float_width: column.float_width,
    }
}

fn convert_column_type(ct: &nodedb_types::columnar::ColumnType) -> SqlDataType {
    use nodedb_types::columnar::ColumnType;
    match ct {
        ColumnType::Int64 => SqlDataType::Int64,
        ColumnType::Float64 => SqlDataType::Float64,
        ColumnType::String => SqlDataType::String,
        ColumnType::Bool => SqlDataType::Bool,
        ColumnType::Bytes => SqlDataType::Bytes,
        // A structured column reads back as its JSON text.
        ColumnType::Json
        | ColumnType::Array
        | ColumnType::Set
        | ColumnType::Range
        | ColumnType::Record => SqlDataType::Json,
        ColumnType::Geometry => SqlDataType::Geometry,
        ColumnType::Timestamp | ColumnType::SystemTimestamp => SqlDataType::Timestamp,
        ColumnType::Timestamptz => SqlDataType::Timestamptz,
        ColumnType::Decimal(typmod) => SqlDataType::Decimal(*typmod),
        ColumnType::Uuid => SqlDataType::Uuid,
        ColumnType::Ulid | ColumnType::Regex | ColumnType::SparseVector => SqlDataType::String,
        ColumnType::Duration => SqlDataType::Duration,
        ColumnType::Vector(dim) => SqlDataType::Vector(*dim as usize),
        // ColumnType is #[non_exhaustive]; unknown types surface as Bytes
        // until the planner learns about them.
        _ => SqlDataType::Bytes,
    }
}

/// Resolve the declared SQL type of a catalog `fields` entry.
///
/// The catalog records the raw DDL text that followed the column name, so an
/// entry reads `INT DEFAULT 5` or `INT NOT NULL`, not `INT`.
/// [`nodedb_types::columnar::ColumnType::from_declared_type`] is the single
/// classifier both planes resolve that text through, so a trailing modifier
/// never changes the resolved type and the Data Plane cannot disagree about
/// which columns carry an instant.
///
/// A token that names no known type resolves to `SqlDataType::String`, the
/// widest rendering a catalog column can fall back to.
fn parse_type_str(s: &str) -> SqlDataType {
    // `any` is a field with no declared type: an untyped `DEFINE FIELD`, or
    // a field a schemaless insert named. It carries no plan-time type.
    if nodedb_types::columnar::is_untyped_declared_type(s) {
        return SqlDataType::Unknown;
    }
    match nodedb_types::columnar::ColumnType::from_declared_type(s) {
        Some(declared) => declared_column_type_to_sql(declared),
        None => SqlDataType::String,
    }
}

/// Map a declared column type onto the SQL type a `fields` column advertises.
///
/// Every type whose declared spelling and whose resolved strict/kv schema
/// type advertise the same SQL type defers to [`convert_column_type`], so the
/// two mappings cannot drift. The arms above that tail are the exceptions: a
/// schemaless or columnar-family column stores these as the text the client
/// wrote, not in the strict engine's binary encoding, so it renders as text.
fn declared_column_type_to_sql(declared: nodedb_types::columnar::ColumnType) -> SqlDataType {
    use nodedb_types::columnar::ColumnType;
    match declared {
        // A declared TIMESTAMPTZ column reads back in the naive timestamp
        // shape these engines store, so it advertises OID 1114.
        ColumnType::Timestamptz => SqlDataType::Timestamp,
        // Bitemporal system time is engine-assigned and renders as text.
        ColumnType::SystemTimestamp => SqlDataType::String,
        // Stored as the client's own text: WKT geometry, JSON text, a vector
        // or duration literal, and the collection literals.
        ColumnType::Geometry
        | ColumnType::Json
        | ColumnType::Vector(_)
        | ColumnType::Duration
        | ColumnType::Array
        | ColumnType::Set
        | ColumnType::Range
        | ColumnType::Record => SqlDataType::String,
        other => convert_column_type(&other),
    }
}

#[cfg(test)]
#[path = "type_convert_tests.rs"]
mod tests;
