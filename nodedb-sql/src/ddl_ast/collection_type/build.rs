// SPDX-License-Identifier: Apache-2.0

//! The `build_collection_type` entry point.
//!
//! Consumes the pre-parsed fields from the typed DDL AST and returns a
//! fully-constructed `CollectionType` plus the columnar schema columns that
//! the caller must use to populate `StoredCollection::fields`.

use crate::error::SqlError;

use super::designated::{find_geom_col, reject_reserved_columns, resolve_time_key};
use super::kv::build_kv_collection_type;
use super::strict::build_strict_schema;

/// Build a `CollectionType` from the pre-parsed DDL fields.
///
/// # Parameters
///
/// - `engine`: value of `engine=` from the WITH clause (already lowercased and
///   validated against the canonical list), or `None` for the caller's default.
/// - `columns`: `(name, type_str)` pairs from the parenthesised column list.
/// - `options`: remaining WITH clause `key=value` pairs (excluding `engine`).
/// - `bitemporal`: whether the `BITEMPORAL` modifier flag was present.
/// - `default_to_strict`: controls the `None` branch:
///   - `true`  → `None` engine maps to `document_strict` (CREATE TABLE semantics).
///   - `false` → `None` engine maps to `document_schemaless` (CREATE COLLECTION semantics).
///
/// # Returns
///
/// `(collection_type, columnar_schema_columns)`. The second element is only
/// non-empty for `columnar`, `timeseries`, and `spatial` engines; the caller
/// should use it to populate `StoredCollection::fields` when `fields` would
/// otherwise be empty.
pub fn build_collection_type(
    engine: Option<&str>,
    columns: &[(String, String)],
    options: &[(String, String)],
    bitemporal: bool,
    default_to_strict: bool,
) -> Result<(nodedb_types::CollectionType, Vec<(String, String)>), SqlError> {
    validate_collection_options(engine, options, default_to_strict)?;
    reject_duplicate_columns(columns)?;

    let opt_val = |key: &str| -> Option<String> {
        options
            .iter()
            .find(|(k, _)| k.eq_ignore_ascii_case(key))
            .map(|(_, v)| v.clone())
    };
    let is_bitemporal = bitemporal
        || opt_val("bitemporal").is_some_and(|v| {
            matches!(
                v.trim().to_ascii_lowercase().as_str(),
                "true" | "1" | "on" | "yes"
            )
        });

    match engine {
        Some("kv") => {
            // A KV collection keeps system-time versions without the flag and
            // has no valid-time columns for it to add.
            if bitemporal {
                return Err(SqlError::Unsupported {
                    detail: "a key-value collection keeps no valid time; use a \
                             document_strict collection for bitemporal data"
                        .into(),
                });
            }
            let ct = build_kv_collection_type(columns, options)?;
            Ok((ct, Vec::new()))
        }
        Some("document_strict") => {
            let schema = build_strict_schema(columns, bitemporal)?;
            Ok((nodedb_types::CollectionType::strict(schema), Vec::new()))
        }
        Some("columnar") => {
            reject_reserved_columns(columns)?;
            reject_unsupported_columnar_array_columns(columns)?;
            Ok((nodedb_types::CollectionType::columnar(), columns.to_vec()))
        }
        Some("timeseries") => {
            reject_reserved_columns(columns)?;
            // The collection type's interval is the one source a flush reads.
            // Undeclared, it is one hour. A declared one must parse.
            let partition_by = opt_val("partition_by").unwrap_or_else(|| "1h".to_string());
            nodedb_types::timeseries::PartitionInterval::parse(&partition_by).map_err(|e| {
                SqlError::DataException {
                    detail: format!("invalid partition_by '{partition_by}': {e}"),
                }
            })?;
            let time_key = resolve_time_key(columns)?;
            Ok((
                nodedb_types::CollectionType::timeseries(time_key, partition_by),
                columns.to_vec(),
            ))
        }
        Some("spatial") => {
            if is_bitemporal {
                return Err(SqlError::FeatureNotSupported {
                    detail: "bitemporal is not supported on spatial collections: spatial is an \
                             index engine and does not carry temporal columns"
                        .into(),
                });
            }
            reject_reserved_columns(columns)?;
            let geom_col = find_geom_col(columns).ok_or_else(|| SqlError::MissingField {
                field: "geometry column (GEOMETRY type or SPATIAL_INDEX modifier)".to_string(),
                context: "spatial engine".to_string(),
            })?;
            Ok((
                nodedb_types::CollectionType::spatial(geom_col),
                columns.to_vec(),
            ))
        }
        Some("document_schemaless") | Some("vector") => {
            Ok((nodedb_types::CollectionType::document(), Vec::new()))
        }
        None => {
            if default_to_strict {
                let schema = build_strict_schema(columns, bitemporal)?;
                Ok((nodedb_types::CollectionType::strict(schema), Vec::new()))
            } else {
                Ok((nodedb_types::CollectionType::document(), Vec::new()))
            }
        }
        Some(other) => Err(SqlError::Parse {
            detail: format!("internal: unhandled canonical engine '{other}'"),
        }),
    }
}

/// Reject unknown or misspelled `CREATE COLLECTION ... WITH (...)` keys.
///
/// The allowed set per engine matches every option reader in `nodedb-sql` and
/// `nodedb`. On `timeseries`, `retention` is rejected with a message pointing
/// to `CREATE RETENTION POLICY` so users never assume an ignored option expires
/// rows.
fn validate_collection_options(
    engine: Option<&str>,
    options: &[(String, String)],
    default_to_strict: bool,
) -> Result<(), SqlError> {
    const DOCUMENT_KEYS: &[&str] = &[
        "bitemporal",
        "crdt",
        "primary",
        "vector_field",
        "dim",
        "quantization",
        "m",
        "ef_construction",
        "metric",
        "storage_dtype",
        "payload_indexes",
    ];
    const VECTOR_KEYS: &[&str] = &[
        "crdt",
        "primary",
        "vector_field",
        "dim",
        "quantization",
        "m",
        "ef_construction",
        "metric",
        "storage_dtype",
        "payload_indexes",
    ];
    const KV_KEYS: &[&str] = &["ttl", "capacity", "primary"];
    const TIMESERIES_KEYS: &[&str] = &["bitemporal", "partition_by", "primary"];
    const COLUMNAR_KEYS: &[&str] = &["bitemporal", "primary"];
    const SPATIAL_KEYS: &[&str] = &["bitemporal", "primary"];

    let effective_engine = engine.unwrap_or(if default_to_strict {
        "document_strict"
    } else {
        "document_schemaless"
    });
    let allowed: &[&str] = match effective_engine {
        "document_schemaless" | "document_strict" => DOCUMENT_KEYS,
        "vector" => VECTOR_KEYS,
        "kv" => KV_KEYS,
        "timeseries" => TIMESERIES_KEYS,
        "columnar" => COLUMNAR_KEYS,
        "spatial" => SPATIAL_KEYS,
        other => {
            return Err(SqlError::Parse {
                detail: format!("internal: unhandled canonical engine '{other}'"),
            });
        }
    };

    for (key, _) in options {
        if key.eq_ignore_ascii_case("engine")
            || key.eq_ignore_ascii_case("append_only")
            || key.eq_ignore_ascii_case("hash_chain")
            || key.eq_ignore_ascii_case("signed_deltas")
        {
            continue;
        }
        if effective_engine == "timeseries" && key.eq_ignore_ascii_case("retention") {
            return Err(SqlError::Parse {
                detail: "WITH (retention=...) is not supported on timeseries collections; \
                         use CREATE RETENTION POLICY <name> ON <collection> (RAW RETAIN '...')"
                    .to_string(),
            });
        }
        if !allowed.iter().any(|k| k.eq_ignore_ascii_case(key)) {
            return Err(SqlError::Parse {
                detail: format!(
                    "unknown WITH option '{key}' for engine '{effective_engine}'; allowed options: {}",
                    allowed.join(", ")
                ),
            });
        }
    }
    Ok(())
}

/// Reject `<T>[]` and `<T> ARRAY` column declarations on columnar collections,
/// where typed SQL arrays are not supported and would otherwise downgrade to text.
fn reject_unsupported_columnar_array_columns(columns: &[(String, String)]) -> Result<(), SqlError> {
    for (name, type_str) in columns {
        let (bare, _, _, _) = super::type_str::parse_column_type_str_full(type_str);
        if declares_array_of(type_str, &bare) {
            return Err(SqlError::FeatureNotSupported {
                detail: format!(
                    "column '{name}': array column type '{type_str}' is not supported on columnar collections"
                ),
            });
        }
    }
    Ok(())
}

/// Whether `type_str` declares an array of its first type word `bare`.
fn declares_array_of(type_str: &str, bare: &str) -> bool {
    let next = type_str
        .split_whitespace()
        .nth(1)
        .unwrap_or("")
        .to_ascii_uppercase();
    let after_typmod = bare.contains('(')
        && type_str
            .split_once(')')
            .is_some_and(|(_, rest)| rest.trim_start().starts_with('['));
    bare.ends_with(']')
        || next.starts_with('[')
        || next == "ARRAY"
        || next.starts_with("ARRAY[")
        || after_typmod
}

/// Reject duplicate column names in a `CREATE COLLECTION` / `CREATE TABLE`
/// column list regardless of engine. Unquoted names are already folded by the
/// parser, so exact comparison distinguishes `"A"` from `a`.
fn reject_duplicate_columns(columns: &[(String, String)]) -> Result<(), SqlError> {
    let mut seen = std::collections::HashSet::with_capacity(columns.len());
    for (name, _) in columns {
        if !seen.insert(name.as_str()) {
            return Err(SqlError::DuplicateColumn {
                detail: format!("column \"{name}\" specified more than once"),
            });
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn cols(pairs: &[(&str, &str)]) -> Vec<(String, String)> {
        pairs
            .iter()
            .map(|(n, t)| (n.to_string(), t.to_string()))
            .collect()
    }

    fn opts(pairs: &[(&str, &str)]) -> Vec<(String, String)> {
        pairs
            .iter()
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect()
    }

    // ── engine name → CollectionType variant ─────────────────────────────

    #[test]
    fn engine_document_schemaless() {
        let (ct, schema_cols) = build_collection_type(
            Some("document_schemaless"),
            &cols(&[("id", "BIGINT")]),
            &[],
            false,
            false,
        )
        .unwrap();
        assert!(matches!(
            ct,
            nodedb_types::CollectionType::Document(nodedb_types::DocumentMode::Schemaless)
        ));
        assert!(schema_cols.is_empty());
    }

    #[test]
    fn engine_vector_maps_to_document() {
        let (ct, _) = build_collection_type(
            Some("vector"),
            &cols(&[("emb", "VECTOR(128)")]),
            &[],
            false,
            false,
        )
        .unwrap();
        assert!(matches!(
            ct,
            nodedb_types::CollectionType::Document(nodedb_types::DocumentMode::Schemaless)
        ));
    }

    #[test]
    fn engine_document_strict_produces_strict() {
        let (ct, schema_cols) = build_collection_type(
            Some("document_strict"),
            &cols(&[("id", "BIGINT"), ("name", "TEXT")]),
            &[],
            false,
            false,
        )
        .unwrap();
        assert!(matches!(
            ct,
            nodedb_types::CollectionType::Document(nodedb_types::DocumentMode::Strict(_))
        ));
        assert!(schema_cols.is_empty());
    }

    #[test]
    fn engine_strict_requires_columns() {
        let err =
            build_collection_type(Some("document_strict"), &[], &[], false, false).unwrap_err();
        assert!(err.to_string().contains("at least one column"), "{err}");
    }

    #[test]
    fn engine_columnar_returns_schema_cols() {
        let input_cols = cols(&[("ts", "TIMESTAMP"), ("val", "FLOAT64")]);
        let (ct, schema_cols) =
            build_collection_type(Some("columnar"), &input_cols, &[], false, false).unwrap();
        assert!(matches!(ct, nodedb_types::CollectionType::Columnar(_)));
        assert_eq!(schema_cols, input_cols);
    }

    #[test]
    fn columnar_rejects_sql_array_column_types() {
        for spelling in [
            "TEXT[]",
            "TEXT []",
            "TEXT ARRAY",
            "int array[3]",
            "DECIMAL(10, 2)[]",
        ] {
            let array_cols = cols(&[("id", "INT PRIMARY KEY"), ("l", spelling)]);
            let err = build_collection_type(Some("columnar"), &array_cols, &[], false, false)
                .expect_err(spelling);
            assert!(
                matches!(err, SqlError::FeatureNotSupported { ref detail } if detail.contains(spelling)),
                "expected FeatureNotSupported for {spelling}, got {err:?}"
            );
        }
    }

    #[test]
    fn duplicate_columns_are_rejected_for_every_engine() {
        let dup = cols(&[("id", "INT PRIMARY KEY"), ("a", "INT"), ("a", "INT")]);
        let dup_ci = cols(&[("id", "INT PRIMARY KEY"), ("a", "INT"), ("A", "TEXT")]);
        for engine in [
            Some("document_schemaless"),
            Some("document_strict"),
            Some("columnar"),
            Some("kv"),
            None,
        ] {
            let err = build_collection_type(engine, &dup, &[], false, false)
                .expect_err("duplicate column must fail");
            assert!(
                matches!(err, SqlError::DuplicateColumn { ref detail } if detail.contains("specified more than once")),
                "engine={engine:?}: {err:?}"
            );
            build_collection_type(engine, &dup_ci, &[], false, false).unwrap_or_else(|e| {
                panic!("case-distinct quoted columns must be accepted for engine={engine:?}: {e:?}")
            });
        }
    }

    #[test]
    fn engine_timeseries_auto_detects_time_key() {
        let input_cols = cols(&[("ts", "TIMESTAMP"), ("val", "FLOAT64")]);
        let (ct, schema_cols) =
            build_collection_type(Some("timeseries"), &input_cols, &[], false, false).unwrap();
        assert!(matches!(ct, nodedb_types::CollectionType::Columnar(_)));
        assert_eq!(schema_cols, input_cols);
        // Verify time_key wired into the type.
        if let nodedb_types::CollectionType::Columnar(profile) = &ct {
            if let nodedb_types::ColumnarProfile::Timeseries { time_key, .. } = profile {
                assert_eq!(time_key, "ts");
            } else {
                panic!("expected Timeseries profile, got {profile:?}");
            }
        }
    }

    #[test]
    fn engine_timeseries_rejects_missing_time_key() {
        let err = build_collection_type(
            Some("timeseries"),
            &cols(&[("val", "FLOAT64")]),
            &[],
            false,
            false,
        )
        .unwrap_err();
        assert!(err.to_string().contains("time_key"), "{err}");
    }

    #[test]
    fn engine_timeseries_rejects_reserved_column_name() {
        let err = build_collection_type(
            Some("timeseries"),
            &cols(&[("ts", "TIMESTAMP TIME_KEY"), ("_ts_system", "BIGINT")]),
            &[],
            false,
            false,
        )
        .unwrap_err();
        assert!(err.to_string().contains("_ts_system"), "{err}");
    }

    #[test]
    fn engine_spatial_auto_detects_geom_col() {
        let input_cols = cols(&[("id", "BIGINT"), ("geom", "GEOMETRY")]);
        let (ct, schema_cols) =
            build_collection_type(Some("spatial"), &input_cols, &[], false, false).unwrap();
        assert!(matches!(ct, nodedb_types::CollectionType::Columnar(_)));
        assert_eq!(schema_cols, input_cols);
        if let nodedb_types::CollectionType::Columnar(profile) = &ct {
            if let nodedb_types::ColumnarProfile::Spatial {
                geometry_column, ..
            } = profile
            {
                assert_eq!(geometry_column, "geom");
            } else {
                panic!("expected Spatial profile, got {profile:?}");
            }
        }
    }

    #[test]
    fn engine_spatial_rejects_missing_geom_col() {
        let err = build_collection_type(
            Some("spatial"),
            &cols(&[("id", "BIGINT"), ("val", "FLOAT64")]),
            &[],
            false,
            false,
        )
        .unwrap_err();
        assert!(err.to_string().contains("geometry column"), "{err}");
    }

    // ── default_to_strict flag ────────────────────────────────────────────

    #[test]
    fn none_engine_default_to_strict_true() {
        let (ct, _) = build_collection_type(
            None,
            &cols(&[("id", "BIGINT"), ("name", "TEXT")]),
            &[],
            false,
            true,
        )
        .unwrap();
        assert!(matches!(
            ct,
            nodedb_types::CollectionType::Document(nodedb_types::DocumentMode::Strict(_))
        ));
    }

    #[test]
    fn none_engine_default_to_strict_false() {
        let (ct, _) =
            build_collection_type(None, &cols(&[("id", "BIGINT")]), &[], false, false).unwrap();
        assert!(matches!(
            ct,
            nodedb_types::CollectionType::Document(nodedb_types::DocumentMode::Schemaless)
        ));
    }

    #[test]
    fn bitemporal_kv_is_refused() {
        let columns = cols(&[("k", "TEXT PRIMARY KEY"), ("v", "TEXT")]);
        assert!(build_collection_type(Some("kv"), &columns, &[], false, false).is_ok());
        let err = build_collection_type(Some("kv"), &columns, &[], true, false).unwrap_err();
        assert!(err.to_string().contains("keeps no valid time"), "{err}");
    }

    // ── bitemporal flag ───────────────────────────────────────────────────

    #[test]
    fn bitemporal_flag_flows_through_strict() {
        let (ct, _) = build_collection_type(
            Some("document_strict"),
            &cols(&[("id", "BIGINT"), ("name", "TEXT")]),
            &[],
            true,
            false,
        )
        .unwrap();
        if let nodedb_types::CollectionType::Document(nodedb_types::DocumentMode::Strict(schema)) =
            &ct
        {
            assert!(schema.bitemporal, "expected bitemporal schema");
        } else {
            panic!("expected Strict variant");
        }
    }

    // ── KV engine ─────────────────────────────────────────────────────────

    #[test]
    fn kv_requires_primary_key() {
        let err = build_collection_type(
            Some("kv"),
            &cols(&[("session_id", "TEXT"), ("data", "BYTES")]),
            &[],
            false,
            false,
        )
        .unwrap_err();
        assert!(err.to_string().contains("PRIMARY KEY"), "{err}");
    }

    #[test]
    fn kv_correct_construction() {
        let (ct, schema_cols) = build_collection_type(
            Some("kv"),
            &cols(&[("session_id", "TEXT PRIMARY KEY"), ("data", "BYTES")]),
            &[],
            false,
            false,
        )
        .unwrap();
        assert!(schema_cols.is_empty());
        if let nodedb_types::CollectionType::KeyValue(config) = ct {
            let pk = config.primary_key_column().unwrap();
            assert_eq!(pk.name, "session_id");
            assert!(pk.primary_key);
        } else {
            panic!("expected KeyValue");
        }
    }

    #[test]
    fn kv_rejects_invalid_pk_type() {
        let err = build_collection_type(
            Some("kv"),
            &cols(&[("geom_key", "GEOMETRY PRIMARY KEY"), ("val", "TEXT")]),
            &[],
            false,
            false,
        )
        .unwrap_err();
        assert!(err.to_string().contains("not supported"), "{err}");
    }

    #[test]
    fn kv_capacity_option_parsed() {
        let (ct, _) = build_collection_type(
            Some("kv"),
            &cols(&[("k", "TEXT PRIMARY KEY"), ("v", "BYTES")]),
            &opts(&[("capacity", "10000")]),
            false,
            false,
        )
        .unwrap();
        if let nodedb_types::CollectionType::KeyValue(config) = ct {
            assert_eq!(config.capacity_hint, 10000);
        } else {
            panic!("expected KeyValue");
        }
    }

    #[test]
    fn kv_ttl_fixed_duration() {
        let (ct, _) = build_collection_type(
            Some("kv"),
            &cols(&[("k", "TEXT PRIMARY KEY"), ("v", "BYTES")]),
            &opts(&[("ttl", "INTERVAL '1h'")]),
            false,
            false,
        )
        .unwrap();
        if let nodedb_types::CollectionType::KeyValue(config) = ct {
            assert_eq!(
                config.ttl,
                Some(nodedb_types::KvTtlPolicy::FixedDuration {
                    duration_ms: 3_600_000
                })
            );
        } else {
            panic!("expected KeyValue");
        }
    }

    #[test]
    fn kv_ttl_field_based() {
        let (ct, _) = build_collection_type(
            Some("kv"),
            &cols(&[("k", "TEXT PRIMARY KEY"), ("last_active", "TIMESTAMP")]),
            &opts(&[("ttl", "last_active + INTERVAL '30m'")]),
            false,
            false,
        )
        .unwrap();
        if let nodedb_types::CollectionType::KeyValue(config) = ct {
            assert_eq!(
                config.ttl,
                Some(nodedb_types::KvTtlPolicy::FieldBased {
                    field: "last_active".to_string(),
                    offset_ms: 1_800_000,
                })
            );
        } else {
            panic!("expected KeyValue");
        }
    }

    #[test]
    fn spatial_rejects_bitemporal_flag_and_option() {
        let geom_cols = cols(&[("loc", "GEOMETRY"), ("name", "TEXT")]);

        let err = build_collection_type(Some("spatial"), &geom_cols, &[], true, false).unwrap_err();
        assert!(
            matches!(err, SqlError::FeatureNotSupported { .. }),
            "bitemporal flag on spatial must fail with FeatureNotSupported, got {err:?}"
        );

        for val in ["true", "TRUE", "1", "on", "yes"] {
            let err = build_collection_type(
                Some("spatial"),
                &geom_cols,
                &opts(&[("bitemporal", val)]),
                false,
                false,
            )
            .unwrap_err();
            assert!(
                matches!(err, SqlError::FeatureNotSupported { .. }),
                "bitemporal={val} on spatial must fail with FeatureNotSupported, got {err:?}"
            );
        }

        let (ct, _) = build_collection_type(
            Some("spatial"),
            &geom_cols,
            &opts(&[("bitemporal", "false")]),
            false,
            false,
        )
        .expect("bitemporal=false on spatial must succeed");
        assert!(ct.is_spatial());
    }

    #[test]
    fn rejects_unknown_and_misspelled_with_options_and_timeseries_retention() {
        let err = build_collection_type(
            None,
            &cols(&[("id", "TEXT PRIMARY KEY")]),
            &opts(&[("engin", "kv")]),
            false,
            true,
        )
        .unwrap_err();
        assert!(
            err.to_string().contains("unknown WITH option 'engin'"),
            "unexpected error: {err}"
        );

        let err = build_collection_type(
            Some("timeseries"),
            &cols(&[("ts", "TIMESTAMP TIME_KEY"), ("cpu", "FLOAT")]),
            &opts(&[("partition_by", "1h"), ("retention", "90d")]),
            false,
            false,
        )
        .unwrap_err();
        assert!(
            err.to_string().contains("CREATE RETENTION POLICY"),
            "unexpected error: {err}"
        );

        // Valid vector options including storage_dtype stay accepted.
        let (ct, _) = build_collection_type(
            Some("vector"),
            &cols(&[("id", "TEXT PRIMARY KEY"), ("emb", "VECTOR(4)")]),
            &opts(&[
                ("primary", "vector"),
                ("vector_field", "emb"),
                ("dim", "4"),
                ("storage_dtype", "f32"),
            ]),
            false,
            false,
        )
        .expect("valid vector WITH options must pass");
        assert!(matches!(
            ct,
            nodedb_types::CollectionType::Document(nodedb_types::DocumentMode::Schemaless)
        ));

        // Collection modifier flags parsed into `flags` by the WITH reader must be accepted.
        let (ct, _) = build_collection_type(
            Some("document_schemaless"),
            &cols(&[("id", "TEXT PRIMARY KEY")]),
            &opts(&[
                ("crdt", "true"),
                ("signed_deltas", "true"),
                ("append_only", "true"),
                ("hash_chain", "true"),
            ]),
            false,
            false,
        )
        .expect("valid modifier flag WITH options must pass");
        assert!(matches!(
            ct,
            nodedb_types::CollectionType::Document(nodedb_types::DocumentMode::Schemaless)
        ));
    }
}
