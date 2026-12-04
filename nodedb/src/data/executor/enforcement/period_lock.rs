// SPDX-License-Identifier: BUSL-1.1

//! Period lock enforcement: reject writes to rows in closed/locked fiscal periods.
//!
//! On each write (INSERT, UPDATE, DELETE), extracts the period column value from
//! the document, looks up the period status in the reference collection, and
//! rejects the write if the status is not in the allowed set.

use crate::bridge::envelope::ErrorCode;
use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::doc_format;
use crate::engine::document::store::CollectionConfig;
use nodedb_physical::physical_plan::{
    PeriodLockConfig, ResolvedSumTarget, StorageMode, resolved_sum_surrogate,
};
use nodedb_types::columnar::StrictSchema;
use nodedb_types::{DatabaseId, QualifiedCollection, StorageKey, TenantId};

/// Reads the current stored body of one row of a named reference collection.
pub type RefRowReader<'a> = dyn Fn(&str, &StorageKey) -> crate::Result<Option<Vec<u8>>> + 'a;

/// Format of the gated document image passed into [`CoreLoop::check_period_lock_at`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::data::executor) enum PeriodDocEncoding {
    /// Raw incoming MessagePack/JSON body (`PUT`, `INSERT`, `UPSERT`).
    IncomingMsgpack,
    /// Row as stored on disk (Binary Tuple for `document_strict`).
    Stored,
    /// Post-image encoded under the active/install schema (`UPDATE`).
    Installed,
}

/// How a period-lock check judges one write.
#[derive(Clone, Copy)]
pub(in crate::data::executor) struct PeriodCheck<'a> {
    /// `(target collection, join-key value)` to target row surrogate,
    /// resolved on the Control Plane at plan time.
    pub(in crate::data::executor) resolved: &'a [ResolvedSumTarget],
    /// Whether the check reads the reference row's status. `false` checks
    /// only that the plan resolved the write's period to a reference row.
    pub(in crate::data::executor) read_row: bool,
}

impl<'a> PeriodCheck<'a> {
    /// A check that reads the reference row as this core stores it now.
    pub(in crate::data::executor) fn live(resolved: &'a [ResolvedSumTarget]) -> Self {
        Self {
            resolved,
            read_row: true,
        }
    }
}

fn strict_schema_of(config: &CollectionConfig) -> Option<&StrictSchema> {
    match &config.storage_mode {
        StorageMode::Strict { schema } => Some(schema),
        StorageMode::Schemaless => None,
    }
}

impl CoreLoop {
    fn period_doc_schema(
        &self,
        database_id: u64,
        tid: u64,
        collection: &str,
        doc_encoding: PeriodDocEncoding,
    ) -> Result<Option<&StrictSchema>, ErrorCode> {
        match doc_encoding {
            PeriodDocEncoding::IncomingMsgpack => Ok(None),
            PeriodDocEncoding::Stored => Ok(self
                .doc_config(database_id, tid, collection)
                .and_then(strict_schema_of)),
            PeriodDocEncoding::Installed => Ok(self
                .install_doc_config_of(DatabaseId::new(database_id), TenantId::new(tid), collection)
                .map_err(|e| ErrorCode::from(crate::Error::from(e)))?
                .and_then(strict_schema_of)),
        }
    }

    /// Judge one write as `check` specifies. When `check.read_row` is `false`,
    /// the verdict depends only on the document and its resolved targets.
    #[allow(clippy::too_many_arguments)]
    pub(in crate::data::executor) fn check_period_lock_as(
        &self,
        database_id: u64,
        tid: u64,
        collection: &str,
        doc_bytes: &[u8],
        doc_encoding: PeriodDocEncoding,
        config: &PeriodLockConfig,
        check: PeriodCheck<'_>,
    ) -> Result<(), ErrorCode> {
        if check.read_row {
            return self.check_period_lock_at(
                database_id,
                tid,
                collection,
                doc_bytes,
                doc_encoding,
                config,
                check.resolved,
            );
        }
        let doc_schema = self.period_doc_schema(database_id, tid, collection, doc_encoding)?;
        period_reference_surrogate(collection, doc_bytes, doc_schema, config, check.resolved)
            .map(|_| ())
    }

    /// [`check_period_lock_with_schemas`] with the reference row read at its
    /// current version and storage-mode-aware decoding for both the gated row
    /// and the reference row (supporting `document_strict` Binary Tuples).
    #[allow(clippy::too_many_arguments)]
    pub(in crate::data::executor) fn check_period_lock_at(
        &self,
        database_id: u64,
        tid: u64,
        collection: &str,
        doc_bytes: &[u8],
        doc_encoding: PeriodDocEncoding,
        config: &PeriodLockConfig,
        resolved_targets: &[ResolvedSumTarget],
    ) -> Result<(), ErrorCode> {
        let doc_schema = self.period_doc_schema(database_id, tid, collection, doc_encoding)?;
        let ref_collection =
            QualifiedCollection::new(DatabaseId::new(database_id), &config.ref_table);
        let ref_schema = self
            .doc_config(database_id, tid, ref_collection.as_str())
            .and_then(strict_schema_of);
        check_period_lock_with_schemas(
            &|_ref_table: &str, key: &StorageKey| {
                self.current_row_body(database_id, tid, ref_collection.as_str(), key)
            },
            collection,
            doc_bytes,
            doc_schema,
            ref_schema,
            config,
            resolved_targets,
        )
    }
}

/// Check whether a write is allowed given the period lock configuration.
///
/// Decodes both `doc_bytes` and the reference row as MessagePack/JSON. Call
/// [`check_period_lock_with_schemas`] when either collection may use
/// `document_strict` Binary Tuple storage.
pub fn check_period_lock(
    read_ref_row: &RefRowReader<'_>,
    collection: &str,
    doc_bytes: &[u8],
    config: &PeriodLockConfig,
    resolved_targets: &[ResolvedSumTarget],
) -> Result<(), ErrorCode> {
    check_period_lock_with_schemas(
        read_ref_row,
        collection,
        doc_bytes,
        None,
        None,
        config,
        resolved_targets,
    )
}

/// Check whether a write is allowed given the period lock configuration, with
/// optional [`StrictSchema`] decoders for `document_strict` gated or reference
/// collections.
///
/// `doc_bytes` is the document being written (`INSERT`/`UPDATE`) or the stored
/// document (`DELETE`/pre-`UPDATE`). The period column value is extracted from
/// `doc_bytes` and resolved to the reference collection's row through
/// `resolved_targets`.
pub fn check_period_lock_with_schemas(
    read_ref_row: &RefRowReader<'_>,
    collection: &str,
    doc_bytes: &[u8],
    doc_schema: Option<&StrictSchema>,
    ref_schema: Option<&StrictSchema>,
    config: &PeriodLockConfig,
    resolved_targets: &[ResolvedSumTarget],
) -> Result<(), ErrorCode> {
    let Some(surrogate) =
        period_reference_surrogate(collection, doc_bytes, doc_schema, config, resolved_targets)?
    else {
        return Ok(());
    };
    let ref_bytes = match read_ref_row(&config.ref_table, &StorageKey::for_surrogate(surrogate)) {
        Ok(Some(bytes)) => bytes,
        Ok(None) => {
            // Period key not found in reference table — reject (unknown period).
            return Err(ErrorCode::PeriodLocked {
                collection: collection.to_string(),
            });
        }
        Err(e) => {
            return Err(ErrorCode::Internal {
                detail: format!("period lock: failed to read {}: {e}", config.ref_table),
            });
        }
    };

    // Extract the status value from the reference document.
    let Some(status) = extract_field_string_for(
        &ref_bytes,
        ref_schema,
        &config.status_column,
        "period-lock reference row",
    )?
    else {
        // The reference row exists but does not carry the configured
        // `status_column` — a misconfigured column name, refused as a
        // config error rather than admitted or treated as locked.
        return Err(ErrorCode::PeriodLockMisconfigured {
            collection: collection.to_string(),
            ref_table: config.ref_table.clone(),
            status_column: config.status_column.clone(),
            row_identity: StorageKey::for_surrogate(surrogate)
                .to_identity()
                .to_string(),
        });
    };

    // Check if the status is in the allowed set.
    if config
        .allowed_statuses
        .iter()
        .any(|s| s.eq_ignore_ascii_case(&status))
    {
        Ok(())
    } else {
        Err(ErrorCode::PeriodLocked {
            collection: collection.to_string(),
        })
    }
}

/// The reference row surrogate a write's period resolves to, or `None` when the
/// document has no period column (or NULL). Refuses an unmapped period value.
fn period_reference_surrogate(
    collection: &str,
    doc_bytes: &[u8],
    doc_schema: Option<&StrictSchema>,
    config: &PeriodLockConfig,
    resolved_targets: &[ResolvedSumTarget],
) -> Result<Option<nodedb_types::Surrogate>, ErrorCode> {
    let Some(period_key) = extract_field_string_for(
        doc_bytes,
        doc_schema,
        &config.period_column,
        "period-locked document",
    )?
    else {
        return Ok(None);
    };
    resolved_sum_surrogate(resolved_targets, &config.ref_table, &period_key)
        .map(Some)
        .ok_or_else(|| ErrorCode::PeriodLocked {
            collection: collection.to_string(),
        })
}

/// Extract a string field value from a native document (MessagePack/JSON when
/// `strict_schema` is `None`, Binary Tuple when `Some`).
fn extract_field_string_for(
    bytes: &[u8],
    strict_schema: Option<&StrictSchema>,
    field_name: &str,
    context: &str,
) -> Result<Option<String>, ErrorCode> {
    let doc = doc_format::decode_typed_document_or_binary_tuple(bytes, strict_schema, context)
        .map_err(ErrorCode::from)?;
    let Some(value) = doc.get(field_name) else {
        return Ok(None);
    };
    Ok(match value {
        nodedb_types::Value::String(value)
        | nodedb_types::Value::Uuid(value)
        | nodedb_types::Value::Ulid(value)
        | nodedb_types::Value::Regex(value) => Some(value.clone()),
        _ => None,
    })
}

#[cfg(test)]
fn extract_field_string(bytes: &[u8], field_name: &str) -> Option<String> {
    extract_field_string_for(bytes, None, field_name, "test document")
        .ok()
        .flatten()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::engine::sparse::btree::SparseEngine;
    use nodedb_types::Surrogate;
    use nodedb_types::columnar::ColumnDef;

    #[test]
    fn tagged_period_fields_use_the_same_string_values() {
        let fields = std::collections::HashMap::from([(
            "period".into(),
            nodedb_types::Value::String("2026-03".into()),
        )]);
        let bytes = zerompk::to_msgpack_vec(&nodedb_types::Value::Object(fields)).unwrap();
        assert_eq!(
            extract_field_string(&bytes, "period"),
            Some("2026-03".into())
        );
    }

    /// Reads a reference row's current version from `sparse`.
    fn reader(
        sparse: &SparseEngine,
    ) -> impl Fn(&str, &StorageKey) -> crate::Result<Option<Vec<u8>>> + '_ {
        move |table: &str, key: &StorageKey| sparse.get(DB, TID, table, key)
    }

    fn make_config(allowed: &[&str]) -> PeriodLockConfig {
        PeriodLockConfig {
            period_column: "fiscal_period".into(),
            ref_table: "fiscal_periods".into(),
            ref_pk: "period_key".into(),
            status_column: "status".into(),
            allowed_statuses: allowed.iter().map(|s| s.to_string()).collect(),
        }
    }

    #[test]
    fn extract_field_from_json() {
        let doc = serde_json::json!({"fiscal_period": "2026-03", "amount": 100});
        let bytes = serde_json::to_vec(&doc).unwrap();
        assert_eq!(
            extract_field_string(&bytes, "fiscal_period"),
            Some("2026-03".into())
        );
    }

    #[test]
    fn extract_field_from_msgpack() {
        let doc = serde_json::json!({"fiscal_period": "2026-04", "status": "OPEN"});
        let bytes = nodedb_types::json_to_msgpack(&doc).unwrap();
        assert_eq!(
            extract_field_string(&bytes, "fiscal_period"),
            Some("2026-04".into())
        );
        assert_eq!(extract_field_string(&bytes, "status"), Some("OPEN".into()));
    }

    #[test]
    fn missing_field_returns_none() {
        let doc = serde_json::json!({"amount": 100});
        let bytes = serde_json::to_vec(&doc).unwrap();
        assert_eq!(extract_field_string(&bytes, "fiscal_period"), None);
    }

    #[test]
    fn allowed_status_check() {
        let config = make_config(&["OPEN", "ADJUSTING"]);
        assert!(
            config
                .allowed_statuses
                .iter()
                .any(|s| s.eq_ignore_ascii_case("OPEN"))
        );
        assert!(
            config
                .allowed_statuses
                .iter()
                .any(|s| s.eq_ignore_ascii_case("adjusting"))
        );
        assert!(
            !config
                .allowed_statuses
                .iter()
                .any(|s| s.eq_ignore_ascii_case("CLOSED"))
        );
    }

    const DB: u64 = 0;
    const TID: u64 = 1;
    const REF_TABLE: &str = "fiscal_periods";
    const REF_ROW: Surrogate = Surrogate(9001);

    fn open_sparse(dir: &std::path::Path) -> SparseEngine {
        SparseEngine::open(&dir.join("sparse.redb")).expect("open sparse engine")
    }

    /// Seed the reference row through the surrogate a resolved target names —
    /// never a bare string key. A bare-string seed is exactly the shape that
    /// let the pre-fix lookup APPEAR to work while never matching a real row.
    fn seed_ref_row(sparse: &SparseEngine, status: &str) {
        let doc = serde_json::json!({"period_key": "2024-Q1", "status": status});
        sparse
            .put(
                DB,
                TID,
                REF_TABLE,
                &StorageKey::for_surrogate(REF_ROW),
                &nodedb_types::json_to_msgpack(&doc).unwrap(),
                1,
            )
            .expect("seed reference row");
    }

    fn resolved(period_key: &str) -> Vec<ResolvedSumTarget> {
        vec![ResolvedSumTarget::new(REF_TABLE, period_key, REF_ROW)]
    }

    fn entry(period: &str) -> Vec<u8> {
        nodedb_types::json_to_msgpack(&serde_json::json!({"fiscal_period": period})).unwrap()
    }

    #[test]
    fn a_resolved_open_period_admits_the_write() {
        let dir = tempfile::tempdir().expect("tempdir");
        let sparse = open_sparse(dir.path());
        seed_ref_row(&sparse, "OPEN");
        let config = make_config(&["OPEN", "ADJUSTING"]);

        assert!(
            check_period_lock(
                &reader(&sparse),
                "journal_entries",
                &entry("2024-Q1"),
                &config,
                &resolved("2024-Q1"),
            )
            .is_ok()
        );
    }

    #[test]
    fn a_resolved_closed_period_refuses_the_write() {
        let dir = tempfile::tempdir().expect("tempdir");
        let sparse = open_sparse(dir.path());
        seed_ref_row(&sparse, "CLOSED");
        let config = make_config(&["OPEN", "ADJUSTING"]);

        let err = check_period_lock(
            &reader(&sparse),
            "journal_entries",
            &entry("2024-Q1"),
            &config,
            &resolved("2024-Q1"),
        )
        .expect_err("a closed period must refuse the write");
        assert!(matches!(err, ErrorCode::PeriodLocked { .. }));
    }

    /// A period value with no entry in `resolved_targets` names no reference
    /// row — an unknown period, refused exactly like a closed one.
    #[test]
    fn an_unresolved_period_refuses_the_write() {
        let dir = tempfile::tempdir().expect("tempdir");
        let sparse = open_sparse(dir.path());
        seed_ref_row(&sparse, "OPEN");
        let config = make_config(&["OPEN", "ADJUSTING"]);

        let err = check_period_lock(
            &reader(&sparse),
            "journal_entries",
            &entry("2024-Q1"),
            &config,
            &[],
        )
        .expect_err("an unresolved period must refuse the write");
        assert!(matches!(err, ErrorCode::PeriodLocked { .. }));
    }

    /// A reference row that exists but is missing the configured
    /// `status_column` names a misconfigured column, not a locked period —
    /// a typo in `status_column` must not silently refuse every write.
    #[test]
    fn a_reference_row_missing_the_status_column_is_a_config_error() {
        let dir = tempfile::tempdir().expect("tempdir");
        let sparse = open_sparse(dir.path());
        let doc = serde_json::json!({"period_key": "2024-Q1"});
        sparse
            .put(
                DB,
                TID,
                REF_TABLE,
                &StorageKey::for_surrogate(REF_ROW),
                &nodedb_types::json_to_msgpack(&doc).unwrap(),
                1,
            )
            .expect("seed reference row without a status column");
        let config = make_config(&["OPEN", "ADJUSTING"]);

        let err = check_period_lock(
            &reader(&sparse),
            "journal_entries",
            &entry("2024-Q1"),
            &config,
            &resolved("2024-Q1"),
        )
        .expect_err("a missing status column must refuse as a config error");
        match err {
            ErrorCode::PeriodLockMisconfigured {
                collection,
                ref_table,
                status_column,
                ..
            } => {
                assert_eq!(collection, "journal_entries");
                assert_eq!(ref_table, REF_TABLE);
                assert_eq!(status_column, "status");
            }
            other => panic!("expected PeriodLockMisconfigured, got {other:?}"),
        }
    }

    /// A document with no period column at all is not subject to the lock —
    /// a schemaless collection may carry rows the lock never gates.
    #[test]
    fn a_missing_period_column_admits_the_write() {
        let dir = tempfile::tempdir().expect("tempdir");
        let sparse = open_sparse(dir.path());
        let config = make_config(&["OPEN"]);
        let doc = nodedb_types::json_to_msgpack(&serde_json::json!({"amount": 100})).unwrap();

        assert!(check_period_lock(&reader(&sparse), "journal_entries", &doc, &config, &[]).is_ok());
    }

    fn strict_entries_schema() -> StrictSchema {
        StrictSchema {
            columns: vec![
                ColumnDef::required("id", nodedb_types::columnar::ColumnType::String)
                    .with_primary_key(),
                ColumnDef::nullable("fiscal_period", nodedb_types::columnar::ColumnType::String),
                ColumnDef::required("amount", nodedb_types::columnar::ColumnType::Int64),
            ],
            version: 1,
            dropped_columns: Vec::new(),
            bitemporal: false,
        }
    }

    fn strict_ref_schema() -> StrictSchema {
        StrictSchema {
            columns: vec![
                ColumnDef::required("period_key", nodedb_types::columnar::ColumnType::String)
                    .with_primary_key(),
                ColumnDef::required("status", nodedb_types::columnar::ColumnType::String),
            ],
            version: 1,
            dropped_columns: Vec::new(),
            bitemporal: false,
        }
    }

    fn encode_strict_entry(schema: &StrictSchema, period: Option<&str>) -> Vec<u8> {
        let mut fields = std::collections::HashMap::from([
            ("id".to_string(), nodedb_types::Value::String("e1".into())),
            ("amount".to_string(), nodedb_types::Value::Integer(100)),
        ]);
        fields.insert(
            "fiscal_period".to_string(),
            match period {
                Some(p) => nodedb_types::Value::String(p.to_string()),
                None => nodedb_types::Value::Null,
            },
        );
        crate::data::executor::strict_format::value_to_binary_tuple(
            &nodedb_types::Value::Object(fields),
            schema,
            "journal_entries",
        )
        .expect("encode strict gated entry")
    }

    fn encode_strict_ref(schema: &StrictSchema, status: &str) -> Vec<u8> {
        let fields = std::collections::HashMap::from([
            (
                "period_key".to_string(),
                nodedb_types::Value::String("2024-Q1".into()),
            ),
            (
                "status".to_string(),
                nodedb_types::Value::String(status.to_string()),
            ),
        ]);
        crate::data::executor::strict_format::value_to_binary_tuple(
            &nodedb_types::Value::Object(fields),
            schema,
            REF_TABLE,
        )
        .expect("encode strict ref row")
    }

    #[test]
    fn strict_gated_and_strict_ref_collections_decode_binary_tuples() {
        let dir = tempfile::tempdir().expect("tempdir");
        let sparse = open_sparse(dir.path());
        let doc_schema = strict_entries_schema();
        let ref_schema = strict_ref_schema();
        let config = make_config(&["OPEN"]);

        sparse
            .put(
                DB,
                TID,
                REF_TABLE,
                &StorageKey::for_surrogate(REF_ROW),
                &encode_strict_ref(&ref_schema, "CLOSED"),
                1,
            )
            .expect("seed closed strict ref row");

        let closed_err = check_period_lock_with_schemas(
            &reader(&sparse),
            "journal_entries",
            &encode_strict_entry(&doc_schema, Some("2024-Q1")),
            Some(&doc_schema),
            Some(&ref_schema),
            &config,
            &resolved("2024-Q1"),
        )
        .expect_err("strict Binary Tuple in a closed strict period must be refused");
        assert!(matches!(closed_err, ErrorCode::PeriodLocked { .. }));

        let null_period = check_period_lock_with_schemas(
            &reader(&sparse),
            "journal_entries",
            &encode_strict_entry(&doc_schema, None),
            Some(&doc_schema),
            Some(&ref_schema),
            &config,
            &resolved("2024-Q1"),
        );
        assert!(
            null_period.is_ok(),
            "nullable period column holding NULL must be admitted"
        );

        sparse
            .put(
                DB,
                TID,
                REF_TABLE,
                &StorageKey::for_surrogate(REF_ROW),
                &encode_strict_ref(&ref_schema, "OPEN"),
                2,
            )
            .expect("seed open strict ref row");

        let open_ok = check_period_lock_with_schemas(
            &reader(&sparse),
            "journal_entries",
            &encode_strict_entry(&doc_schema, Some("2024-Q1")),
            Some(&doc_schema),
            Some(&ref_schema),
            &config,
            &resolved("2024-Q1"),
        );
        assert!(open_ok.is_ok(), "strict open period must admit the write");
    }

    #[test]
    fn calvin_slice_skips_reference_row_read_and_refuses_unknown_period() {
        let dir = tempfile::tempdir().expect("tempdir");
        let (mut core, _tx, _rx) =
            crate::data::executor::core_loop::tests::make_core_with_dir(dir.path());
        let doc_schema = strict_entries_schema();
        let mut coll_cfg = CollectionConfig::new("journal_entries");
        coll_cfg.storage_mode = StorageMode::Strict {
            schema: doc_schema.clone(),
        };
        core.doc_configs.insert(
            (
                DatabaseId::DEFAULT,
                TenantId::new(TID),
                "journal_entries".into(),
            ),
            coll_cfg,
        );
        let config = make_config(&["OPEN"]);
        let check = PeriodCheck {
            resolved: &resolved("2024-Q1"),
            read_row: false,
        };

        // Reference row is NOT stored in this core's `sparse`, yet `read_row: false`
        // admits both msgpack puts and strict Binary Tuple deletes whose period resolved.
        let msgpack = crate::data::executor::doc_format::encode_to_msgpack(
            &serde_json::json!({ "id": "e1", "fiscal_period": "2024-Q1", "amount": 5 }),
        );
        assert!(
            core.check_period_lock_as(
                DB,
                TID,
                "journal_entries",
                &msgpack,
                PeriodDocEncoding::IncomingMsgpack,
                &config,
                check,
            )
            .is_ok()
        );
        assert!(
            core.check_period_lock_as(
                DB,
                TID,
                "journal_entries",
                &encode_strict_entry(&doc_schema, Some("2024-Q1")),
                PeriodDocEncoding::Stored,
                &config,
                check,
            )
            .is_ok()
        );

        // An unmapped period is still refused even without reading the reference store.
        let err = core
            .check_period_lock_as(
                DB,
                TID,
                "journal_entries",
                &encode_strict_entry(&doc_schema, Some("2099-Q1")),
                PeriodDocEncoding::Stored,
                &config,
                check,
            )
            .expect_err("unmapped period must be refused");
        assert!(matches!(err, ErrorCode::PeriodLocked { .. }));
    }
}
