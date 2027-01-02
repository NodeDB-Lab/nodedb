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
        nodedb_types::Value::Integer(value) => Some(value.to_string()),
        nodedb_types::Value::Decimal(value) => {
            Some(nodedb_types::canonical_decimal_key_text(*value))
        }
        nodedb_types::Value::DateTime(dt) | nodedb_types::Value::NaiveDateTime(dt) => {
            Some(dt.to_iso8601())
        }
        nodedb_types::Value::Duration(d) => Some(d.to_string()),
        nodedb_types::Value::Bytes(bytes) => Some(format!("\\x{}", hex::encode(bytes))),
        nodedb_types::Value::Null => None,
        // No period can be read from the value, so the lock cannot be checked.
        _ => {
            return Err(ErrorCode::DataException {
                detail: format!("column '{field_name}' holds no period key"),
            });
        }
    })
}

#[cfg(test)]
fn extract_field_string(bytes: &[u8], field_name: &str) -> Option<String> {
    extract_field_string_for(bytes, None, field_name, "test document")
        .ok()
        .flatten()
}

#[cfg(test)]
#[path = "period_lock_tests.rs"]
mod tests;
