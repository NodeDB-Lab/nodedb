// SPDX-License-Identifier: BUSL-1.1

//! The column a raw KV body holds.
//!
//! A raw body is one value with no field name: a RESP `SET` stores it, and so
//! does SQL for a row whose one field is `value`. A read names it after the
//! collection's value column. A row policy and a `CHECK` judge the row a read
//! returns, so they name it here by the same rule. The stored bytes stay raw.

use std::borrow::Cow;

use nodedb_physical::physical_plan::{DeclaredColumn, KvOp, StorageMode};
use nodedb_query::msgpack_scan::{
    KvBodyError, KvBodyShape, RAW_BODY_FIELD, kv_body_shape, kv_body_to_row, raw_body_column,
    row_to_kv_body,
};
use nodedb_types::{CollectionType, Value};

use crate::bridge::envelope::ErrorCode;
use crate::control::security::catalog::StoredCollection;
use crate::control::server::shared::ddl::neutral::collection::doc_config_stored::declared_columns;
use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::strict_format::coerce_declared;
use crate::engine::document::store::CollectionConfig;
use crate::types::{DatabaseId, TenantId};

/// The value column of one KV collection, as a raw body holds it.
#[derive(Debug, Clone)]
pub(crate) struct KvRawColumn {
    name: String,
    /// The numeric type the column declares. `None` for any other type.
    declared: Option<DeclaredColumn>,
}

impl Default for KvRawColumn {
    fn default() -> Self {
        Self {
            name: RAW_BODY_FIELD.to_string(),
            declared: None,
        }
    }
}

impl KvRawColumn {
    /// The value column `config` declares, or the `value` field a read shows
    /// when no one column names a raw body.
    pub(in crate::data::executor) fn of(config: Option<&CollectionConfig>) -> Self {
        let Some(config) = config else {
            return Self::default();
        };
        let name = match &config.storage_mode {
            StorageMode::Strict { schema } => raw_body_column(schema).unwrap_or(RAW_BODY_FIELD),
            StorageMode::Schemaless => RAW_BODY_FIELD,
        };
        Self {
            declared: config
                .declared_columns
                .iter()
                .find(|column| column.name == name)
                .cloned(),
            name: name.to_string(),
        }
    }

    /// The value column the catalog declares for `stored`, by the rule
    /// [`Self::of`] runs.
    pub(crate) fn of_stored(stored: &StoredCollection) -> Self {
        let CollectionType::KeyValue(config) = &stored.collection_type else {
            return Self::default();
        };
        Self {
            name: raw_body_column(&config.schema)
                .unwrap_or(RAW_BODY_FIELD)
                .to_string(),
            declared: declared_columns(stored)
                .into_iter()
                .find(|column| column.raw_body),
        }
    }

    /// `body` as the row a read returns, less its key. A raw numeric body
    /// reads as the number its column stores.
    pub(in crate::data::executor) fn row_of(&self, body: &[u8]) -> Result<Value, KvBodyError> {
        let (row, shape) = kv_body_to_row(body)?;
        let Value::Object(mut row) = row else {
            return Ok(row);
        };
        if shape == KvBodyShape::Raw
            && let Some(text) = row.remove(RAW_BODY_FIELD)
        {
            // A stored body that does not fit its column keeps its text, as a
            // read shows it.
            let value = self
                .declared
                .as_ref()
                .and_then(|column| coerce_declared(&text, column).ok())
                .unwrap_or(text);
            row.insert(self.name.clone(), value);
        }
        Ok(Value::Object(row))
    }

    /// The column a raw `body` holds, when its value does not fit that
    /// column's declared type.
    pub(in crate::data::executor) fn unfit_column(&self, body: &[u8]) -> Option<&str> {
        let column = self.declared.as_ref()?;
        let (Value::Object(mut row), KvBodyShape::Raw) = kv_body_to_row(body).ok()? else {
            return None;
        };
        let text = row.remove(RAW_BODY_FIELD)?;
        coerce_declared(&text, column)
            .is_err()
            .then_some(self.name.as_str())
    }

    /// `body` with its field names: a raw body as a one-field map, any other
    /// body as it is.
    pub(crate) fn named_body<'a>(&self, body: &'a [u8]) -> Result<Cow<'a, [u8]>, KvBodyError> {
        if kv_body_shape(body) != KvBodyShape::Raw {
            return Ok(Cow::Borrowed(body));
        }
        row_to_kv_body(&self.row_of(body)?, KvBodyShape::Map).map(Cow::Owned)
    }
}

impl CoreLoop {
    /// The value column a raw body of `collection` holds.
    pub(in crate::data::executor) fn kv_raw_column(
        &self,
        database_id: u64,
        tid: u64,
        collection: &str,
    ) -> KvRawColumn {
        KvRawColumn::of(self.judged_doc_config_of(
            DatabaseId::new(database_id),
            TenantId::new(tid),
            collection,
        ))
    }

    /// Refuse a raw body no one column names: the collection declares more
    /// than one value column and none is `value`. The row would show a field
    /// the collection does not declare.
    ///
    /// Covers the writes that supply the body whole. A counter computes a raw
    /// number and stores it in any collection.
    pub(in crate::data::executor) fn refuse_unnamed_raw_body(
        &self,
        database_id: u64,
        tid: u64,
        op: &KvOp,
    ) -> Result<(), ErrorCode> {
        let is_raw = |body: &[u8]| kv_body_shape(body) == KvBodyShape::Raw;
        // A resolved write carries the body its client supplied.
        if let KvOp::ResolveWrite(inner) = op {
            return self.refuse_unnamed_raw_body(database_id, tid, inner);
        }
        let collection = match op {
            KvOp::Put {
                collection, value, ..
            }
            | KvOp::InsertIfAbsent {
                collection, value, ..
            } if is_raw(value) => collection,
            KvOp::BatchPut {
                collection,
                entries,
                ..
            } if entries.iter().any(|(_, value)| is_raw(value)) => collection,
            _ => return Ok(()),
        };
        let config = self.judged_doc_config_of(
            DatabaseId::new(database_id),
            TenantId::new(tid),
            collection.as_str(),
        );
        let Some(StorageMode::Strict { schema }) = config.map(|config| &config.storage_mode) else {
            return Ok(());
        };
        if raw_body_column(schema).is_some() {
            return Ok(());
        }
        Err(ErrorCode::DataException {
            detail: format!(
                "a bare value names no column of '{}', which declares more than one value \
                 column; write the row with HSET or a SQL INSERT that names its columns",
                collection.as_str()
            ),
        })
    }
}

#[cfg(test)]
#[path = "raw_body_tests.rs"]
mod tests;
