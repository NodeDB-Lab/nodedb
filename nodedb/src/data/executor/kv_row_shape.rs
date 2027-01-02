// SPDX-License-Identifier: BUSL-1.1

//! Per-collection KV row shaping lookup on the Data Plane.

use nodedb_physical::physical_plan::StorageMode;
use nodedb_query::msgpack_scan;

use super::core_loop::CoreLoop;
use crate::types::{DatabaseId, TenantId};

/// Owned copy of [`msgpack_scan::KvRowShape`] resolved from a core's collection config.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(in crate::data::executor) struct OwnedKvRowShape {
    pub declared_pk: Option<String>,
    pub single_value_col: Option<String>,
    /// The declared columns whose stored form can differ from their type.
    pub columns: Vec<nodedb_types::columnar::ColumnDef>,
}

impl OwnedKvRowShape {
    pub(in crate::data::executor) fn is_default(&self) -> bool {
        self.declared_pk.is_none() && self.single_value_col.is_none() && self.columns.is_empty()
    }

    pub(in crate::data::executor) fn as_shape(&self) -> msgpack_scan::KvRowShape<'_> {
        msgpack_scan::KvRowShape {
            declared_pk: self.declared_pk.as_deref(),
            single_value_col: self.single_value_col.as_deref(),
            columns: &self.columns,
        }
    }
}

/// Convert one KV entry into a `(key, msgpack)` row under `shape`.
///
/// # Errors
///
/// A native body whose row does not encode back.
pub(in crate::data::executor) fn kv_row_to_doc_with_shape(
    key: &[u8],
    value: &[u8],
    shape: msgpack_scan::KvRowShape<'_>,
) -> crate::Result<(String, Vec<u8>)> {
    let key_str = String::from_utf8_lossy(key).to_string();
    let mp = msgpack_scan::kv_row_msgpack_with_shape(&key_str, value, shape)?;
    Ok((key_str, mp))
}

impl CoreLoop {
    /// Declared primary-key alias and single-value column name for `collection`,
    /// or the default `{key, value}` shape when unregistered.
    pub(in crate::data::executor) fn kv_row_shape_of(
        &self,
        database_id: u64,
        tid: u64,
        collection: &str,
    ) -> OwnedKvRowShape {
        let Some(config) =
            self.judged_doc_config_of(DatabaseId::new(database_id), TenantId::new(tid), collection)
        else {
            return OwnedKvRowShape::default();
        };
        match &config.storage_mode {
            StorageMode::Strict { schema } => {
                let shape = msgpack_scan::kv_row_shape_from_schema(schema);
                OwnedKvRowShape {
                    declared_pk: shape.declared_pk.map(str::to_owned),
                    single_value_col: shape.single_value_col.map(str::to_owned),
                    columns: schema
                        .columns
                        .iter()
                        .filter(|c| msgpack_scan::has_older_form(&c.column_type))
                        .cloned()
                        .collect(),
                }
            }
            StorageMode::Schemaless => OwnedKvRowShape {
                declared_pk: config
                    .declared_key
                    .as_deref()
                    .filter(|pk| *pk != "key")
                    .map(str::to_owned),
                single_value_col: None,
                columns: Vec::new(),
            },
        }
    }
}
