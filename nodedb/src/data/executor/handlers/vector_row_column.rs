// SPDX-License-Identifier: BUSL-1.1

//! The vector column of a vector-primary row.
//!
//! A vector-primary row keeps its vector on the HNSW node bound to its
//! surrogate and every other column in the sparse-store sidecar. A read of
//! the row renders both: the sidecar columns plus the vector under the
//! collection's `vector_field`. A scan, a point read and a `RETURNING`
//! clause all render the row this way, so `SELECT *`, `RETURNING *` and a
//! copy of the row (`INSERT ... SELECT`, `MERGE`) carry the vector.

use nodedb_query::scan_filter::ScanFilter;
use nodedb_types::{StorageKey, Surrogate, Value};

use crate::data::executor::core_loop::CoreLoop;
use crate::types::{DatabaseId, TenantId, TxnId};

use super::transaction::overlay::{Staged, StagedVectorRow};

/// Whether any predicate in `rls` or `filters` references `vec_field`
/// (case-insensitive, ignoring an optional leading `$.`).
pub(in crate::data::executor) fn filters_reference_vector_field(
    rls: &[ScanFilter],
    filters: &[ScanFilter],
    vec_field: &str,
) -> bool {
    let matches = |name: &str| {
        name.strip_prefix("$.")
            .unwrap_or(name)
            .eq_ignore_ascii_case(vec_field)
    };
    ScanFilter::referenced_fields(rls)
        .into_iter()
        .chain(ScanFilter::referenced_fields(filters))
        .any(|name| matches(&name))
}

/// The vector as a row value: an array of floats.
pub(in crate::data::executor) fn vector_value(vector: &[f32]) -> Value {
    Value::Array(vector.iter().map(|x| Value::Float(f64::from(*x))).collect())
}

/// The vector as a JSON array value.
pub(in crate::data::executor) fn vector_json_value(vector: &[f32]) -> serde_json::Value {
    let arr: Vec<serde_json::Value> = vector
        .iter()
        .map(|x| {
            serde_json::Number::from_f64(f64::from(*x))
                .map_or(serde_json::Value::Null, serde_json::Value::Number)
        })
        .collect();
    serde_json::Value::Array(arr)
}

/// `row`, a msgpack map, with `vector` added under `field`.
pub(in crate::data::executor) fn with_vector_column(
    row: &[u8],
    field: &str,
    vector: &[f32],
) -> crate::Result<Vec<u8>> {
    let mut value =
        nodedb_types::object_msgpack::decode_object(row).map_err(|e| crate::Error::Codec {
            detail: format!("vector-primary row decode: {e}"),
        })?;
    let Value::Object(map) = &mut value else {
        return Err(crate::Error::Internal {
            detail: "a vector-primary row is not a map".into(),
        });
    };
    map.insert(field.to_string(), vector_value(vector));
    zerompk::to_msgpack_vec(&value).map_err(|e| crate::Error::Codec {
        detail: format!("vector-primary row encode: {e}"),
    })
}

impl CoreLoop {
    /// The vector field of a vector-primary collection; `None` for every
    /// other collection.
    pub(in crate::data::executor) fn vector_primary_field(
        &self,
        database_id: u64,
        tid: u64,
        collection: &str,
    ) -> Option<String> {
        let key = (
            DatabaseId::new(database_id),
            TenantId::new(tid),
            collection.to_string(),
        );
        self.doc_configs
            .get(&key)
            .and_then(|config| config.vector_primary.as_ref())
            .map(|vp| vp.vector_field.clone())
    }

    /// The committed vector of `surrogate` in the vector-primary index of
    /// `collection`.`field`. A sidecar row is written with its node, so a row
    /// without one is an error, never a row with no vector.
    pub(in crate::data::executor) fn committed_primary_vector(
        &self,
        database_id: u64,
        tid: u64,
        collection: &str,
        field: &str,
        surrogate: Surrogate,
    ) -> crate::Result<Vec<f32>> {
        let index_key = CoreLoop::vector_index_key(database_id, tid, collection, field);
        self.vector_collections
            .get(&index_key)
            .and_then(|coll| coll.vector_for_surrogate(surrogate))
            .ok_or_else(|| crate::Error::Internal {
                detail: format!(
                    "vector-primary row {} of '{collection}' has no vector in its index",
                    StorageKey::for_surrogate(surrogate)
                ),
            })
    }

    /// The vector of `surrogate`'s row version visible at system-time
    /// ordinal `at` in the vector-primary index of `collection`.`field`.
    /// `None` reads the committed current vector. A row version visible at
    /// the cut has its node visible there too, so a row without one is an
    /// error.
    pub(in crate::data::executor) fn primary_vector_at(
        &self,
        database_id: u64,
        tid: u64,
        collection: &str,
        field: &str,
        surrogate: Surrogate,
        at: Option<i64>,
    ) -> crate::Result<Vec<f32>> {
        let Some(at) = at else {
            return self.committed_primary_vector(database_id, tid, collection, field, surrogate);
        };
        let index_key = CoreLoop::vector_index_key(database_id, tid, collection, field);
        self.vector_collections
            .get(&index_key)
            .and_then(|coll| coll.vector_for_surrogate_at(surrogate, at))
            .ok_or_else(|| crate::Error::Internal {
                detail: format!(
                    "vector-primary row {} of '{collection}' has no vector visible at \
                     system-time ordinal {at}",
                    StorageKey::for_surrogate(surrogate)
                ),
            })
    }

    /// The vector `surrogate` reads with: the staged one when `txn_id`
    /// staged a put of the row, else the vector of the version visible at
    /// `at` (the committed current one when `at` is `None`). A historical
    /// read passes no `txn_id`.
    pub(in crate::data::executor) fn current_primary_vector(
        &self,
        txn_id: Option<TxnId>,
        coll_key: &(DatabaseId, TenantId, String),
        field: &str,
        surrogate: Surrogate,
        at: Option<i64>,
    ) -> crate::Result<Vec<f32>> {
        if let Some(txn) = txn_id
            && let Some(Staged::Put(body)) = self.staged_row(txn, coll_key, surrogate.0)?
        {
            return Ok(StagedVectorRow::from_bytes(&body)?.vector);
        }
        self.primary_vector_at(
            coll_key.0.as_u64(),
            coll_key.1.as_u64(),
            &coll_key.2,
            field,
            surrogate,
            at,
        )
    }

    /// The vector field and the vector a vector-primary row version held:
    /// the node visible at the version's `system_from`, or, for a delete
    /// version, the node of the version it closes. `None` when the index
    /// keeps no such node: a purge dropped it.
    pub(in crate::data::executor) fn version_primary_vector(
        &self,
        database_id: u64,
        tid: u64,
        collection: &str,
        surrogate: Surrogate,
        system_from: i64,
    ) -> Option<(String, Vec<f32>)> {
        let field = self.vector_primary_field(database_id, tid, collection)?;
        let index_key = CoreLoop::vector_index_key(database_id, tid, collection, &field);
        let coll = self.vector_collections.get(&index_key)?;
        let vector = coll
            .vector_for_surrogate_at(surrogate, system_from)
            .or_else(|| coll.vector_for_surrogate_at(surrogate, system_from.saturating_sub(1)))?;
        Some((field, vector))
    }
}

#[cfg(test)]
#[path = "vector_row_column_tests.rs"]
mod tests;
