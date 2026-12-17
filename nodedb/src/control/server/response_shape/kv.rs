// SPDX-License-Identifier: BUSL-1.1

//! KV point-get / batch-get response shaping: inject the primary key(s)
//! into the stored value(s) before the protocol layer turns them into
//! SQL rows.

use std::collections::HashMap;

use crate::bridge::envelope::PhysicalPlan;
use crate::control::state::SharedState;
use crate::data::executor::response_codec::decode_payload_value;
use crate::types::TenantId;
use nodedb_physical::physical_plan::KvOp;
use nodedb_query::msgpack_scan;
use nodedb_types::{CollectionType, QualifiedCollection, Value, columnar::StrictSchema};

/// Resolve a KV collection's declared schema from `state`, when registered.
pub(crate) fn kv_schema_for_collection(
    state: &SharedState,
    tenant_id: TenantId,
    collection: &QualifiedCollection,
) -> Option<StrictSchema> {
    let raw = collection.as_str();
    let database_id = QualifiedCollection::database_of_stored(raw).ok()?;
    let bare = QualifiedCollection::bare_of_stored(raw);
    let stored = state
        .credentials
        .catalog()
        .get_collection(database_id, tenant_id.as_u64(), bare)
        .ok()??;
    match stored.collection_type {
        CollectionType::KeyValue(config) => Some(config.schema),
        _ => None,
    }
}

/// When `plan` is a KV point-get or batch-get, turn the engine's stored
/// bytes into row-shaped msgpack without catalog lookup (uses the default
/// `{key, value}` shape).
///
/// The single-key rule is `msgpack_scan::kv_row_msgpack` — the same function
/// the Data Plane's scan and `RETURNING` paths call, deliberately not a
/// second copy here. Two copies of it existed once and diverged, and every
/// scan path served `value: 118` for a stored `"v1"` until they were merged.
///
/// `KvOp::BatchGet` gets its own arm: `execute_kv_batch_get` (Data Plane)
/// emits a bare msgpack array of per-key results (base64 `value` string,
/// or `null` for a missing key) positionally parallel to the plan's
/// `keys` list. That array of scalars has no `key` attached, so the
/// generic row-flattener (`push_flat_rows`) would silently drop every
/// scalar element (its catch-all only forwards objects/arrays). Zip the
/// results with `keys` here and wrap each pair into the same `{key,
/// value}` row shape the single-key `Get` arm above produces, with a
/// missing key represented as `value: null` (matching how
/// `execute_kv_batch_get` already encodes a miss).
///
/// For every other plan, return the payload unchanged.
///
/// # Errors
///
/// A native point-get body whose row does not encode.
pub fn apply_kv_wrap(plan: &PhysicalPlan, payload: &[u8]) -> crate::Result<Vec<u8>> {
    apply_kv_wrap_with(plan, payload, !payload.is_empty(), |_| None)
}

/// Schema-aware variant of [`apply_kv_wrap`] that looks up declared primary-key
/// and single-value column names from `state` so `KvOp::Get` and `KvOp::BatchGet`
/// expose the collection's declared columns alongside `"key"`.
///
/// # Errors
///
/// A native point-get body whose row does not encode.
pub fn apply_kv_wrap_for_state(
    state: &SharedState,
    tenant_id: TenantId,
    plan: &PhysicalPlan,
    payload: &[u8],
    found: bool,
) -> crate::Result<Vec<u8>> {
    apply_kv_wrap_with(plan, payload, found, |collection| {
        kv_schema_for_collection(state, tenant_id, collection)
    })
}

fn apply_kv_wrap_with(
    plan: &PhysicalPlan,
    payload: &[u8],
    found: bool,
    schema_for: impl FnOnce(&QualifiedCollection) -> Option<StrictSchema>,
) -> crate::Result<Vec<u8>> {
    match plan {
        PhysicalPlan::Kv(KvOp::Get {
            collection, key, ..
        }) => {
            if !found {
                return Ok(Vec::new());
            }
            let schema = schema_for(collection);
            let shape = schema
                .as_ref()
                .map(msgpack_scan::kv_row_shape_from_schema)
                .unwrap_or_default();
            Ok(msgpack_scan::kv_row_msgpack_with_shape(
                &String::from_utf8_lossy(key),
                payload,
                shape,
            )?)
        }
        PhysicalPlan::Kv(KvOp::BatchGet {
            collection, keys, ..
        }) => {
            if payload.is_empty() {
                return Ok(payload.to_vec());
            }
            let schema = schema_for(collection);
            let shape = schema
                .as_ref()
                .map(msgpack_scan::kv_row_shape_from_schema)
                .unwrap_or_default();
            Ok(wrap_batch_get(keys, payload, shape.declared_pk))
        }
        _ => Ok(payload.to_vec()),
    }
}

/// Zip `KvOp::BatchGet`'s `keys` with the Data Plane's positional
/// `[value_or_null, ...]` array and wrap each pair into a `{key, value}`
/// row, msgpack-encoded so the rest of the shaping pipeline
/// (`decode_payload_value` -> `push_flat_rows`) treats it exactly like
/// any other row-array payload.
///
/// Falls back to the raw payload (rather than panicking) if the Data
/// Plane payload is not the expected JSON/msgpack array — a malformed
/// upstream payload degrades to an empty-looking shape instead of taking
/// down the connection.
fn wrap_batch_get(keys: &[Vec<u8>], payload: &[u8], declared_pk: Option<&str>) -> Vec<u8> {
    let Ok(Value::Array(values)) = decode_payload_value(payload) else {
        return payload.to_vec();
    };

    let declared_pk = declared_pk.filter(|pk| *pk != "key" && *pk != "value");
    let cap = 2 + usize::from(declared_pk.is_some());
    let rows: Vec<Value> = keys
        .iter()
        .zip(values)
        .map(|(key, value)| {
            let key_str = String::from_utf8_lossy(key).into_owned();
            let mut row = HashMap::with_capacity(cap);
            if let Some(pk) = declared_pk {
                row.insert(pk.to_string(), Value::String(key_str.clone()));
            }
            row.insert("key".to_string(), Value::String(key_str));
            row.insert("value".to_string(), value);
            Value::Object(row)
        })
        .collect();

    nodedb_types::value_to_msgpack(&Value::Array(rows)).unwrap_or_else(|_| payload.to_vec())
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Each positional result is paired with its key into a `{key, value}`
    /// row; a missing key stays `null` and the value keeps its type.
    #[test]
    fn wrap_batch_get_pairs_keys_with_positional_values() {
        let keys = vec![b"k1".to_vec(), b"k2".to_vec()];
        let payload = nodedb_types::value_to_msgpack(&Value::Array(vec![
            Value::String("dmFs".into()),
            Value::Null,
        ]))
        .expect("encode");

        let wrapped = wrap_batch_get(&keys, &payload, None);
        let Value::Array(rows) = decode_payload_value(&wrapped).expect("decode") else {
            panic!("wrapped payload must be an array");
        };
        let Value::Object(first) = &rows[0] else {
            panic!("row must be an object");
        };
        assert_eq!(first["key"], Value::String("k1".into()));
        assert_eq!(first["value"], Value::String("dmFs".into()));
        let Value::Object(second) = &rows[1] else {
            panic!("row must be an object");
        };
        assert_eq!(second["key"], Value::String("k2".into()));
        assert_eq!(second["value"], Value::Null);
    }

    /// Declared primary-key name is injected alongside `key` in BatchGet.
    #[test]
    fn wrap_batch_get_injects_declared_pk_alias() {
        let keys = vec![b"foo".to_vec()];
        let payload =
            nodedb_types::value_to_msgpack(&Value::Array(vec![Value::String("YmFy".into())]))
                .expect("encode");

        let wrapped = wrap_batch_get(&keys, &payload, Some("k"));
        let Value::Array(rows) = decode_payload_value(&wrapped).expect("decode") else {
            panic!("wrapped payload must be an array");
        };
        let Value::Object(first) = &rows[0] else {
            panic!("row must be an object");
        };
        assert_eq!(first["key"], Value::String("foo".into()));
        assert_eq!(first["k"], Value::String("foo".into()));
        assert_eq!(first["value"], Value::String("YmFy".into()));
    }

    /// A payload that is not an array passes through unchanged.
    #[test]
    fn wrap_batch_get_passes_a_non_array_payload_through() {
        let payload = nodedb_types::value_to_msgpack(&Value::Integer(1)).expect("encode");
        assert_eq!(wrap_batch_get(&[b"k".to_vec()], &payload, None), payload);
    }

    #[test]
    fn wrap_get_distinguishes_absent_from_empty_string() {
        use nodedb_physical::physical_plan::{KvOp, PhysicalPlan};
        use nodedb_types::{DatabaseId, SystemTimeScope};

        let plan = PhysicalPlan::Kv(KvOp::Get {
            collection: QualifiedCollection::new(DatabaseId::DEFAULT, "kv_coll"),
            key: b"k1".to_vec(),
            rls_filters: Vec::new(),
            surrogate_ceiling: None,
            system_time: SystemTimeScope::Current,
        });

        let absent = apply_kv_wrap_with(&plan, b"", false, |_| None).expect("absent");
        assert!(absent.is_empty());

        let present_empty = apply_kv_wrap_with(&plan, b"", true, |_| None).expect("present empty");
        let Value::Object(row) = decode_payload_value(&present_empty).expect("decode") else {
            panic!("wrapped row must be an object");
        };
        assert_eq!(row["key"], Value::String("k1".into()));
        assert_eq!(row["value"], Value::String("".into()));
    }
}
