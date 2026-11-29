// SPDX-License-Identifier: BUSL-1.1

//! Columnar engine plan builders.

use nodedb_types::QualifiedCollection;
use nodedb_types::Surrogate;
use nodedb_types::protocol::TextFields;
use sonic_rs::{JsonContainerTrait, JsonValueTrait};

use crate::bridge::envelope::PhysicalPlan;
use crate::control::server::native::dispatch::DispatchCtx;
use nodedb_physical::physical_plan::{ColumnarInsertIntent, ColumnarOp};

pub(crate) async fn build_scan(
    ctx: &DispatchCtx<'_>,
    fields: &TextFields,
    collection: &str,
) -> crate::Result<PhysicalPlan> {
    let limit = super::requested_limit(fields)?;
    let filters = fields.filters.clone().unwrap_or_default();

    Ok(PhysicalPlan::Columnar(ColumnarOp::Scan {
        collection: QualifiedCollection::new(ctx.database_id(), collection),
        projection: Vec::new(),
        limit,
        filters,
        rls_filters: Vec::new(),
        sort_keys: Vec::new(),
        system_time: nodedb_types::SystemTimeScope::Current,
        valid_at_ms: None,
        prefilter: None,
        computed_columns: Vec::new(),
    }))
}

pub(crate) async fn build_insert(
    ctx: &DispatchCtx<'_>,
    fields: &TextFields,
    collection: &str,
) -> crate::Result<PhysicalPlan> {
    let payload = fields
        .payload
        .as_ref()
        .or(fields.data.as_ref())
        .ok_or_else(|| crate::Error::BadRequest {
            detail: "missing 'payload' or 'data'".to_string(),
        })?
        .clone();
    let format = fields.format.as_deref().unwrap_or("json");

    // Decode the payload at the CP boundary so each row's primary key
    // can be resolved into a stable cross-engine identity before the
    // batch lands on the Data Plane. Row order matches the payload's
    // wire order one-to-one.
    let surrogates = derive_surrogates(ctx, collection, &payload, format).await?;

    // The Data Plane decodes a columnar payload as MessagePack only. A JSON
    // payload converts here, at the API boundary, with its row order kept.
    let (payload, format) = match format {
        "json" => (json_payload_to_msgpack(collection, &payload)?, "msgpack"),
        other => (payload, other),
    };
    let format = format.to_string();

    Ok(PhysicalPlan::Columnar(ColumnarOp::Insert {
        collection: QualifiedCollection::new(ctx.database_id(), collection),
        payload,
        format,
        intent: ColumnarInsertIntent::Insert,
        on_conflict_updates: Vec::new(),
        surrogates,
        schema_bytes: Vec::new(),
        provenance: None,
        wal_lsn: None,
        system_from: None,
        restored_versions: Vec::new(),
        rls_write_check: nodedb_types::RlsWriteCheck::pending_injection(),
        // The native insert API takes rows, not a projection; a caller wanting
        // rows back issues SQL, where `inject_returning_spec` fills this slot.
        returning: None,
        rls_filters: Vec::new(),
    }))
}

/// Decode a bulk insert payload (JSON array of objects, or MessagePack
/// array of maps), extract the conventional primary-key column from
/// each row (`id` / `document_id` / `key`), and resolve a per-row
/// surrogate through the async routed exchange. A row with no PK column gets
/// a fresh anonymous surrogate.
///
/// A collection with a composite key names each row by every key column,
/// through the identity string the SQL insert path binds.
async fn derive_surrogates(
    ctx: &DispatchCtx<'_>,
    collection: &str,
    payload: &[u8],
    format: &str,
) -> crate::Result<Vec<Surrogate>> {
    let composite_key = composite_key_columns(ctx, collection)?;
    let pks: Vec<Vec<u8>> = match format {
        "json" => extract_pks_json(payload, &composite_key)?,
        "msgpack" => extract_pks_msgpack(payload, &composite_key)?,
        // ILP and other engine-internal formats route to the timeseries
        // ingest path; for unknown formats, decline to enumerate rows
        // and let the engine integration re-derive identity.
        _ => return Ok(Vec::new()),
    };
    // Every keyed row's identity in one batch at the collection's home. A
    // row with no key gets a fresh anonymous surrogate.
    let keyed: Vec<&[u8]> = pks
        .iter()
        .filter(|pk| !pk.is_empty())
        .map(Vec::as_slice)
        .collect();
    let mut bound = super::helpers::assign_surrogates(ctx, collection, &keyed)
        .await?
        .into_iter();
    // Every keyless row draws in one catalog transaction.
    let keyless_count = pks.len() - keyed.len();
    let mut keyless = if keyless_count > 0 {
        ctx.state
            .surrogate_assigner
            .assign_anonymous_many(
                nodedb_types::CollectionKey::from_bare(ctx.database_id(), collection),
                ctx.tenant_id(),
                keyless_count,
            )
            .await?
    } else {
        Vec::new()
    }
    .into_iter();
    let mut out = Vec::with_capacity(pks.len());
    for pk in &pks {
        let next = if pk.is_empty() {
            keyless.next()
        } else {
            bound.next()
        };
        out.push(next.ok_or_else(|| crate::Error::Internal {
            detail: format!("columnar ingest into '{collection}': a row got no surrogate"),
        })?);
    }
    Ok(out)
}

/// The MessagePack form of a JSON columnar payload.
fn json_payload_to_msgpack(collection: &str, bytes: &[u8]) -> crate::Result<Vec<u8>> {
    let value: serde_json::Value =
        crate::util::bounded_json::from_slice(bytes).map_err(|e| crate::Error::Serialization {
            format: "json".into(),
            detail: format!("columnar insert into '{collection}': decode the JSON payload: {e}"),
        })?;
    nodedb_types::json_to_msgpack(&value).map_err(|e| crate::Error::Serialization {
        format: "msgpack".into(),
        detail: format!("columnar insert into '{collection}': encode the payload: {e}"),
    })
}

/// The composite key columns of the collection `collection`, from its
/// catalog `declared_primary_key`. Empty for a single-column key or a
/// collection the catalog does not hold.
fn composite_key_columns(ctx: &DispatchCtx<'_>, collection: &str) -> crate::Result<Vec<String>> {
    let Some(stored) = ctx.state.credentials.catalog().get_collection(
        ctx.database_id(),
        ctx.tenant_id().as_u64(),
        collection,
    )?
    else {
        return Ok(Vec::new());
    };
    Ok(stored.composite_declared_key().to_vec())
}

/// The composite key bytes of a row whose part for each of `columns` renders
/// as `part`. Empty, a keyless row, when a part is absent, NULL, or not text.
fn composite_pk_bytes(
    columns: &[String],
    mut part: impl FnMut(&str) -> Option<Vec<u8>>,
) -> Vec<u8> {
    crate::control::planner::sql_plan_convert::dml::composite_identity_of(columns, |column| {
        part(column).and_then(|bytes| String::from_utf8(bytes).ok())
    })
    .unwrap_or_default()
    .into_bytes()
}

fn extract_pks_json(bytes: &[u8], composite_key: &[String]) -> crate::Result<Vec<Vec<u8>>> {
    let value: sonic_rs::Value =
        crate::util::bounded_json::from_slice(bytes).map_err(|e| crate::Error::Serialization {
            format: "json".into(),
            detail: format!("columnar bulk decode: {e}"),
        })?;
    let arr = value.as_array().ok_or_else(|| crate::Error::BadRequest {
        detail: "columnar bulk insert payload must be a JSON array".into(),
    })?;
    let mut out = Vec::with_capacity(arr.len());
    for row in arr.iter() {
        let pk = match row.as_object() {
            Some(map) if !composite_key.is_empty() => composite_pk_bytes(composite_key, |column| {
                map.get(&column)
                    .filter(|value| !value.is_null())
                    .map(json_value_to_pk_bytes)
            }),
            Some(map) => ["id", "document_id", "key"]
                .iter()
                .find_map(|k| map.get(&k))
                .map(json_value_to_pk_bytes)
                .unwrap_or_default(),
            None => Vec::new(),
        };
        out.push(pk);
    }
    Ok(out)
}

fn json_value_to_pk_bytes(v: &sonic_rs::Value) -> Vec<u8> {
    if let Some(s) = v.as_str() {
        s.as_bytes().to_vec()
    } else if let Some(n) = v.as_i64() {
        n.to_string().into_bytes()
    } else if let Some(n) = v.as_u64() {
        n.to_string().into_bytes()
    } else if let Some(n) = v.as_f64() {
        n.to_string().into_bytes()
    } else if let Some(b) = v.as_bool() {
        b.to_string().into_bytes()
    } else {
        Vec::new()
    }
}

fn extract_pks_msgpack(bytes: &[u8], composite_key: &[String]) -> crate::Result<Vec<Vec<u8>>> {
    // Decode as Vec<HashMap<String, nodedb_types::Value>> to recover
    // each row's conventional PK column.
    use std::collections::HashMap;
    let rows: Vec<HashMap<String, nodedb_types::Value>> =
        zerompk::from_msgpack(bytes).map_err(|e| crate::Error::Serialization {
            format: "msgpack".into(),
            detail: format!("columnar bulk decode: {e}"),
        })?;
    let mut out = Vec::with_capacity(rows.len());
    for row in rows {
        let pk = if composite_key.is_empty() {
            ["id", "document_id", "key"]
                .iter()
                .find_map(|k| row.get(*k))
                .map(value_to_pk_bytes)
                .unwrap_or_default()
        } else {
            composite_pk_bytes(composite_key, |column| {
                row.get(column)
                    .and_then(nodedb_types::value_to_pk_string)
                    .map(String::into_bytes)
            })
        };
        out.push(pk);
    }
    Ok(out)
}

/// One key value's bytes: its text as `sql_value_to_string` renders it.
/// A value with no key form is empty, which callers treat as a null key.
fn value_to_pk_bytes(v: &nodedb_types::Value) -> Vec<u8> {
    nodedb_types::value_to_pk_string(v)
        .map(String::into_bytes)
        .unwrap_or_default()
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use nodedb_types::Value;

    use super::*;

    fn rows(rows: Vec<Vec<(&str, Value)>>) -> Vec<u8> {
        let rows: Vec<HashMap<String, Value>> = rows
            .into_iter()
            .map(|row| row.into_iter().map(|(k, v)| (k.to_string(), v)).collect())
            .collect();
        zerompk::to_msgpack_vec(&rows).expect("encode rows")
    }

    /// A composite key names each row by every key column, so rows sharing
    /// `id` keep distinct identities.
    #[test]
    fn composite_key_rows_get_distinct_identities() {
        let payload = rows(vec![
            vec![
                ("region", Value::String("eu".into())),
                ("id", Value::Integer(1)),
            ],
            vec![
                ("region", Value::String("us".into())),
                ("id", Value::Integer(1)),
            ],
            vec![("region", Value::Null), ("id", Value::Integer(1))],
        ]);
        let columns = vec!["region".to_string(), "id".to_string()];
        let pks = extract_pks_msgpack(&payload, &columns).expect("extract");
        assert_eq!(pks[0], b"2:eu1:1".to_vec());
        assert_ne!(pks[0], pks[1]);
        assert!(pks[2].is_empty(), "a NULL key part names no key");

        let single = extract_pks_msgpack(&payload, &[]).expect("extract");
        assert_eq!(single[0], b"1".to_vec(), "a single key keeps the id rule");
    }
}
