// SPDX-License-Identifier: BUSL-1.1

//! Flatteners that turn gathered search hit arrays into bare relational rows
//! for the post-processing tail, and the surrogates each one resolves.

use super::raw::encode_binary_rows;

/// Flatten a gathered array of vector-family search hits (dense / sparse /
/// multi-vector) into bare relational rows for the post-processing tail.
///
/// A hit is `{id: <HybridFusionKey wire string>, distance, doc_id?,
/// body?: <doc msgpack>}`. The document `body`'s columns become top-level (so
/// ORDER BY / DISTINCT / projection can reference any document column),
/// `distance` is surfaced, and `_surrogate` carries the internal id (or, for
/// a headless hit with no surrogate binding, the `__local_<id>` sentinel
/// text). The output `id` is, in order: the document body's own `id`; else
/// the user PK from `resolve_pk(surrogate)`; else the `doc_id`; else the raw
/// surrogate (or sentinel). `resolve_pk` lets a body-less hit (sparse /
/// multi-vector, or a `skip_payload_fetch` dense hit) still surface the user
/// PK — mirroring the Control-Plane response translator.
///
/// The body is a document body: a plain map, or a native object
/// `[7, {...}]`. It decodes through [`nodedb_types::decode_object`], which
/// reads either form, and the row re-encodes with `value_to_msgpack`. RLS is
/// already enforced by the Data Plane before the gather, so these hits are
/// post-RLS.
///
/// A hit whose stored body does not decode fails the call with a
/// serialization error: corruption is reported, never named from a fallback.
pub fn flatten_vector_hits_to_relational_rows(
    bytes: &[u8],
    resolve_pk: impl Fn(u32) -> Option<String>,
) -> crate::Result<Vec<u8>> {
    use nodedb_types::Value;

    let hits: Vec<GatheredVectorHit> = match zerompk::from_msgpack(bytes) {
        Ok(h) => h,
        // Not a hit array (already flat, or a non-row payload): leave as-is.
        Err(_) => return Ok(bytes.to_vec()),
    };

    let mut rows: Vec<Vec<u8>> = Vec::with_capacity(hits.len());
    for h in hits {
        // A stored body that does not decode is corruption: the hit is
        // refused, never named from a fallback.
        let decoded = match h.body.as_deref() {
            Some(body) => Some(nodedb_types::decode_object(body).map_err(|e| {
                crate::Error::Serialization {
                    format: "msgpack".into(),
                    detail: format!(
                        "vector hit {} carries a stored body that does not decode: {e}",
                        h.id
                    ),
                }
            })?),
            None => None,
        };
        let mut fields: std::collections::HashMap<String, Value> = match decoded {
            Some(Value::Object(map)) => map,
            _ => std::collections::HashMap::new(),
        };
        let distance = if h.distance.is_nan() {
            Value::Null
        } else {
            Value::Float(h.distance as f64)
        };
        fields.entry("distance".to_string()).or_insert(distance);
        // `None` for a headless hit (no surrogate binding) — never
        // resolvable to a user PK.
        let surrogate = h.id.storage_key().map(|k| k.surrogate().as_u32());
        let raw_identity = match surrogate {
            Some(s) => Value::Integer(s as i64),
            None => Value::String(h.id.to_string()),
        };
        if !fields.contains_key("id") {
            // Prefer a catalog-resolved PK, then the DP-set doc_id, then the
            // raw surrogate (or the headless sentinel) as a last resort. The
            // resolver is asked exactly when `vector_hit_surrogates` lists
            // the hit: both decide through `body_needs_resolved_key`.
            let resolved = if body_needs_resolved_key(h.body.as_deref()) {
                surrogate.and_then(&resolve_pk)
            } else {
                None
            };
            match resolved.or(h.doc_id) {
                Some(pk) => {
                    fields.insert("id".to_string(), Value::String(pk));
                }
                None => {
                    fields.insert("id".to_string(), raw_identity.clone());
                }
            }
        }
        fields
            .entry("_surrogate".to_string())
            .or_insert(raw_identity);
        let row = nodedb_types::value_to_msgpack(&Value::Object(fields)).map_err(|e| {
            crate::Error::Serialization {
                format: "msgpack".into(),
                detail: format!("vector hit row does not encode: {e}"),
            }
        })?;
        rows.push(row);
    }

    Ok(encode_binary_rows(&rows))
}

/// One gathered vector-family hit in the Data-Plane wire shape.
#[derive(zerompk::FromMessagePack)]
#[msgpack(map)]
struct GatheredVectorHit {
    id: crate::data::executor::handlers::hybrid_key::HybridFusionKey,
    distance: f32,
    doc_id: Option<String>,
    body: Option<Vec<u8>>,
}

/// Whether a hit takes its key from the resolver: it has no body, or a whole
/// body with no `id` key. The body is read as an object, plain or native, and
/// its keys are scanned without decoding a value. A body that is not a whole
/// object takes no key: the flatten reports it as corruption.
fn body_needs_resolved_key(body: Option<&[u8]>) -> bool {
    match body {
        None => true,
        Some(body) => nodedb_types::ObjectView::new(body).is_ok_and(|view| {
            view.fields().all(|entry| {
                entry.is_ok_and(|(key, _)| key != nodedb_types::DEFAULT_IDENTITY_COLUMN)
            })
        }),
    }
}

/// The surrogates of the bound hits in a gathered vector hit array, in hit
/// order, that [`flatten_vector_hits_to_relational_rows`] asks its resolver
/// for: those with no body, or a whole body with no `id`. Bodies are scanned,
/// never decoded. A payload that is not a hit array yields none, as the
/// flatten leaves it unchanged.
pub fn vector_hit_surrogates(bytes: &[u8]) -> Vec<u32> {
    let hits: Vec<GatheredVectorHit> = zerompk::from_msgpack(bytes).unwrap_or_default();
    hits.iter()
        .filter(|h| body_needs_resolved_key(h.body.as_deref()))
        .filter_map(|h| h.id.storage_key().map(|k| k.surrogate().as_u32()))
        .collect()
}

/// The surrogates of the bound hits in a gathered hybrid hit array, in hit
/// order: each `doc_id` storage key [`flatten_hybrid_hits_to_relational_rows`]
/// hands its resolver. A headless sentinel names no surrogate. A payload that
/// is not a hit array yields none.
pub fn hybrid_hit_surrogates(bytes: &[u8]) -> Vec<u32> {
    use nodedb_types::Value;

    let Ok(Value::Array(hits)) = nodedb_types::value_from_msgpack(bytes) else {
        return Vec::new();
    };
    hits.iter()
        .filter_map(|hit| match hit {
            Value::Object(fields) => match fields.get("doc_id") {
                Some(Value::String(doc_id)) => {
                    nodedb_types::StorageKey::parse(doc_id).map(|key| key.surrogate().as_u32())
                }
                _ => None,
            },
            _ => None,
        })
        .collect()
}

/// Flatten a gathered array of hybrid (RRF fusion) search hits into bare
/// relational rows for the post-processing tail.
///
/// A hybrid hit is a bare map `{doc_id: <surrogate hex | __local_ sentinel>,
/// <score alias>: f64, vector_rank?, text_rank?, body?: <doc msgpack>}`. Any
/// attached document `body` (plain map or native object `[7, {...}]`) decodes
/// through [`nodedb_types::decode_object`] and merges its fields into the row
/// without overwriting existing hit metadata (score alias, `doc_id`, rank
/// fields). When the row still lacks `id`, `doc_id` resolves to the user PK
/// via `resolve_pk_from_hex` and is injected as `id`. A stored body that does
/// not decode fails the call with a serialization error.
pub fn flatten_hybrid_hits_to_relational_rows(
    bytes: &[u8],
    resolve_pk_from_hex: impl Fn(&str) -> Option<String>,
) -> crate::Result<Vec<u8>> {
    use nodedb_types::Value;

    let Ok(Value::Array(hits)) = nodedb_types::value_from_msgpack(bytes) else {
        return Ok(bytes.to_vec());
    };

    let mut rows: Vec<Vec<u8>> = Vec::with_capacity(hits.len());
    for hit in hits {
        let Value::Object(mut fields) = hit else {
            continue;
        };
        if matches!(fields.get("body"), Some(Value::Bytes(_)))
            && let Some(Value::Bytes(raw)) = fields.remove("body")
        {
            let decoded =
                nodedb_types::decode_object(&raw).map_err(|e| crate::Error::Serialization {
                    format: "msgpack".into(),
                    detail: format!("hybrid hit carries a stored body that does not decode: {e}"),
                })?;
            if let Value::Object(body_fields) = decoded {
                for (k, v) in body_fields {
                    fields.entry(k).or_insert(v);
                }
            }
        }
        if !fields.contains_key("id")
            && let Some(pk) = fields.get("doc_id").and_then(|v| match v {
                Value::String(hex) => resolve_pk_from_hex(hex),
                _ => None,
            })
        {
            fields.insert("id".to_string(), Value::String(pk));
        }
        if let Ok(encoded) = nodedb_types::value_to_msgpack(&Value::Object(fields)) {
            rows.push(encoded);
        }
    }

    Ok(encode_binary_rows(&rows))
}

#[cfg(test)]
#[path = "search_hits_tests.rs"]
mod tests;
