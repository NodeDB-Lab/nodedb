// SPDX-License-Identifier: BUSL-1.1

//! Redaction of stored row bytes handed to a client verbatim.

use crate::control::security::redaction::RedactionStore;

use super::super::query::QueryRedaction;

/// Redact one KV-stored value in place, preserving its storage encoding.
///
/// The Redis-wire surface hands the client the stored bytes themselves rather
/// than a decoded row map, so neither [`redact_envelope_row`](super::redact_envelope_row) nor
/// [`redact_rows_payload`] can reach the fields inside them. The KV engine
/// stores exactly the two shapes its scan handler decodes, and both are
/// matched here the way that handler presents them to the SELECT path:
///
/// - A msgpack map of typed columns — its keys ARE the stored field names, so
///   the rules match them directly.
/// - Opaque bytes from a single-value put — the scan handler wraps these as
///   `{value: <bytes>}` before any SQL-side read sees them, so the rule that
///   covers them is the one naming the column `value`.
///
/// The bytes are rewritten only when a rule actually changed something: a read
/// under no policy hands back the identical bytes it was given, never a
/// re-encoded round trip. A value that a rule DOES cover but that cannot be
/// re-encoded is cleared rather than delivered — an unreadable result is a
/// recoverable client error, an unredacted one is a policy bypass.
pub fn redact_stored_value_bytes(
    redaction: Option<&QueryRedaction>,
    store: &RedactionStore,
    value: &mut Vec<u8>,
) {
    let Some(resolved) = redaction else {
        return;
    };
    if value.is_empty() || !resolved.has_any_rule(store) {
        return;
    }
    let ctx = resolved.ctx(store);

    // Same discriminator the Data-Plane KV scan handler uses to tell the two
    // storage shapes apart, so a value is matched under the same column names
    // on both paths.
    if nodedb_query::msgpack_scan::map_header(value, 0).is_some() {
        let Ok(serde_json::Value::Object(fields)) = nodedb_types::json_from_msgpack(value) else {
            value.clear();
            return;
        };
        let mut redacted = fields.clone();
        ctx.store
            .apply_flat_row(ctx.tenant_id, ctx.roles, ctx.collections, &mut redacted);
        if redacted == fields {
            return;
        }
        match nodedb_types::json_to_msgpack(&serde_json::Value::Object(redacted)) {
            Ok(bytes) => *value = bytes,
            Err(_) => value.clear(),
        }
        return;
    }

    if nodedb_query::msgpack_scan::kv_body_shape(value)
        == nodedb_query::msgpack_scan::KvBodyShape::Native
    {
        let Ok((
            nodedb_types::Value::Object(fields),
            nodedb_query::msgpack_scan::KvBodyShape::Native,
        )) = nodedb_query::msgpack_scan::kv_body_to_row(value)
        else {
            value.clear();
            return;
        };
        let mut redacted: std::collections::BTreeMap<String, nodedb_types::Value> =
            fields.iter().map(|(k, v)| (k.clone(), v.clone())).collect();
        ctx.store
            .apply_flat_row_typed(ctx.tenant_id, ctx.roles, ctx.collections, &mut redacted);
        let unchanged = redacted.len() == fields.len()
            && fields.iter().all(|(k, v)| redacted.get(k) == Some(v));
        if unchanged {
            return;
        }
        let updated: std::collections::HashMap<String, nodedb_types::Value> =
            redacted.into_iter().collect();
        match nodedb_query::msgpack_scan::row_to_kv_body(
            &nodedb_types::Value::Object(updated),
            nodedb_query::msgpack_scan::KvBodyShape::Native,
        ) {
            Ok(bytes) => *value = bytes,
            Err(_) => value.clear(),
        }
        return;
    }

    let original = String::from_utf8_lossy(value).into_owned();
    let mut row = serde_json::Map::with_capacity(1);
    row.insert(
        "value".to_string(),
        serde_json::Value::String(original.clone()),
    );
    ctx.store
        .apply_flat_row(ctx.tenant_id, ctx.roles, ctx.collections, &mut row);
    match row.get("value") {
        // A `Null` rule leaves no value to deliver, so the read presents as a
        // miss rather than as the literal text `null`.
        Some(serde_json::Value::Null) => value.clear(),
        Some(serde_json::Value::String(redacted)) => {
            if redacted.as_str() != original {
                *value = redacted.as_bytes().to_vec();
            }
        }
        Some(other) => *value = other.to_string().into_bytes(),
        None => {}
    }
}

/// Redact one stored document row's MessagePack bytes in place, reporting
/// whether the result is safe to deliver.
///
/// The device-sync surfaces hand the client the stored row bytes themselves:
/// a shape snapshot is a msgpack array of `{id, data}` envelopes whose `data`
/// value is the storage map verbatim, and a CRDT row push carries the same map
/// as its payload. Neither reaches a decoded row map, so
/// [`redact_envelope_row`](super::redact_envelope_row) cannot see the fields, and
/// [`redact_stored_value_bytes`] does not fit either — its non-map branch is
/// the KV single-value form, and its failure mode is to clear the value, which
/// in a snapshot envelope would leave a `data` key with no value at all and
/// corrupt the frame.
///
/// Returns `false` when a rule covers this row's collection but the bytes
/// could not be read or rewritten. The caller must then deliver nothing —
/// these are the bytes that would have gone out unredacted, and on a sync
/// surface they would be persisted on the device rather than merely displayed.
/// Returns `true` in every other case, including when no rule applies at all,
/// and the bytes are then left byte-identical rather than round-tripped.
pub fn redact_document_row_bytes(
    redaction: Option<&QueryRedaction>,
    store: &RedactionStore,
    row: &mut Vec<u8>,
) -> bool {
    let Some(resolved) = redaction else {
        return true;
    };
    // An empty row is a delete tombstone on the row-push path; there is
    // nothing stored in it to redact.
    if row.is_empty() || !resolved.has_any_rule(store) {
        return true;
    }
    let ctx = resolved.ctx(store);

    let Ok(serde_json::Value::Object(fields)) = nodedb_types::json_from_msgpack(row) else {
        return false;
    };
    let mut redacted = fields.clone();
    ctx.store
        .apply_flat_row(ctx.tenant_id, ctx.roles, ctx.collections, &mut redacted);
    if redacted == fields {
        return true;
    }
    match nodedb_types::json_to_msgpack(&serde_json::Value::Object(redacted)) {
        Ok(bytes) => {
            *row = bytes;
            true
        }
        Err(_) => false,
    }
}

#[cfg(test)]
#[path = "stored_tests.rs"]
mod tests;
