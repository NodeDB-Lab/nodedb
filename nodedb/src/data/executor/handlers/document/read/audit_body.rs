// SPDX-License-Identifier: BUSL-1.1

//! Row-body shaping for the audit-log (`AS OF SYSTEM TIME NULL`) document scan.
//!
//! Both engines' stored bodies become one MessagePack shape here: user columns
//! plus the synthetic `_ts_system` / `_ts_valid_from` / `_ts_valid_until`
//! triple. The fetch stage in [`super::fetch`] calls these per version, before
//! the shared sort / window / computed-column / projection pipeline runs, so
//! every downstream transform sees the temporal columns as ordinary fields.

use nodedb_types::columnar::schema::{
    BITEMPORAL_RESERVED_COLUMNS, StrictSchema, TS_SYSTEM, TS_VALID_FROM, TS_VALID_UNTIL,
};

use crate::data::executor::strict_format;

/// Decode a strict row's Binary Tuple `body` into MessagePack via the
/// collection's schema, then strip the reserved bitemporal bookkeeping columns
/// (`__system_from_ms`, `__valid_from_ms`, `__valid_until_ms`) so the audit-log
/// output shape stays identical to the schemaless path: user columns plus the
/// synthetic temporal triple (injected by the caller via
/// [`inject_temporal_columns`]). The authoritative valid-time is taken from the
/// row's stored envelope (carried on `VersionedRow`), not from these slots, so
/// both Document engines surface identical temporal columns.
pub(super) fn strict_audit_body(body: &[u8], schema: &StrictSchema) -> crate::Result<Vec<u8>> {
    use nodedb_types::Value;

    let value = strict_format::binary_tuple_to_value(body, schema).ok_or_else(|| {
        crate::Error::Serialization {
            format: "binary-tuple".into(),
            detail: "decode strict document body for audit-log scan".into(),
        }
    })?;
    let mut obj = match value {
        Value::Object(map) => map,
        other => {
            return Err(crate::Error::Serialization {
                format: "msgpack".into(),
                detail: format!("strict audit-log body decoded to non-object value: {other:?}"),
            });
        }
    };
    for reserved in BITEMPORAL_RESERVED_COLUMNS {
        obj.remove(reserved);
    }
    zerompk::to_msgpack_vec(&Value::Object(obj)).map_err(|e| crate::Error::Serialization {
        format: "msgpack".into(),
        detail: format!("re-encode stripped strict audit-log body: {e}"),
    })
}

/// Decode the MessagePack document body, insert/overwrite the three synthetic
/// user-facing audit temporal columns (`_ts_system`, `_ts_valid_from`,
/// `_ts_valid_until`) from the version's real stored temporal coordinates, and
/// re-encode. `system_from` is the version's system-time ordinal, and
/// `_ts_system` renders its millisecond (`ordinal_to_ms`), the unit
/// `AS OF SYSTEM TIME` takes. Valid-time is surfaced raw — `i64::MIN` /
/// `i64::MAX` sentinels mean "unbounded" (matching how columnar/timeseries
/// emit their real Int64 temporal columns). Non-object bodies return a
/// serialization error. The triple is uniform
/// across both Document engines and columnar/timeseries.
pub(super) fn inject_temporal_columns(
    body: &[u8],
    system_from: i64,
    valid_from_ms: i64,
    valid_until_ms: i64,
) -> crate::Result<Vec<u8>> {
    use nodedb_types::Value;
    let value = crate::data::executor::doc_format::decode_document_value(body).map_err(|e| {
        crate::Error::Serialization {
            format: "msgpack".into(),
            detail: format!("decode document body for audit-log scan: {e}"),
        }
    })?;
    let mut obj = match value {
        Value::Object(map) => map,
        other => {
            return Err(crate::Error::Serialization {
                format: "msgpack".into(),
                detail: format!(
                    "document body for audit-log scan is not an object: {}",
                    other.type_name()
                ),
            });
        }
    };
    obj.insert(
        TS_SYSTEM.to_string(),
        Value::Integer(nodedb_types::ordinal_to_ms(system_from)),
    );
    obj.insert(TS_VALID_FROM.to_string(), Value::Integer(valid_from_ms));
    obj.insert(TS_VALID_UNTIL.to_string(), Value::Integer(valid_until_ms));
    zerompk::to_msgpack_vec(&Value::Object(obj)).map_err(|e| crate::Error::Serialization {
        format: "msgpack".into(),
        detail: format!("re-encode document body with audit temporal columns: {e}"),
    })
}

#[cfg(test)]
#[path = "audit_body_tests.rs"]
mod tests;
