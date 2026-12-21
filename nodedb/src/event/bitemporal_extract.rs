// SPDX-License-Identifier: BUSL-1.1

//! Extract bitemporal `_ts_system` / `_ts_valid_from` from a serialized
//! row payload.
//!
//! Single source of truth so every WriteEvent / CdcEvent emit site agrees
//! on the field names and accepts the same payload encodings (MessagePack
//! or JSON) that [`crate::event::types::deserialize_event_payload`] does.
//! Strict-tuple payloads are not handled here — Data Plane converts those
//! to MessagePack via the `binary_tuple_to_msgpack` shim before emission,
//! so by the time bytes reach Event Plane they're decodeable.
//!
//! Returns `(None, None)` whenever the payload is absent, undecodable, or
//! the row simply doesn't carry bitemporal stamps (non-bitemporal
//! collection). Callers MUST treat absence as "not bitemporal", never as
//! an error — heartbeat events, schemaless point KV writes, and replayed
//! BulkInsert/BulkDelete summary events all legitimately produce `(None,
//! None)`.

use nodedb_types::columnar::schema::{TS_SYSTEM, TS_VALID_FROM};

use crate::event::types::deserialize_event_payload;

/// Extract `(system_time_ms, valid_time_ms)` from a serialized row
/// payload. See module docs for the contract.
pub fn extract_stamps(payload: Option<&[u8]>) -> (Option<i64>, Option<i64>) {
    let bytes = match payload {
        Some(b) => b,
        None => return (None, None),
    };
    let map = match deserialize_event_payload(bytes) {
        Some(m) => m,
        None => return (None, None),
    };
    (
        extract_i64(&map, TS_SYSTEM),
        extract_i64(&map, TS_VALID_FROM),
    )
}

fn extract_i64(map: &serde_json::Map<String, serde_json::Value>, key: &str) -> Option<i64> {
    map.get(key).and_then(|v| v.as_i64())
}

#[cfg(test)]
#[path = "bitemporal_extract_tests.rs"]
mod tests;
