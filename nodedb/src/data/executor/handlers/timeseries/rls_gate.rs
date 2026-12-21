// SPDX-License-Identifier: BUSL-1.1

//! Row-level-security WRITE enforcement for timeseries ingest. A row only
//! exists once the line-protocol parser produces it, so the Control Plane
//! ships the compiled predicate and rows are decided here — every ingest
//! format normalizes into parsed ILP lines first, so this covers all of
//! them. The whole batch is decided before the first row is appended.

use std::collections::HashMap;

use nodedb_types::{RlsWriteCheck, Value, WriteGateDecision};

use super::{msgpack_decode, normalize};
use crate::data::executor::handlers::rls_write_gate::admit_value_row;
use crate::engine::timeseries::ilp::{self, FieldValue, IlpLine};

/// Nanoseconds per millisecond — line protocol timestamps are nanoseconds, the
/// stored time column is milliseconds.
const NANOS_PER_MILLI: i64 = 1_000_000;

/// Decide every parsed line against the compiled write policy. `time_key` is
/// `None` only for a measurement with no DDL, where no column can be bound
/// to the timestamp. Empty `rls_write_check` admits everything.
pub(in crate::data::executor) fn admit_ilp_lines(
    rls_write_check: &RlsWriteCheck,
    lines: &[IlpLine<'_>],
    time_key: Option<&str>,
    default_timestamp_ms: i64,
    tid: u64,
    collection: &str,
    crs: &nodedb_crs::CrsContext<'_>,
) -> crate::Result<()> {
    if matches!(rls_write_check.decision(), WriteGateDecision::AdmitAll) {
        return Ok(());
    }
    for line in lines {
        let image = line_image(line, time_key, default_timestamp_ms);
        admit_value_row(rls_write_check, &image, tid, collection, crs)?;
    }
    Ok(())
}

/// A structured MessagePack row batch and the line-protocol binding it is
/// normalized under before the write policy decides it.
pub(in crate::data::executor) struct MsgpackBatch<'a> {
    pub payload: &'a [u8],
    /// The measurement name every row is normalized into.
    pub measurement: &'a str,
    /// The declared time column; `None` when the measurement has no DDL.
    pub time_key: Option<&'a str>,
    /// The timestamp of every untimed row, in milliseconds.
    pub default_timestamp_ms: i64,
    /// The declared DECIMAL, UUID and BOOLEAN columns, normalized as the
    /// ingest normalizes them.
    pub exact: &'a [(
        String,
        crate::engine::timeseries::columnar_memtable::ColumnType,
    )],
}

/// Normalize a structured MessagePack row batch into line protocol and return
/// the per-input-row emitted line index (`None` when a row emitted no line).
pub(in crate::data::executor) fn normalize_msgpack_to_ilp_with_lines(
    batch: &MsgpackBatch<'_>,
) -> Result<(String, Vec<Option<usize>>), crate::Error> {
    let rows = msgpack_decode::decode_msgpack_rows(batch.payload).map_err(|e| {
        crate::Error::DataPlane(crate::bridge::envelope::ErrorCode::DataException {
            detail: format!("timeseries msgpack rows decode failed: {e}"),
        })
    })?;
    normalize::msgpack_rows_to_ilp_with_lines(&rows, batch.measurement, batch.time_key, batch.exact)
        .map_err(|e| {
            crate::Error::DataPlane(crate::bridge::envelope::ErrorCode::DataException {
                detail: format!("timeseries msgpack rows normalize failed: {e}"),
            })
        })
}

pub(in crate::data::executor) fn admit_msgpack_rows(
    rls_write_check: &RlsWriteCheck,
    batch: MsgpackBatch<'_>,
    tid: u64,
    collection: &str,
    crs: &nodedb_crs::CrsContext<'_>,
) -> crate::Result<()> {
    let MsgpackBatch {
        payload,
        measurement,
        time_key,
        default_timestamp_ms,
        exact,
    } = batch;
    if matches!(rls_write_check.decision(), WriteGateDecision::AdmitAll) {
        return Ok(());
    }
    let undecodable = || crate::Error::RejectedAuthz {
        tenant_id: crate::types::TenantId::new(tid),
        resource: format!(
            "RLS write policy on '{collection}': the row batch did not decode, so the policy \
             could not be evaluated against it"
        ),
    };
    let rows = msgpack_decode::decode_msgpack_rows(payload).map_err(|_| undecodable())?;
    let batch = normalize::msgpack_rows_to_ilp(&rows, measurement, time_key, exact)
        .map_err(|_| undecodable())?;
    let parsed = ilp::parse_batch(&batch).map_err(|_| undecodable())?;
    admit_ilp_lines(
        rls_write_check,
        parsed.lines(),
        time_key,
        default_timestamp_ms,
        tid,
        collection,
        crs,
    )
}

/// Build the row image a line will be stored as: tags, fields, and timestamp
/// bound to the declared time column. The timestamp overwrites any field of
/// the same name unconditionally, matching what the ingest path stores.
fn line_image(line: &IlpLine<'_>, time_key: Option<&str>, default_timestamp_ms: i64) -> Value {
    let mut map: HashMap<String, Value> =
        HashMap::with_capacity(line.tags.len() + line.fields.len() + 1);
    for (key, value) in &line.tags {
        map.insert(key.to_string(), Value::String(value.to_string()));
    }
    for (key, value) in &line.fields {
        map.insert(key.to_string(), field_value(value));
    }
    if let Some(key) = time_key {
        let ts_ms = line
            .timestamp_ns
            .map(|ns| ns / NANOS_PER_MILLI)
            .unwrap_or(default_timestamp_ms);
        map.insert(key.to_string(), Value::Integer(ts_ms));
    }
    Value::Object(map)
}

/// An unsigned field beyond `i64::MAX` widens to a float rather than
/// wrapping negative, which would compare against the policy bound wrong.
fn field_value(value: &FieldValue<'_>) -> Value {
    match value {
        FieldValue::Float(f) => Value::Float(*f),
        FieldValue::Int(i) => Value::Integer(*i),
        FieldValue::UInt(u) => i64::try_from(*u)
            .map(Value::Integer)
            .unwrap_or_else(|_| Value::Float(*u as f64)),
        FieldValue::Str(s) => Value::String(s.to_string()),
        FieldValue::Bool(b) => Value::Bool(*b),
    }
}

#[cfg(test)]
#[path = "rls_gate_tests.rs"]
mod tests;
