// SPDX-License-Identifier: BUSL-1.1

//! Streaming MV processor: updates aggregate state from CdcEvents.
//!
//! Called from the Event Plane consumer for each event. Finds all
//! streaming MVs sourced from the event's stream, extracts GROUP BY
//! values and aggregate inputs from the event's new_value, and
//! incrementally updates each MV's state.

use sonic_rs;
use tracing::trace;

use crate::event::cdc::event::CdcEvent;
use crate::event::types::WriteEvent;

use super::registry::MvRegistry;
use super::state::{AggInput, MvState};
use super::types::AggDef;

/// Process a WriteEvent against all streaming MVs sourced from a given stream.
///
/// Converts the WriteEvent's raw payload to JSON for field extraction,
/// then updates each matching MV's aggregate state.
pub fn process_write_event_for_mvs(event: &WriteEvent, registry: &MvRegistry, stream_name: &str) {
    let mv_states =
        registry.find_by_source(event.database_id, event.tenant_id.as_u64(), stream_name);
    if mv_states.is_empty() {
        return;
    }
    // The view reads the CDC event's bare collection name, as the stream's
    // buffered events carry it for backfill.
    let Some(collection) =
        event.routed_collection(crate::event::unrouted::UnroutedConsumer::StreamingMv)
    else {
        return;
    };

    // Deserialize new_value for field extraction.
    // A native body reads as the plain body of the same values.
    let new_value: Option<serde_json::Value> = event.new_value.as_ref().and_then(|bytes| {
        crate::data::executor::response_codec::decode_body_plain_json(bytes)
            .ok()
            .or_else(|| sonic_rs::from_slice(bytes).ok())
    });

    let op_str = event.op.to_string();

    // Build a lightweight CdcEvent for the MV processor.
    let cdc_event = CdcEvent {
        sequence: event.sequence,
        partition: event.vshard_id.as_u32(),
        collection: collection.to_string(),
        op: op_str,
        row_id: event.row_id.as_str().to_string(),
        event_time: 0,
        lsn: event.lsn.as_u64(),
        index: event.lsn.as_u64(),
        epoch: 0,
        database_id: event.database_id,
        tenant_id: event.tenant_id.as_u64(),
        new_value,
        old_value: None,
        new_value_mp: Default::default(),
        old_value_mp: Default::default(),
        schema_version: 0,
        field_diffs: None,
        system_time_ms: event.system_time_ms,
        valid_time_ms: event.valid_time_ms,
        source: event.source,
    };

    for mv_state in &mv_states {
        update_mv(&cdc_event, mv_state);
    }
}

/// Process a CDC event against all streaming MVs sourced from its stream.
pub fn process_event_for_mvs(event: &CdcEvent, registry: &MvRegistry, stream_name: &str) {
    let mv_states = registry.find_by_source(event.database_id, event.tenant_id, stream_name);
    if mv_states.is_empty() {
        return;
    }

    for mv_state in &mv_states {
        update_mv(event, mv_state);
    }
}

/// Backfill a streaming MV from the source stream's retention buffer.
///
/// Called on `CREATE MATERIALIZED VIEW ... STREAMING` to bootstrap the MV
/// with all events currently in the stream's buffer. Without backfill,
/// new MVs start empty and only aggregate future events.
pub fn backfill_from_buffer(
    mv_state: &MvState,
    buffer: &crate::event::cdc::buffer::StreamBuffer,
) -> u64 {
    let events = buffer.read_from(crate::event::cdc::CdcOffset::ZERO, usize::MAX);
    let mut processed = 0u64;

    for event in &events {
        update_mv(event, mv_state);
        processed += 1;
    }

    if processed > 0 {
        tracing::info!(
            mv = %mv_state.name,
            events = processed,
            "streaming MV backfilled from buffer"
        );
    }

    processed
}

/// Update a single MV's state from a CdcEvent.
fn update_mv(event: &CdcEvent, mv_state: &MvState) {
    if let Some(filter) = mv_state.filter() {
        match event_matches_filter(event, filter) {
            Ok(true) => {}
            Ok(false) => return,
            Err(error) => {
                tracing::warn!(
                    mv = %mv_state.name,
                    sequence = event.sequence,
                    %error,
                    "streaming MV WHERE failed on an event; the event is not aggregated"
                );
                return;
            }
        }
    }

    // Extract GROUP BY key from the event.
    let group_key = extract_group_key(event, &mv_state.group_by_columns);

    // Extract aggregate inputs from the event.
    let inputs: Vec<AggInput> = mv_state
        .aggregates
        .iter()
        .map(|agg| extract_agg_input(event, agg))
        .collect();

    mv_state.update_with_time(&group_key, &inputs, event.event_time);

    trace!(
        mv = %mv_state.name,
        group_key = %group_key,
        "streaming MV updated"
    );
}

/// The value of an event envelope field: `event_type`, `op`, `collection`,
/// `partition`, `row_id` or `tenant_id`. `None` for any other name.
fn envelope_value(event: &CdcEvent, field: &str) -> Option<nodedb_types::Value> {
    use nodedb_types::Value;
    match field {
        "event_type" | "op" => Some(Value::String(event.op.clone())),
        "collection" => Some(Value::String(event.collection.clone())),
        "partition" => Some(Value::Integer(i64::from(event.partition))),
        "row_id" => Some(Value::String(event.row_id.clone())),
        "tenant_id" => Some(Value::from_u64(event.tenant_id)),
        _ => None,
    }
}

/// Field lookup over one event: envelope metadata first, then the decoded
/// `new_value` object. A missing field resolves to NULL. Only the fields the
/// predicate reads are converted.
fn event_field_lookup<'a>(
    event: &'a CdcEvent,
) -> impl Fn(&str) -> Option<std::borrow::Cow<'a, nodedb_types::Value>> + 'a {
    move |name| {
        envelope_value(event, name)
            .or_else(|| {
                event
                    .new_value
                    .as_ref()
                    .and_then(|value| value.get(name))
                    .map(nodedb_types::conversion::json_to_value_ref)
            })
            .map(std::borrow::Cow::Owned)
    }
}

/// Evaluate a streaming MV's compiled `WHERE` predicate against one CDC event.
///
/// Mirrors [`extract_group_key`] precedence: envelope metadata (`event_type`,
/// `op`, `collection`, `partition`, `row_id`, `tenant_id`) overlays the decoded
/// `new_value` object. The result collapses at the filter edge, as it does for
/// a stored row: only a true or truthy result admits the event, and NULL
/// admits none. A missing field reads as NULL, under the row evaluator's
/// comparison rules.
fn event_matches_filter(
    event: &CdcEvent,
    filter: &nodedb_query::SqlExpr,
) -> Result<bool, nodedb_query::EvalError> {
    let result = filter.eval_with(
        &event_field_lookup(event),
        &nodedb_crs::CrsContext::builtin_only(),
    )?;
    Ok(nodedb_query::Edge::Filter.admits(nodedb_query::Truth::from_truthy(&result)))
}

/// Extract the GROUP BY key by encoding each column segment cleanly.
///
/// Looks for column values in:
/// 1. CdcEvent's own fields (event_type, collection, partition, etc.)
/// 2. new_value JSON object fields
fn extract_group_key(event: &CdcEvent, group_by_columns: &[String]) -> String {
    let mut parts = Vec::with_capacity(group_by_columns.len());

    for col in group_by_columns {
        let encoded = match col.as_str() {
            "event_type" | "op" => super::group_key::encode_text_cell(&event.op),
            "collection" => super::group_key::encode_text_cell(&event.collection),
            "partition" => super::group_key::encode_text_cell(&event.partition.to_string()),
            "row_id" => super::group_key::encode_text_cell(&event.row_id),
            "tenant_id" => super::group_key::encode_text_cell(&event.tenant_id.to_string()),
            // Look in new_value JSON.
            field => super::group_key::encode_json_cell(
                event.new_value.as_ref().and_then(|v| v.get(field)),
            ),
        };
        parts.push(encoded);
    }

    super::group_key::join_encoded_segments(&parts)
}

/// Extract one aggregate's input from the event.
///
/// `COUNT(*)` and `COUNT` of a literal take the event itself. `COUNT(col)` /
/// `SUM` / `MIN` / `MAX` / `AVG` take the value of the aggregate's source
/// column: an envelope field (`event_type`, `op`, `collection`, `partition`,
/// `row_id`, `tenant_id`) or a field of `new_value` (`AggInput::Absent` for
/// missing or JSON `null`).
fn extract_agg_input(event: &CdcEvent, agg: &AggDef) -> AggInput {
    if agg.counts_every_event() {
        return AggInput::Event;
    }
    let Some(field_name) = agg.source_field() else {
        // An aggregate naming no column has nothing to read.
        return AggInput::Absent;
    };
    // A plain name reads an envelope field first. A `doc_get` path names the
    // body, even when a body field shares its name with an envelope field.
    if !agg.reads_body()
        && let Some(value) = envelope_value(event, field_name)
    {
        return AggInput::Value(value);
    }
    match event.new_value.as_ref().and_then(|v| v.get(field_name)) {
        None | Some(serde_json::Value::Null) => AggInput::Absent,
        Some(v) => AggInput::Value(nodedb_types::conversion::json_to_value_ref(v)),
    }
}

#[cfg(test)]
#[path = "processor_tests.rs"]
mod tests;
