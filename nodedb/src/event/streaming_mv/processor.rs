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
use super::types::{AggDef, AggFunction};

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

/// Evaluate a streaming MV's compiled `WHERE` predicate against one CDC event.
///
/// Mirrors [`extract_group_key`] precedence: envelope metadata (`event_type`,
/// `op`, `collection`, `partition`, `row_id`, `tenant_id`) overlays the decoded
/// `new_value` object. Only a `true` result admits the event. A missing field
/// reads as NULL, under the row evaluator's comparison rules.
fn event_matches_filter(
    event: &CdcEvent,
    filter: &nodedb_query::SqlExpr,
) -> Result<bool, nodedb_query::EvalError> {
    let mut map = match &event.new_value {
        Some(serde_json::Value::Object(obj)) => obj.clone(),
        _ => serde_json::Map::new(),
    };
    map.insert(
        "event_type".into(),
        serde_json::Value::String(event.op.clone()),
    );
    map.insert("op".into(), serde_json::Value::String(event.op.clone()));
    map.insert(
        "collection".into(),
        serde_json::Value::String(event.collection.clone()),
    );
    map.insert(
        "partition".into(),
        serde_json::Value::from(u64::from(event.partition)),
    );
    map.insert(
        "row_id".into(),
        serde_json::Value::String(event.row_id.clone()),
    );
    map.insert("tenant_id".into(), serde_json::Value::from(event.tenant_id));
    let doc = serde_json::Value::Object(map);
    let result =
        nodedb_query::eval_expr_on_json(filter, &doc, &nodedb_crs::CrsContext::builtin_only())?;
    Ok(result == serde_json::Value::Bool(true))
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
/// `COUNT(*)` takes the event itself. `COUNT(col)` / `SUM` / `MIN` / `MAX` /
/// `AVG` take the value of the aggregate's source column from `new_value`
/// (`AggInput::Absent` for missing or JSON `null`).
fn extract_agg_input(event: &CdcEvent, agg: &AggDef) -> AggInput {
    if agg.function == AggFunction::Count && agg.input_expr.trim().is_empty() {
        return AggInput::Event;
    }
    let Some(field_name) = agg.source_field() else {
        // An aggregate naming no column has nothing to read.
        return AggInput::Absent;
    };
    if agg.function == AggFunction::Count {
        match field_name {
            "event_type" | "op" => {
                return AggInput::Value(nodedb_types::Value::String(event.op.clone()));
            }
            "collection" => {
                return AggInput::Value(nodedb_types::Value::String(event.collection.clone()));
            }
            "partition" => {
                return AggInput::Value(nodedb_types::Value::Integer(i64::from(event.partition)));
            }
            "row_id" => return AggInput::Value(nodedb_types::Value::String(event.row_id.clone())),
            "tenant_id" => {
                return AggInput::Value(nodedb_types::Value::from_u64(event.tenant_id));
            }
            _ => {}
        }
    }
    match event.new_value.as_ref().and_then(|v| v.get(field_name)) {
        None | Some(serde_json::Value::Null) => AggInput::Absent,
        Some(v) => AggInput::Value(nodedb_types::conversion::json_to_value_ref(v)),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use nodedb_types::Value;

    fn agg(function: AggFunction, input_expr: &str) -> AggDef {
        AggDef {
            output_name: "out".into(),
            function,
            input_expr: input_expr.into(),
        }
    }

    fn make_event(op: &str, total: f64) -> CdcEvent {
        CdcEvent {
            sequence: 1,
            partition: 0,
            collection: "orders".into(),
            op: op.into(),
            row_id: "o-1".into(),
            event_time: 0,
            lsn: 100,
            index: 100,
            epoch: 0,
            database_id: crate::types::DatabaseId::new(7),
            tenant_id: 1,
            new_value: Some(serde_json::json!({"total": total, "status": "active"})),
            old_value: None,
            schema_version: 0,
            field_diffs: None,
            system_time_ms: None,
            valid_time_ms: None,
            source: crate::event::EventSource::User,
        }
    }

    #[test]
    fn extract_group_key_from_event_field() {
        let event = make_event("INSERT", 99.0);
        let key = extract_group_key(&event, &["event_type".into()]);
        assert_eq!(key, "INSERT");
    }

    #[test]
    fn extract_group_key_from_new_value() {
        let event = make_event("INSERT", 99.0);
        let key = extract_group_key(&event, &["status".into()]);
        assert_eq!(key, "active");
    }

    #[test]
    fn extract_group_key_multi_column() {
        let event = make_event("INSERT", 99.0);
        let key = extract_group_key(&event, &["event_type".into(), "status".into()]);
        assert_eq!(key, "INSERT:active");
    }

    #[test]
    fn extract_agg_input_count() {
        let event = make_event("INSERT", 99.0);
        assert_eq!(
            extract_agg_input(&event, &agg(AggFunction::Count, "")),
            AggInput::Event
        );
    }

    /// A stored definition keeps a `COUNT` literal as its input text.
    #[test]
    fn extract_agg_input_of_a_stored_count_literal_is_the_event() {
        let event = make_event("INSERT", 99.0);
        for literal in ["1", "'x'", "true"] {
            let count = agg(AggFunction::Count, literal);
            assert_eq!(
                extract_agg_input(&event, &count),
                AggInput::Event,
                "{literal}"
            );
            assert_eq!(count.source_field(), None, "{literal}");
        }
    }

    #[test]
    fn extract_agg_input_sum() {
        let event = make_event("INSERT", 42.5);
        assert_eq!(
            extract_agg_input(&event, &agg(AggFunction::Sum, "total")),
            AggInput::Value(Value::Float(42.5))
        );
    }

    /// An integer field stays an exact integer, and a `u64` above `i64::MAX`
    /// keeps its number.
    #[test]
    fn extract_agg_input_keeps_integers_exact() {
        let mut event = make_event("INSERT", 0.0);
        event.new_value = Some(serde_json::json!({
            "big": 9_007_199_254_740_993_i64,
            "huge": u64::MAX,
            "none": null,
        }));
        assert_eq!(
            extract_agg_input(&event, &agg(AggFunction::Sum, "big")),
            AggInput::Value(Value::Integer(9_007_199_254_740_993))
        );
        assert_eq!(
            extract_agg_input(&event, &agg(AggFunction::Max, "huge")),
            AggInput::Value(Value::from_u64(u64::MAX))
        );
        assert_eq!(
            extract_agg_input(&event, &agg(AggFunction::Min, "none")),
            AggInput::Absent
        );
        assert_eq!(
            extract_agg_input(&event, &agg(AggFunction::Min, "missing")),
            AggInput::Absent
        );
    }

    /// A `doc_get` wrapper names the same stored column the plain form does, so
    /// both the extraction and the definition-time refusal see one field name.
    #[test]
    fn extract_agg_input_reads_a_doc_get_wrapped_field() {
        let event = make_event("INSERT", 7.5);
        assert_eq!(
            extract_agg_input(
                &event,
                &agg(AggFunction::Sum, "doc_get(new_value, '$.total')")
            ),
            AggInput::Value(Value::Float(7.5))
        );
    }

    /// A non-COUNT aggregate naming no column reads nothing, so
    /// `GroupState::update` takes no input from it.
    #[test]
    fn extract_agg_input_without_a_column_is_absent() {
        let event = make_event("INSERT", 42.5);
        assert_eq!(
            extract_agg_input(&event, &agg(AggFunction::Sum, "  ")),
            AggInput::Absent
        );
    }

    #[test]
    fn process_event_updates_mv() {
        let registry = MvRegistry::new();
        let def = crate::event::streaming_mv::types::StreamingMvDef {
            database_id: crate::types::DatabaseId::new(7),
            tenant_id: 1,
            name: "order_stats".into(),
            source_stream: "orders_stream".into(),
            group_by_columns: vec!["event_type".into()],
            aggregates: vec![
                AggDef {
                    output_name: "cnt".into(),
                    function: AggFunction::Count,
                    input_expr: String::new(),
                },
                AggDef {
                    output_name: "total_sum".into(),
                    function: AggFunction::Sum,
                    input_expr: "total".into(),
                },
            ],
            filter_expr: None,
            owner: "admin".into(),
            created_at: 0,
        };
        registry.register(def);

        let e1 = make_event("INSERT", 100.0);
        let e2 = make_event("INSERT", 50.0);
        let e3 = make_event("UPDATE", 30.0);

        process_event_for_mvs(&e1, &registry, "orders_stream");
        process_event_for_mvs(&e2, &registry, "orders_stream");
        process_event_for_mvs(&e3, &registry, "orders_stream");

        let state = registry
            .get_state(crate::types::DatabaseId::new(7), 1, "order_stats")
            .unwrap();
        let results = state.read_results().unwrap();

        let insert_row = results.iter().find(|(k, _)| k == "INSERT").unwrap();
        assert_eq!(insert_row.1[0].1, Value::Integer(2)); // COUNT = 2
        assert_eq!(insert_row.1[1].1, Value::Float(150.0)); // SUM = 150

        let update_row = results.iter().find(|(k, _)| k == "UPDATE").unwrap();
        assert_eq!(update_row.1[0].1, Value::Integer(1)); // COUNT = 1
    }

    /// A write event in a non-default database names its collection
    /// qualified. The view reads the bare name, as a stream's buffered event
    /// carries it.
    #[test]
    fn a_non_default_database_write_groups_by_the_bare_collection() {
        let db = crate::types::DatabaseId::new(7);
        let registry = MvRegistry::new();
        registry.register(crate::event::streaming_mv::types::StreamingMvDef {
            database_id: db,
            tenant_id: 1,
            name: "per_collection".into(),
            source_stream: "orders_stream".into(),
            group_by_columns: vec!["collection".into()],
            aggregates: vec![AggDef {
                output_name: "cnt".into(),
                function: AggFunction::Count,
                input_expr: String::new(),
            }],
            filter_expr: None,
            owner: "admin".into(),
            created_at: 0,
        });

        let event = crate::event::test_utils::write_event_in(db, "orders");
        assert_eq!(event.collection.as_ref(), "7/orders");
        process_write_event_for_mvs(&event, &registry, "orders_stream");

        let results = registry
            .get_state(db, 1, "per_collection")
            .expect("view state")
            .read_results()
            .expect("view results");
        assert!(results.iter().any(|(key, _)| key == "orders"));
        assert!(!results.iter().any(|(key, _)| key.contains('/')));
    }

    #[test]
    fn where_filter_count_col_and_disjoint_group_keys() {
        let db = crate::types::DatabaseId::new(7);
        let registry = MvRegistry::new();
        registry.register(crate::event::streaming_mv::types::StreamingMvDef {
            database_id: db,
            tenant_id: 1,
            name: "filtered".into(),
            source_stream: "orders_stream".into(),
            group_by_columns: vec!["status".into()],
            aggregates: vec![
                AggDef {
                    output_name: "cnt_all".into(),
                    function: AggFunction::Count,
                    input_expr: String::new(),
                },
                AggDef {
                    output_name: "cnt_note".into(),
                    function: AggFunction::Count,
                    input_expr: "note".into(),
                },
            ],
            filter_expr: Some("event_type = 'INSERT' AND total > 10".into()),
            owner: "admin".into(),
            created_at: 0,
        });

        let mut e_skip_op = make_event("DELETE", 100.0);
        e_skip_op.new_value =
            Some(serde_json::json!({"total": 100.0, "status": "ok", "note": "a"}));
        let mut e_skip_val = make_event("INSERT", 5.0);
        e_skip_val.new_value = Some(serde_json::json!({"total": 5.0, "status": "ok", "note": "b"}));

        let mut e_missing = make_event("INSERT", 50.0);
        e_missing.new_value = Some(serde_json::json!({"total": 50.0}));
        let mut e_null = make_event("INSERT", 50.0);
        e_null.new_value = Some(serde_json::json!({"total": 50.0, "status": null, "note": null}));
        let mut e_text_null = make_event("INSERT", 50.0);
        e_text_null.new_value =
            Some(serde_json::json!({"total": 50.0, "status": "NULL", "note": "ok"}));

        for ev in [&e_skip_op, &e_skip_val, &e_missing, &e_null, &e_text_null] {
            process_event_for_mvs(ev, &registry, "orders_stream");
        }

        let state = registry.get_state(db, 1, "filtered").expect("state");
        let results = state.read_results().expect("results");
        // Deleted event and total <= 10 event must not appear (`ok` group absent).
        assert_eq!(
            results.len(),
            2,
            "only NULL and \"NULL\" groups: {results:?}"
        );

        let text_group = results
            .iter()
            .find(|(k, _)| k == "NULL")
            .expect("literal text NULL stays distinct");
        assert_eq!(text_group.1[0].1, Value::Integer(1));
        assert_eq!(text_group.1[1].1, Value::Integer(1));

        let null_group = results
            .iter()
            .find(|(k, _)| k != "NULL")
            .expect("missing and json null group together");
        assert_eq!(null_group.1[0].1, Value::Integer(2)); // COUNT(*) = 2
        assert_eq!(null_group.1[1].1, Value::Integer(0)); // COUNT(note) skips NULL/missing
    }

    /// A stored `WHERE` the view cannot compile admits no event.
    #[test]
    fn a_stored_where_that_does_not_compile_admits_no_event() {
        let db = crate::types::DatabaseId::new(7);
        let registry = MvRegistry::new();
        registry.register(crate::event::streaming_mv::types::StreamingMvDef {
            database_id: db,
            tenant_id: 1,
            name: "uncompilable".into(),
            source_stream: "orders_stream".into(),
            group_by_columns: Vec::new(),
            aggregates: vec![agg(AggFunction::Count, "")],
            filter_expr: Some("total > (SELECT 1)".into()),
            owner: "admin".into(),
            created_at: 0,
        });

        process_event_for_mvs(&make_event("INSERT", 100.0), &registry, "orders_stream");

        let state = registry.get_state(db, 1, "uncompilable").expect("state");
        assert!(state.read_results().expect("results").is_empty());
    }
}
