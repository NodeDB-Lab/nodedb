// SPDX-License-Identifier: BUSL-1.1

//! Unit tests of `processor.rs`.

use super::*;
use crate::event::streaming_mv::types::AggFunction;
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
        new_value_mp: Default::default(),
        old_value_mp: Default::default(),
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
    e_skip_op.new_value = Some(serde_json::json!({"total": 100.0, "status": "ok", "note": "a"}));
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

fn event_with(new_value: serde_json::Value) -> CdcEvent {
    let mut event = make_event("INSERT", 0.0);
    event.new_value = Some(new_value);
    event
}

/// Counts the events a view with this `WHERE` admits among `events`.
fn admitted(filter: &str, events: &[CdcEvent]) -> i64 {
    let db = crate::types::DatabaseId::new(7);
    let registry = MvRegistry::new();
    registry.register(crate::event::streaming_mv::types::StreamingMvDef {
        database_id: db,
        tenant_id: 1,
        name: "truthy".into(),
        source_stream: "orders_stream".into(),
        group_by_columns: Vec::new(),
        aggregates: vec![agg(AggFunction::Count, "")],
        filter_expr: Some(filter.into()),
        owner: "admin".into(),
        created_at: 0,
    });
    for event in events {
        process_event_for_mvs(event, &registry, "orders_stream");
    }
    let state = registry.get_state(db, 1, "truthy").expect("state");
    let results = state.read_results().expect("results");
    match results.first() {
        Some((_, values)) => match &values[0].1 {
            Value::Integer(count) => *count,
            other => panic!("COUNT is not an integer: {other:?}"),
        },
        None => 0,
    }
}

/// A `WHERE` over a non-boolean value admits the event when the value is
/// truthy, as the same predicate does over a stored row.
#[test]
fn a_truthy_non_boolean_where_admits_the_event() {
    let on = event_with(serde_json::json!({"flag": 1}));
    let off = event_with(serde_json::json!({"flag": 0}));
    let missing = event_with(serde_json::json!({"other": 1}));
    assert_eq!(admitted("flag", &[on, off, missing]), 1);
}

#[test]
fn where_not_flag_admits_the_events_whose_flag_is_false() {
    let on = event_with(serde_json::json!({"flag": true}));
    let off = event_with(serde_json::json!({"flag": false}));
    let missing = event_with(serde_json::json!({"other": 1}));
    // A missing flag is NULL, and NOT NULL is NULL, which admits nothing.
    assert_eq!(admitted("NOT flag", &[on, off, missing]), 1);
}

fn enveloped(partition: u32) -> CdcEvent {
    let mut event = make_event("UPDATE", 1.0);
    event.partition = partition;
    event.row_id = "r-9".into();
    event.collection = "orders".into();
    event.tenant_id = 5;
    event
}

/// The six event envelope fields feed every aggregate, as they feed
/// `COUNT` and `GROUP BY`.
#[test]
fn every_aggregate_reads_the_event_envelope_fields() {
    let event = enveloped(3);
    let cases = [
        (AggFunction::Sum, "partition", Value::Integer(3)),
        (AggFunction::Avg, "tenant_id", Value::Integer(5)),
        (
            AggFunction::Min,
            "event_type",
            Value::String("UPDATE".into()),
        ),
        (AggFunction::Max, "op", Value::String("UPDATE".into())),
        (AggFunction::Min, "row_id", Value::String("r-9".into())),
        (
            AggFunction::Max,
            "collection",
            Value::String("orders".into()),
        ),
    ];
    for (function, field, expected) in cases {
        assert_eq!(
            extract_agg_input(&event, &agg(function, field)),
            AggInput::Value(expected),
            "{function:?}({field})"
        );
    }
}

/// A `doc_get` path names a field of the body, even when the field shares its
/// name with an envelope field.
#[test]
fn a_body_path_that_names_an_envelope_field_reads_the_body() {
    let mut event = enveloped(3);
    event.new_value = Some(serde_json::json!({"partition": 100, "op": "body-op"}));
    assert_eq!(
        extract_agg_input(
            &event,
            &agg(AggFunction::Sum, "doc_get(new_value, '$.partition')")
        ),
        AggInput::Value(Value::Integer(100))
    );
    assert_eq!(
        extract_agg_input(&event, &agg(AggFunction::Max, "doc_get(new_value, '$.op')")),
        AggInput::Value(Value::String("body-op".into()))
    );
    // The plain name still reads the envelope.
    assert_eq!(
        extract_agg_input(&event, &agg(AggFunction::Sum, "partition")),
        AggInput::Value(Value::Integer(3))
    );
}
