use super::*;
use crate::event::alert::types::{AlertCondition, CompareOp};

fn make_alert(name: &str) -> AlertDef {
    AlertDef {
        database_id: 0,
        tenant_id: 1,
        name: name.into(),
        collection: "sensor_data".into(),
        where_filter: Some("device_type = 'compressor'".into()),
        condition: AlertCondition {
            agg_func: "avg".into(),
            column: "temperature".into(),
            op: CompareOp::Gt,
            threshold: 90.0,
        },
        group_by: vec!["device_id".into()],
        window_ms: 300_000,
        fire_after: 3,
        recover_after: 2,
        severity: "critical".into(),
        notify_targets: Vec::new(),
        enabled: true,
        owner: "admin".into(),
        created_at: 0,
    }
}

#[test]
fn next_interval_uses_shortest() {
    let reg = AlertRegistry::new();
    let mut a1 = make_alert("a1");
    a1.window_ms = 300_000;
    reg.register(a1);
    let mut a2 = make_alert("a2");
    a2.window_ms = 60_000;
    a2.name = "a2".into();
    a2.collection = "other".into();
    reg.register(a2);
    assert_eq!(next_eval_interval_ms(&reg), 60_000);
}

#[test]
fn next_interval_minimum_1s() {
    let reg = AlertRegistry::new();
    let mut a = make_alert("fast");
    a.window_ms = 500;
    reg.register(a);
    assert_eq!(next_eval_interval_ms(&reg), 1_000);
}

#[test]
fn next_interval_default_1min() {
    let reg = AlertRegistry::new();
    assert_eq!(next_eval_interval_ms(&reg), 60_000);
}

fn encode_rows(rows: Vec<rmpv::Value>) -> Vec<u8> {
    let mut buf = Vec::new();
    rmpv::encode::write_value(&mut buf, &rmpv::Value::Array(rows)).unwrap();
    buf
}

fn row(fields: Vec<(&str, rmpv::Value)>) -> rmpv::Value {
    rmpv::Value::Map(
        fields
            .into_iter()
            .map(|(k, v)| (rmpv::Value::String(k.into()), v))
            .collect(),
    )
}

#[test]
fn decode_empty_payload() {
    let result = decode_aggregate_response(&[], &[], "avg(t)").unwrap();
    assert!(result.is_empty());
}

#[test]
fn decode_grouped_response() {
    let buf = encode_rows(vec![row(vec![
        ("device_id", rmpv::Value::String("pump-1".into())),
        ("avg(temperature)", rmpv::Value::F64(95.5)),
    ])]);
    let results =
        decode_aggregate_response(&buf, &["device_id".to_string()], "avg(temperature)").unwrap();
    assert_eq!(results.len(), 1);
    assert_eq!(
        results[0].0,
        AlertGroupKey::from_cells(vec![AlertGroupCell::Text("pump-1".into())])
    );
    assert!((results[0].1 - 95.5).abs() < 1e-12);
}

#[test]
fn decode_no_group_response() {
    let buf = encode_rows(vec![row(vec![("max(cpu)", rmpv::Value::F64(99.1))])]);
    let results = decode_aggregate_response(&buf, &[], "max(cpu)").unwrap();
    assert_eq!(results.len(), 1);
    assert_eq!(results[0].0, AlertGroupKey::whole_window());
    assert_eq!(results[0].0.to_string(), "__all__");
    assert!((results[0].1 - 99.1).abs() < 1e-12);
}

/// Integer `1`, text `'1'`, and NULL group cells are three groups. A
/// string join of the cells once read every non-text cell as `""`, so
/// integer and NULL groups shared one hysteresis state.
#[test]
fn typed_group_cells_stay_distinct() {
    let agg = "avg(t)";
    let buf = encode_rows(vec![
        row(vec![
            ("g", rmpv::Value::Integer(1.into())),
            (agg, rmpv::Value::F64(1.0)),
        ]),
        row(vec![
            ("g", rmpv::Value::String("1".into())),
            (agg, rmpv::Value::F64(2.0)),
        ]),
        row(vec![("g", rmpv::Value::Nil), (agg, rmpv::Value::F64(3.0))]),
        row(vec![
            ("g", rmpv::Value::Integer(2.into())),
            (agg, rmpv::Value::F64(4.0)),
        ]),
    ]);
    let results = decode_aggregate_response(&buf, &["g".to_string()], agg).unwrap();
    let keys: std::collections::HashSet<_> = results.iter().map(|(k, _)| k.clone()).collect();
    assert_eq!(keys.len(), 4, "every typed group keeps its own key");
    let rendered: Vec<String> = results.iter().map(|(k, _)| k.to_string()).collect();
    assert_eq!(rendered, vec!["1", "'1'", "NULL", "2"]);
}

#[test]
fn a_row_that_is_not_a_map_is_an_error() {
    let buf = encode_rows(vec![rmpv::Value::Integer(7.into())]);
    assert!(matches!(
        decode_aggregate_response(&buf, &[], "avg(t)"),
        Err(crate::Error::Internal { .. })
    ));
}

#[test]
fn a_missing_group_column_is_an_error() {
    let buf = encode_rows(vec![row(vec![("avg(t)", rmpv::Value::F64(1.0))])]);
    match decode_aggregate_response(&buf, &["zone".to_string()], "avg(t)") {
        Err(crate::Error::Internal { detail }) => {
            assert!(detail.contains("'zone'"), "{detail}")
        }
        other => panic!("expected an error, got {other:?}"),
    }
}

#[test]
fn a_non_numeric_aggregate_is_an_error_and_null_is_skipped() {
    let text = encode_rows(vec![row(vec![(
        "max(t)",
        rmpv::Value::String("hot".into()),
    )])]);
    assert!(decode_aggregate_response(&text, &[], "max(t)").is_err());
    let null = encode_rows(vec![row(vec![("avg(t)", rmpv::Value::Nil)])]);
    assert!(
        decode_aggregate_response(&null, &[], "avg(t)")
            .unwrap()
            .is_empty()
    );
}
