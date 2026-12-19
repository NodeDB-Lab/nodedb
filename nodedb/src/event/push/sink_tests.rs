// SPDX-License-Identifier: BUSL-1.1

use std::collections::HashMap;

use nodedb_types::Value;

use super::super::retention::{DELIVERIES_RETENTION_MS, OUTBOX_RETENTION_MS, retention_cutoff_ms};
use super::{parse_outbox_doc, push_consumer_group};

fn obj(pairs: Vec<(&str, Value)>) -> Value {
    let mut map = HashMap::new();
    for (k, v) in pairs {
        map.insert(k.to_string(), v);
    }
    Value::Object(map)
}

#[test]
fn parse_outbox_doc_extracts_targets_and_data_map() {
    let val = obj(vec![
        ("id", Value::String("out-1".into())),
        ("title", Value::String("Hi".into())),
        ("body", Value::String("There".into())),
        ("user_id", Value::String("u1".into())),
        (
            "user_ids",
            Value::Array(vec![Value::String("u1".into()), Value::String("u2".into())]),
        ),
        ("topic", Value::String("news".into())),
        ("token", Value::String("tok-abc".into())),
        (
            "data",
            obj(vec![
                ("b", Value::String("2".into())),
                ("a", Value::String("1".into())),
                ("ignored", Value::Integer(9)),
            ]),
        ),
        ("priority", Value::String("normal".into())),
        ("ttl_secs", Value::Integer(600)),
    ]);

    let doc = parse_outbox_doc(&val).expect("parsed");
    assert_eq!(doc.outbox_id, "out-1");
    assert_eq!(doc.user_ids, vec!["u1".to_string(), "u2".to_string()]);
    assert_eq!(doc.topic.as_deref(), Some("news"));
    assert_eq!(doc.token.as_deref(), Some("tok-abc"));
    assert_eq!(
        doc.data,
        vec![("a".into(), "1".into()), ("b".into(), "2".into())]
    );
    assert_eq!(doc.priority, "normal");
    assert_eq!(doc.ttl_secs, 600);
}

#[test]
fn parse_outbox_doc_rejects_malformed_rows() {
    assert!(parse_outbox_doc(&Value::String("nope".into())).is_none());
    // Missing id.
    assert!(parse_outbox_doc(&obj(vec![("topic", Value::String("t".into()))])).is_none());
    // Missing targets.
    assert!(parse_outbox_doc(&obj(vec![("id", Value::String("o1".into()))])).is_none());
}

#[test]
fn consumer_group_and_retention_cutoffs() {
    assert_eq!(push_consumer_group(42), "_push:42");
    let now = 30 * 24 * 60 * 60 * 1_000;
    assert_eq!(
        retention_cutoff_ms(now, OUTBOX_RETENTION_MS),
        23 * 24 * 60 * 60 * 1_000
    );
    assert_eq!(
        retention_cutoff_ms(now, DELIVERIES_RETENTION_MS),
        16 * 24 * 60 * 60 * 1_000
    );
    assert_eq!(retention_cutoff_ms(10, OUTBOX_RETENTION_MS), 0);
}
