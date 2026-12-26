use super::*;

fn row_with_field(id: &str, field: &str, val: &str) -> TriggerBatchRow {
    let mut map = std::collections::HashMap::new();
    map.insert(
        field.to_string(),
        nodedb_types::Value::String(val.to_string()),
    );
    TriggerBatchRow::from_decoded(Some(map), None, id.to_string())
}

#[test]
fn partition_by_key() {
    let rows = vec![
        row_with_field("r1", "status", "active"),
        row_with_field("r2", "status", "inactive"),
        row_with_field("r3", "status", "active"),
        row_with_field("r4", "status", "inactive"),
    ];

    match partition_by_field(&rows, "status", 32) {
        PartitionResult::Partitions(parts) => {
            assert_eq!(parts.len(), 2);
            let active = parts.iter().find(|p| p.key == "str:active").unwrap();
            assert_eq!(active.row_indices, vec![0, 2]);
            let inactive = parts.iter().find(|p| p.key == "str:inactive").unwrap();
            assert_eq!(inactive.row_indices, vec![1, 3]);
        }
        PartitionResult::CircuitBroken { .. } => panic!("unexpected circuit break"),
    }
}

#[test]
fn circuit_breaker_triggers() {
    let rows: Vec<_> = (0..50)
        .map(|i| row_with_field(&format!("r{i}"), "id", &format!("val{i}")))
        .collect();

    match partition_by_field(&rows, "id", 10) {
        PartitionResult::CircuitBroken { partition_count } => {
            assert!(partition_count > 10);
        }
        PartitionResult::Partitions(_) => panic!("expected circuit break"),
    }
}

#[test]
fn single_partition() {
    let rows = vec![
        row_with_field("r1", "type", "order"),
        row_with_field("r2", "type", "order"),
    ];

    match partition_by_field(&rows, "type", 32) {
        PartitionResult::Partitions(parts) => {
            assert_eq!(parts.len(), 1);
            assert_eq!(parts[0].row_indices.len(), 2);
        }
        PartitionResult::CircuitBroken { .. } => panic!("unexpected circuit break"),
    }
}

#[test]
fn null_field_partitions_together() {
    let rows = vec![
        TriggerBatchRow::from_decoded(Some(std::collections::HashMap::new()), None, "r1".into()),
        TriggerBatchRow::from_decoded(Some(std::collections::HashMap::new()), None, "r2".into()),
    ];

    match partition_by_field(&rows, "missing", 32) {
        PartitionResult::Partitions(parts) => {
            assert_eq!(parts.len(), 1);
            assert_eq!(parts[0].key, "missing");
        }
        PartitionResult::CircuitBroken { .. } => panic!("unexpected"),
    }
}

#[test]
fn distinct_value_types_do_not_collide() {
    let row = |id: &str, val: Option<nodedb_types::Value>| {
        let mut map = std::collections::HashMap::new();
        if let Some(v) = val {
            map.insert("k".to_string(), v);
        }
        TriggerBatchRow::from_decoded(Some(map), None, id.to_string())
    };
    let rows = vec![
        row("r0", None),
        row("r1", Some(nodedb_types::Value::Null)),
        row("r2", Some(nodedb_types::Value::String("missing".into()))),
        row("r3", Some(nodedb_types::Value::String("1".into()))),
        row("r4", Some(nodedb_types::Value::Integer(1))),
        row("r5", Some(nodedb_types::Value::String("true".into()))),
        row("r6", Some(nodedb_types::Value::Bool(true))),
    ];
    match partition_by_field(&rows, "k", 32) {
        PartitionResult::Partitions(parts) => assert_eq!(parts.len(), rows.len()),
        PartitionResult::CircuitBroken { .. } => panic!("unexpected"),
    }
}

#[test]
fn custom_key_fn() {
    let rows = vec![
        row_with_field("r1", "score", "10"),
        row_with_field("r2", "score", "90"),
        row_with_field("r3", "score", "50"),
    ];

    match partition_batch(&rows, 32, |row| {
        let score: i64 = row
            .new_fields()
            .and_then(|m| m.get("score"))
            .and_then(|v| v.as_str())
            .and_then(|s| s.parse().ok())
            .unwrap_or(0);
        if score >= 50 {
            "high".into()
        } else {
            "low".into()
        }
    }) {
        PartitionResult::Partitions(parts) => {
            assert_eq!(parts.len(), 2);
        }
        PartitionResult::CircuitBroken { .. } => panic!("unexpected"),
    }
}
