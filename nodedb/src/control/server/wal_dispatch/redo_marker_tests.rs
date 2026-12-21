use super::*;
use crate::wal::{RedoRowChange, RedoRowKind, RedoStreamId};
use nodedb_physical::physical_plan::ResolvedSumTarget;

fn reference() -> RedoStreamRef {
    RedoStreamRef {
        stream: RedoStreamId::Session {
            vshard: 1,
            idempotency_key: 2,
        },
        len: 0,
        chunks: Vec::new(),
        publish_position: None,
        entry: None,
        stamp_floor: None,
        keys: Default::default(),
    }
}

fn inline() -> RedoRecord {
    RedoRecord {
        version: 1,
        ops: Vec::new(),
        calvin_stamp: None,
        cross_shard_applied: None,
        row_sources: Vec::new(),
        publishes: Vec::new(),
        row_changes: vec![RedoRowChange {
            collection: "orders".into(),
            row: "o1".into(),
            kind: RedoRowKind::Insert,
        }],
        user_roles: Vec::new(),
        sum_targets: Vec::new(),
        pins: Default::default(),
    }
}

fn targets() -> Vec<RedoSumTargets> {
    vec![RedoSumTargets {
        collection: "orders".into(),
        resolved: vec![ResolvedSumTarget::new(
            "balances",
            "a1",
            nodedb_types::Surrogate::new(7),
        )],
    }]
}

#[test]
fn a_markers_wal_record_drops_its_row_changes() {
    let change = RedoRowChange {
        collection: "orders".into(),
        row: "o1".into(),
        kind: RedoRowKind::Insert,
    };
    let marker = reference()
        .marker(None, None, vec![change])
        .expect("marker")
        .to_bytes()
        .expect("encode");
    let payload = redo_wal_payload(&marker, &targets(), &pins()).expect("payload");
    assert!(payload.stream_marker);
    let stored = RedoRecord::from_bytes(&payload.bytes).expect("decode");
    assert!(stored.row_changes.is_empty());
    assert!(
        stored.sum_targets.is_empty(),
        "a marker's targets ride its content header"
    );
    assert!(
        stored.pins.is_empty(),
        "a marker's pins ride its content header"
    );
    assert_eq!(
        RedoStreamRef::of_marker(&stored).expect("ref"),
        Some(reference())
    );
}

#[test]
fn an_inline_redo_with_no_targets_is_stored_verbatim() {
    let inline = inline().to_bytes().expect("encode");
    let payload = redo_wal_payload(&inline, &[], &RedoPins::default()).expect("payload");
    assert!(!payload.stream_marker);
    assert!(matches!(payload.bytes, Cow::Borrowed(_)));
}

fn pins() -> RedoPins {
    RedoPins {
        configs: vec![std::sync::Arc::new(
            nodedb_physical::physical_plan::ConfigPin {
                key: nodedb_physical::physical_plan::ConfigPinKey {
                    database_id: nodedb_types::DatabaseId::DEFAULT,
                    tenant_id: nodedb_types::TenantId::new(1),
                    collection: "orders".into(),
                },
                digest: 31,
                wire: vec![0x91, 0x01].into(),
            },
        )],
        crs: Some(std::sync::Arc::new(
            nodedb_physical::physical_plan::CrsPin {
                digest: 32,
                bytes: vec![0x90].into(),
            },
        )),
    }
}

/// A whole record's WAL copy carries the targets its install folds with
/// and the pins its validate is judged under, and decodes to them.
#[test]
fn an_inline_redo_carries_its_install_targets_and_pins() {
    let record = inline();
    let bytes = record.to_bytes().expect("encode");
    let stored = RedoRecord::from_bytes(
        &redo_wal_payload(&bytes, &targets(), &pins())
            .expect("payload")
            .bytes,
    )
    .expect("decode");
    assert_eq!(stored.sum_targets, targets());
    assert_eq!(stored.pins, pins());
    assert_eq!(stored.ops, record.ops);
    assert_eq!(stored.row_changes, record.row_changes);
}
