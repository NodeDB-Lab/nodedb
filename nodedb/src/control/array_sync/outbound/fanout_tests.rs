use super::*;
use nodedb_array::sync::op::{ArrayOpHeader, ArrayOpKind};
use nodedb_array::sync::replica_id::ReplicaId;
use nodedb_array::types::coord::value::CoordValue;
use nodedb_types::DatabaseId;
use nodedb_types::sync::shape::{ArrayCoordRange, ShapeDefinition, ShapeType};
use std::collections::HashMap;
use std::sync::{Arc, RwLock};

use crate::control::server::sync::shape::registry::ShapeRegistry;

fn replica() -> ReplicaId {
    ReplicaId::new(1)
}

fn hlc(ms: u64) -> Hlc {
    Hlc::new(ms, 0, replica()).unwrap()
}

fn make_op(array: &str, ms: u64) -> ArrayOp {
    ArrayOp {
        header: ArrayOpHeader {
            array: array.into(),
            hlc: hlc(ms),
            schema_hlc: hlc(1),
            valid_from_ms: 0,
            valid_until_ms: -1,
            system_from_ms: ms as i64,
        },
        kind: ArrayOpKind::Put,
        coord: vec![CoordValue::Int64(ms as i64)],
        attrs: None,
    }
}

fn make_fanout() -> (
    ArrayFanout,
    Arc<ShapeRegistry>,
    Arc<ArrayDeliveryRegistry>,
    Arc<SubscriberMap>,
) {
    make_fanout_with_delivery(Arc::new(ArrayDeliveryRegistry::new()))
}

fn make_fanout_with_delivery(
    delivery: Arc<ArrayDeliveryRegistry>,
) -> (
    ArrayFanout,
    Arc<ShapeRegistry>,
    Arc<ArrayDeliveryRegistry>,
    Arc<SubscriberMap>,
) {
    use super::super::merge::MergerRegistry;
    use super::super::subscriber_state::SubscriberStore;
    let shapes = Arc::new(ShapeRegistry::new());
    let store = SubscriberStore::in_memory().unwrap();
    let cursors = Arc::new(SubscriberMap::new(store));
    let snapshot_hlcs: crate::control::array_sync::ArraySnapshotHlcs =
        Arc::new(RwLock::new(HashMap::new()));
    let mergers = Arc::new(MergerRegistry::new());
    let fanout = ArrayFanout::new(
        Arc::clone(&shapes),
        Arc::clone(&delivery),
        Arc::clone(&cursors),
        snapshot_hlcs,
        mergers,
        0,
        ShapeScope {
            tenant_id: 1,
            database_id: nodedb_types::DatabaseId::DEFAULT,
        },
    );
    (fanout, shapes, delivery, cursors)
}

#[tokio::test]
async fn op_delivered_to_matching_subscriber() {
    let (fanout, shapes, delivery, cursors) = make_fanout();

    // Register subscriber.
    cursors.register_in_database("s1", DatabaseId::DEFAULT, 1, "prices", None);
    let mut rx = delivery.register("s1".into());

    // Register shape subscription.
    shapes.subscribe(
        "s1",
        ShapeScope {
            tenant_id: 1,
            database_id: nodedb_types::DatabaseId::DEFAULT,
        },
        ShapeDefinition {
            shape_id: "sh1".into(),
            tenant_id: 1,
            shape_type: ShapeType::Array {
                array_name: "prices".into(),
                coord_range: None,
            },
            description: "all prices".into(),
            field_filter: vec![],
        },
    );

    let op = make_op("prices", 100);
    fanout.on_op_applied(&op);

    // Should have received one frame.
    let frame = rx.try_recv().expect("frame should be delivered");
    assert!(!frame.bytes.is_empty());
    assert_eq!(frame.array, "prices");
}

#[tokio::test]
async fn same_database_named_array_frontier_is_isolated_by_tenant() {
    use super::super::merge::MergerRegistry;
    use super::super::subscriber_state::SubscriberStore;
    use nodedb_types::sync::wire::{SyncFrame, SyncMessageType};

    let database_id = DatabaseId::new(1);
    let shapes = Arc::new(ShapeRegistry::new());
    let delivery = Arc::new(ArrayDeliveryRegistry::new());
    let store = SubscriberStore::in_memory().expect("in-memory subscriber store");
    let cursors = Arc::new(SubscriberMap::new(store));
    let snapshot_hlcs: crate::control::array_sync::ArraySnapshotHlcs = Arc::new(RwLock::new(
        HashMap::from([((database_id, 1, "prices".to_string()), hlc(100))]),
    ));
    let fanout = ArrayFanout::new(
        Arc::clone(&shapes),
        Arc::clone(&delivery),
        Arc::clone(&cursors),
        snapshot_hlcs,
        Arc::new(MergerRegistry::new()),
        0,
        ShapeScope {
            tenant_id: 2,
            database_id,
        },
    );

    cursors.register_in_database("s1", database_id, 2, "prices", None);
    let mut rx = delivery.register("s1".into());
    shapes.subscribe(
        "s1",
        ShapeScope {
            tenant_id: 2,
            database_id,
        },
        ShapeDefinition {
            shape_id: "sh1".into(),
            tenant_id: 2,
            shape_type: ShapeType::Array {
                array_name: "prices".into(),
                coord_range: None,
            },
            description: "same database/name in another tenant".into(),
            field_filter: vec![],
        },
    );

    fanout.on_op_applied(&make_op("prices", 50));

    let frame = SyncFrame::from_bytes(&rx.try_recv().expect("delta should be delivered").bytes)
        .expect("decode delta frame");
    assert_eq!(frame.msg_type, SyncMessageType::ArrayDelta);
}

#[tokio::test]
async fn op_not_delivered_to_wrong_array() {
    let (fanout, shapes, delivery, cursors) = make_fanout();

    cursors.register_in_database("s1", DatabaseId::DEFAULT, 1, "prices", None);
    let mut rx = delivery.register("s1".into());

    shapes.subscribe(
        "s1",
        ShapeScope {
            tenant_id: 1,
            database_id: nodedb_types::DatabaseId::DEFAULT,
        },
        ShapeDefinition {
            shape_id: "sh1".into(),
            tenant_id: 1,
            shape_type: ShapeType::Array {
                array_name: "other".into(),
                coord_range: None,
            },
            description: "other".into(),
            field_filter: vec![],
        },
    );

    let op = make_op("prices", 100);
    fanout.on_op_applied(&op);

    assert!(rx.try_recv().is_err());
}

#[tokio::test]
async fn op_not_delivered_when_coord_outside_range() {
    let (fanout, shapes, delivery, cursors) = make_fanout();

    cursors.register_in_database("s1", DatabaseId::DEFAULT, 1, "mat", None);
    let mut rx = delivery.register("s1".into());

    shapes.subscribe(
        "s1",
        ShapeScope {
            tenant_id: 1,
            database_id: nodedb_types::DatabaseId::DEFAULT,
        },
        ShapeDefinition {
            shape_id: "sh1".into(),
            tenant_id: 1,
            shape_type: ShapeType::Array {
                array_name: "mat".into(),
                coord_range: Some(ArrayCoordRange {
                    start: vec![0],
                    end: Some(vec![9]),
                }),
            },
            description: "narrow".into(),
            field_filter: vec![],
        },
    );

    // coord = [50], outside [0, 9]
    let op = ArrayOp {
        header: ArrayOpHeader {
            array: "mat".into(),
            hlc: hlc(200),
            schema_hlc: hlc(1),
            valid_from_ms: 0,
            valid_until_ms: -1,
            system_from_ms: 200,
        },
        kind: ArrayOpKind::Put,
        coord: vec![CoordValue::Int64(50)],
        attrs: None,
    };
    fanout.on_op_applied(&op);

    assert!(rx.try_recv().is_err());
}

#[tokio::test]
async fn full_delivery_channel_does_not_skip_cursor_and_lags_session() {
    let (fanout, shapes, delivery, cursors) =
        make_fanout_with_delivery(Arc::new(ArrayDeliveryRegistry::with_test_capacity(1)));
    cursors.register_in_database("s1", DatabaseId::DEFAULT, 1, "prices", None);
    let mut rx = delivery.register("s1".into());
    shapes.subscribe(
        "s1",
        ShapeScope {
            tenant_id: 1,
            database_id: nodedb_types::DatabaseId::DEFAULT,
        },
        ShapeDefinition {
            shape_id: "sh1".into(),
            tenant_id: 1,
            shape_type: ShapeType::Array {
                array_name: "prices".into(),
                coord_range: None,
            },
            description: "all".into(),
            field_filter: vec![],
        },
    );

    fanout.on_op_applied(&make_op("prices", 100));
    fanout.on_op_applied(&make_op("prices", 200));
    assert_eq!(
        cursors
            .get_in_database("s1", DatabaseId::DEFAULT, 1, "prices")
            .expect("cursor")
            .last_pushed_hlc,
        hlc(100),
        "a rejected frame must not advance past the missing op"
    );
    assert!(rx.try_recv().is_ok(), "the first frame was queued");

    fanout.on_op_applied(&make_op("prices", 300));
    assert!(
        rx.try_recv().is_err(),
        "lagged session rejects later frames"
    );
    assert_eq!(
        cursors
            .get_in_database("s1", DatabaseId::DEFAULT, 1, "prices")
            .expect("cursor")
            .last_pushed_hlc,
        hlc(100)
    );
}

#[tokio::test]
async fn duplicate_op_not_redelivered() {
    let (fanout, shapes, delivery, cursors) = make_fanout();

    cursors.register_in_database("s1", DatabaseId::DEFAULT, 1, "prices", None);
    let mut rx = delivery.register("s1".into());

    shapes.subscribe(
        "s1",
        ShapeScope {
            tenant_id: 1,
            database_id: nodedb_types::DatabaseId::DEFAULT,
        },
        ShapeDefinition {
            shape_id: "sh1".into(),
            tenant_id: 1,
            shape_type: ShapeType::Array {
                array_name: "prices".into(),
                coord_range: None,
            },
            description: "all".into(),
            field_filter: vec![],
        },
    );

    let op = make_op("prices", 100);
    fanout.on_op_applied(&op);
    let _first = rx.try_recv().expect("first delivery");

    // Replay same op — should not be re-delivered.
    fanout.on_op_applied(&op);
    assert!(rx.try_recv().is_err());
}
